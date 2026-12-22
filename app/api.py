"""FastAPI service for listing failed runs and running incident investigations."""

from __future__ import annotations

import json
import os
import uuid
from pathlib import Path
from typing import Any

import httpx
import psycopg
from dotenv import load_dotenv
from fastapi import BackgroundTasks, FastAPI, HTTPException, Query
from pydantic import BaseModel

from agent.loop import investigate
from agent.tools.airflow import _airflow_base_url, _get_airflow_token, _with_retries

load_dotenv()

REPO_ROOT = Path(__file__).resolve().parents[1]
DEV_CASES_PATH = REPO_ROOT / "evals" / "cases.jsonl"

app = FastAPI(
    title="Pipeline Incident Assistant API",
    version="1.0.0",
    description="Read-only AI agent that investigates failed Airflow runs.",
)


def _db_url() -> str:
    return os.environ.get("APPDB_URL", "postgresql://app:app@localhost:5433/sales")


def _load_dev_cases() -> list[dict[str, Any]]:
    if not DEV_CASES_PATH.exists():
        return []
    return [json.loads(line) for line in DEV_CASES_PATH.read_text().splitlines() if line.strip()]


def _find_dev_case(case_id: str) -> dict[str, Any] | None:
    for case in _load_dev_cases():
        if case["case_id"] == case_id:
            return case
    return None


class CreateInvestigationRequest(BaseModel):
    dag_id: str
    run_id: str
    task_id: str | None = None
    case_id: str | None = None


def _run_investigation_job(
    investigation_id: str,
    dag_id: str,
    run_id: str,
    task_id: str | None,
    log_file: str | None,
    data_file: str | None,
) -> None:
    try:
        result = investigate(
            dag_id=dag_id,
            run_id=run_id,
            task_id=task_id,
            log_file=log_file,
            data_file=data_file,
        )
        stored_report = result.report.model_dump()
        stored_report["steps"] = result.steps
        stored_report["repaired"] = result.repaired
        stored_report["tool_trace"] = [t.model_dump() for t in result.tool_trace]

        with psycopg.connect(_db_url(), connect_timeout=5) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE investigations
                    SET status = %s, report = %s::jsonb, tokens = %s, latency_ms = %s
                    WHERE id = %s
                    """,
                    (
                        "completed",
                        json.dumps(stored_report),
                        result.tokens,
                        result.latency_ms,
                        investigation_id,
                    ),
                )
            conn.commit()
    except Exception as exc:
        err_report = {
            "root_cause": f"Investigation failed: {exc}",
            "failure_type": "unknown",
            "summary": str(exc),
            "evidence": [],
            "proposed_fix": "Check server logs, API credentials, and Airflow/database connectivity.",
            "confidence": "low",
            "sources": [],
            "steps": 0,
            "repaired": False,
            "tool_trace": [],
        }
        try:
            with psycopg.connect(_db_url(), connect_timeout=5) as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        UPDATE investigations
                        SET status = %s, report = %s::jsonb
                        WHERE id = %s
                        """,
                        ("failed", json.dumps(err_report), investigation_id),
                    )
                conn.commit()
        except Exception:
            pass


def _list_airflow_runs(state: str = "failed", limit: int = 25) -> list[dict[str, Any]]:
    base = _airflow_base_url()
    runs: list[dict[str, Any]] = []
    with httpx.Client(timeout=15.0) as client:
        token = _get_airflow_token(client)
        headers = {"Authorization": f"Bearer {token}"}

        def _fetch_dags():
            resp = client.get(f"{base}/api/v2/dags", headers=headers, params={"limit": 100})
            resp.raise_for_status()
            return resp.json().get("dags", [])

        dags = _with_retries(_fetch_dags)
        for dag in dags:
            dag_id = dag["dag_id"]

            def _fetch_runs(did=dag_id):
                resp = client.get(
                    f"{base}/api/v2/dags/{did}/dagRuns",
                    headers=headers,
                    params={"state": state, "limit": limit, "order_by": "-start_date"},
                )
                resp.raise_for_status()
                return resp.json().get("dag_runs", [])

            for run in _with_retries(_fetch_runs):
                runs.append(
                    {
                        "dag_id": dag_id,
                        "run_id": run.get("dag_run_id") or run.get("run_id"),
                        "state": run.get("state"),
                        "start_date": run.get("start_date"),
                        "end_date": run.get("end_date"),
                    }
                )
    runs.sort(key=lambda r: r.get("start_date") or "", reverse=True)
    return runs[:limit]


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/runs")
def get_runs(state: str = Query(default="failed"), limit: int = Query(default=25, ge=1, le=100)) -> dict[str, Any]:
    try:
        runs = _list_airflow_runs(state=state, limit=limit)
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"Failed to query Airflow API: {exc}") from exc
    return {"state": state, "count": len(runs), "runs": runs}


@app.get("/demo-cases")
def get_demo_cases() -> dict[str, Any]:
    """Return dev fixture cases for local demos (never exposes held-out test cases)."""
    cases = [
        {
            "case_id": c["case_id"],
            "dag_id": c["dag_id"],
            "run_id": c["run_id"],
            "task_id": c["failed_task"],
            "exception_type": c.get("exception_type"),
        }
        for c in _load_dev_cases()
    ]
    return {"count": len(cases), "cases": cases}


@app.post("/investigations", status_code=202)
def create_investigation(
    payload: CreateInvestigationRequest,
    background_tasks: BackgroundTasks,
) -> dict[str, Any]:
    log_file: str | None = None
    data_file: str | None = None
    task_id = payload.task_id
    dag_id = payload.dag_id
    run_id = payload.run_id

    if payload.case_id:
        case = _find_dev_case(payload.case_id)
        if not case:
            raise HTTPException(status_code=404, detail=f"Dev case '{payload.case_id}' not found.")
        dag_id = case["dag_id"]
        run_id = case["run_id"]
        task_id = case["failed_task"]
        log_file = str(REPO_ROOT / case["log_file"])
        data_file = str(REPO_ROOT / case["data_file"]) if case.get("data_file") else None

    investigation_id = str(uuid.uuid4())
    with psycopg.connect(_db_url(), connect_timeout=5) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO investigations (id, dag_id, run_id, status)
                VALUES (%s, %s, %s, %s)
                """,
                (investigation_id, dag_id, run_id, "running"),
            )
        conn.commit()

    background_tasks.add_task(
        _run_investigation_job,
        investigation_id,
        dag_id,
        run_id,
        task_id,
        log_file,
        data_file,
    )
    return {
        "id": investigation_id,
        "dag_id": dag_id,
        "run_id": run_id,
        "status": "running",
    }


@app.get("/investigations")
def list_investigations(limit: int = Query(default=20, ge=1, le=100)) -> dict[str, Any]:
    with psycopg.connect(_db_url(), connect_timeout=5) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT id, dag_id, run_id, status, report, tokens, latency_ms, created_at
                FROM investigations
                ORDER BY created_at DESC
                LIMIT %s
                """,
                (limit,),
            )
            rows = cur.fetchall()
    items = [
        {
            "id": str(r[0]),
            "dag_id": r[1],
            "run_id": r[2],
            "status": r[3],
            "report": r[4],
            "tokens": r[5],
            "latency_ms": r[6],
            "created_at": r[7].isoformat() if r[7] else None,
        }
        for r in rows
    ]
    return {"count": len(items), "investigations": items}


@app.get("/investigations/{investigation_id}")
def get_investigation(investigation_id: str) -> dict[str, Any]:
    try:
        uid = str(uuid.UUID(investigation_id))
    except ValueError as exc:
        raise HTTPException(status_code=400, detail="Invalid investigation ID format.") from exc

    with psycopg.connect(_db_url(), connect_timeout=5) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT id, dag_id, run_id, status, report, tokens, latency_ms, created_at
                FROM investigations
                WHERE id = %s
                """,
                (uid,),
            )
            row = cur.fetchone()
    if not row:
        raise HTTPException(status_code=404, detail="Investigation not found.")

    return {
        "id": str(row[0]),
        "dag_id": row[1],
        "run_id": row[2],
        "status": row[3],
        "report": row[4],
        "tokens": row[5],
        "latency_ms": row[6],
        "created_at": row[7].isoformat() if row[7] else None,
    }
