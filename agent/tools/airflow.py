"""Airflow inspection tools (get_logs and get_run_history with secret masking and retries)."""

from __future__ import annotations

import os
import re
import time
from pathlib import Path
from typing import Any

import httpx

DEFAULT_MAX_LINES = 200
MAX_RETRIES = 3

# Patterns for masking credentials / secrets before sending logs to the LLM.
_SECRET_PATTERNS: list[tuple[re.Pattern[str], str]] = [
    # URLs with embedded credentials: scheme://user:password@host
    (re.compile(r"([a-zA-Z][a-zA-Z0-9+.-]*://[^:/\s]+:)([^@\s]+)(@)"), r"\1***\3"),
    # Bearer / JWT tokens
    (re.compile(r"(?i)(bearer\s+)[A-Za-z0-9._\-]+"), r"\1***"),
    # Key=value or key: value secrets
    (
        re.compile(
            r"(?i)\b(api[_-]?key|password|passwd|secret|access[_-]?token|auth[_-]?token|fernet[_-]?key)"
            r"(\s*[:=]\s*['\"]?)([^'\"\s,;]+)"
        ),
        r"\1\2***",
    ),
]


def mask_secrets(text: str) -> str:
    """Redact common secret patterns from log text."""
    masked = text
    for pattern, replacement in _SECRET_PATTERNS:
        masked = pattern.sub(replacement, masked)
    return masked


def _tail_lines(text: str, max_lines: int) -> str:
    lines = text.splitlines()
    if len(lines) <= max_lines:
        return "\n".join(lines)
    omitted = len(lines) - max_lines
    return f"... ({omitted} earlier lines omitted) ...\n" + "\n".join(lines[-max_lines:])


def _with_retries(fn, *, retries: int = MAX_RETRIES, base_delay: float = 0.5):
    last_exc: BaseException | None = None
    for attempt in range(retries):
        try:
            return fn()
        except (httpx.HTTPError, httpx.TimeoutException) as exc:
            last_exc = exc
            if attempt < retries - 1:
                time.sleep(base_delay * (2**attempt))
    assert last_exc is not None
    raise last_exc


def _airflow_base_url() -> str:
    return os.environ.get("AIRFLOW_API_URL", "http://localhost:8080").rstrip("/")


def _get_airflow_token(client: httpx.Client) -> str:
    base = _airflow_base_url()
    user = os.environ.get("AIRFLOW_API_USER", "airflow")
    password = os.environ.get("AIRFLOW_API_PASSWORD", "airflow")

    def _request():
        resp = client.post(
            f"{base}/auth/token",
            json={"username": user, "password": password},
        )
        resp.raise_for_status()
        return resp.json()["access_token"]

    return _with_retries(_request)


def _fetch_logs_from_api(
    dag_id: str,
    run_id: str,
    task_id: str | None = None,
) -> dict[str, Any]:
    base = _airflow_base_url()
    with httpx.Client(timeout=15.0) as client:
        token = _get_airflow_token(client)
        headers = {"Authorization": f"Bearer {token}"}

        # If task_id isn't specified, pick the first failed task instance.
        if not task_id:
            def _list_tis():
                resp = client.get(
                    f"{base}/api/v2/dags/{dag_id}/dagRuns/{run_id}/taskInstances",
                    headers=headers,
                )
                resp.raise_for_status()
                return resp.json().get("task_instances", [])

            tis = _with_retries(_list_tis)
            failed = [ti for ti in tis if ti.get("state") == "failed"]
            if not failed:
                return {"error": f"No failed task found for {dag_id} / {run_id}"}
            chosen = failed[0]
            task_id = chosen["task_id"]
            try_number = chosen.get("try_number", 1)
        else:
            def _get_ti():
                resp = client.get(
                    f"{base}/api/v2/dags/{dag_id}/dagRuns/{run_id}/taskInstances/{task_id}",
                    headers=headers,
                )
                resp.raise_for_status()
                return resp.json()

            ti = _with_retries(_get_ti)
            try_number = ti.get("try_number", 1)

        def _get_log():
            resp = client.get(
                f"{base}/api/v2/dags/{dag_id}/dagRuns/{run_id}/taskInstances/{task_id}/logs/{try_number}",
                headers=headers,
                params={"full_content": "false"},
            )
            resp.raise_for_status()
            return _format_airflow_log_response(resp)

        raw_log = _with_retries(_get_log)
        return {"task_id": task_id, "try_number": try_number, "raw_log": raw_log}


def _format_airflow_log_response(resp: httpx.Response) -> str:
    """Convert Airflow 3 JSON log events into clean newline-delimited log lines."""
    content_type = resp.headers.get("content-type", "")
    if "application/json" not in content_type:
        return resp.text
    try:
        payload = resp.json()
    except Exception:
        return resp.text

    content = payload.get("content") if isinstance(payload, dict) else None
    if isinstance(content, str):
        return content
    if not isinstance(content, list):
        return resp.text

    lines: list[str] = []
    for entry in content:
        if isinstance(entry, str):
            lines.append(entry)
            continue
        if not isinstance(entry, dict):
            continue
        event = str(entry.get("event", ""))
        if event.startswith(("::group::", "::endgroup::")):
            continue
        ts = entry.get("timestamp", "")
        level = str(entry.get("level", "")).upper()
        error_detail = entry.get("error_detail")
        prefix = " ".join(p for p in (f"[{ts}]" if ts else "", level) if p)
        line = f"{prefix} - {event}" if prefix else event
        lines.append(line)
        if error_detail:
            lines.append(str(error_detail))
    return "\n".join(lines)


def get_logs(
    dag_id: str,
    run_id: str,
    task_id: str | None = None,
    *,
    log_file: str | Path | None = None,
    max_lines: int = DEFAULT_MAX_LINES,
) -> dict[str, Any]:
    """Return the last `max_lines` masked log lines for a failed Airflow task run."""
    if log_file is not None:
        path = Path(log_file)
        if not path.exists():
            return {"error": f"Log file not found: {path}"}
        raw = path.read_text(errors="replace")
        return {
            "dag_id": dag_id,
            "run_id": run_id,
            "task_id": task_id,
            "source": str(path),
            "logs": _tail_lines(mask_secrets(raw), max_lines),
        }

    try:
        api_result = _fetch_logs_from_api(dag_id, run_id, task_id)
    except Exception as exc:
        return {"error": f"Failed to fetch Airflow logs for {dag_id}/{run_id}: {exc}"}

    if "error" in api_result:
        return api_result

    return {
        "dag_id": dag_id,
        "run_id": run_id,
        "task_id": api_result["task_id"],
        "try_number": api_result["try_number"],
        "source": "airflow_api",
        "logs": _tail_lines(mask_secrets(api_result["raw_log"]), max_lines),
    }


def get_run_history(dag_id: str, limit: int = 10) -> dict[str, Any]:
    """Return recent DAG runs and task states from the Airflow 3 REST API."""
    limit = max(1, min(int(limit), 20))
    base = _airflow_base_url()
    try:
        with httpx.Client(timeout=15.0) as client:
            token = _get_airflow_token(client)
            headers = {"Authorization": f"Bearer {token}"}

            def _list_runs():
                resp = client.get(
                    f"{base}/api/v2/dags/{dag_id}/dagRuns",
                    headers=headers,
                    params={"limit": limit, "order_by": "-start_date"},
                )
                resp.raise_for_status()
                return resp.json().get("dag_runs", [])

            raw_runs = _with_retries(_list_runs)
            runs: list[dict[str, Any]] = []
            for run in raw_runs:
                run_id = run.get("dag_run_id") or run.get("run_id")

                def _list_tis(rid=run_id):
                    resp = client.get(
                        f"{base}/api/v2/dags/{dag_id}/dagRuns/{rid}/taskInstances",
                        headers=headers,
                    )
                    resp.raise_for_status()
                    return resp.json().get("task_instances", [])

                try:
                    tis = _with_retries(_list_tis)
                    task_states = {ti["task_id"]: ti.get("state") for ti in tis}
                except Exception:
                    task_states = {}

                runs.append(
                    {
                        "run_id": run_id,
                        "state": run.get("state"),
                        "start_date": run.get("start_date"),
                        "end_date": run.get("end_date"),
                        "task_states": task_states,
                    }
                )
    except Exception as exc:
        return {"error": f"Failed to fetch run history for {dag_id}: {exc}", "runs": []}

    return {"dag_id": dag_id, "run_count": len(runs), "runs": runs}

