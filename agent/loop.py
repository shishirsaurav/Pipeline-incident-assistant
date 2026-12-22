"""Gemini tool-calling investigation loop (all 5 read-only tools)."""

from __future__ import annotations

import argparse
import json
import os
import re
import time
from pathlib import Path
from typing import Any, Callable

from dotenv import load_dotenv
from google import genai
from google.genai import types
from pydantic import ValidationError

from agent.prompts import SYSTEM_PROMPT, build_prompt, build_repair_prompt
from agent.schemas import InvestigationResult, Report, ToolCallTrace
from agent.tools.airflow import get_logs, get_run_history
from agent.tools.database import get_schema, run_readonly_sql
from agent.tools.search import search_runbooks
from agent.tracing import InvestigationTracer

DEFAULT_MODEL = "gemini-3.5-flash-lite"
DEFAULT_MAX_STEPS = 8
LLM_MAX_RETRIES = 3

TOOL_DECLARATIONS = types.Tool(
    function_declarations=[
        types.FunctionDeclaration(
            name="get_logs",
            description=(
                "Fetch the last 200 log lines (with secrets masked) for a failed Airflow task run."
            ),
            parameters=types.Schema(
                type=types.Type.OBJECT,
                properties={
                    "dag_id": types.Schema(type=types.Type.STRING, description="Airflow DAG ID."),
                    "run_id": types.Schema(type=types.Type.STRING, description="Airflow run ID."),
                    "task_id": types.Schema(
                        type=types.Type.STRING,
                        description="Optional failed task ID; auto-detected if omitted.",
                    ),
                },
                required=["dag_id", "run_id"],
            ),
        ),
        types.FunctionDeclaration(
            name="get_run_history",
            description=(
                "List recent Airflow DAG runs and task states to check if a failure is isolated or recurring."
            ),
            parameters=types.Schema(
                type=types.Type.OBJECT,
                properties={
                    "dag_id": types.Schema(type=types.Type.STRING, description="Airflow DAG ID."),
                    "limit": types.Schema(
                        type=types.Type.INTEGER,
                        description="Number of recent runs to return (max 20, default 10).",
                    ),
                },
                required=["dag_id"],
            ),
        ),
        types.FunctionDeclaration(
            name="get_schema",
            description=(
                "Compare current columns of a CSV source (e.g. 'sales.csv') or Postgres table "
                "against its last good schema snapshot."
            ),
            parameters=types.Schema(
                type=types.Type.OBJECT,
                properties={
                    "source": types.Schema(
                        type=types.Type.STRING,
                        description="CSV filename (e.g. sales.csv, customers.csv, orders.csv) or table name.",
                    ),
                },
                required=["source"],
            ),
        ),
        types.FunctionDeclaration(
            name="run_readonly_sql",
            description=(
                "Run a single read-only SELECT query against appdb (max 50 rows, 10s timeout) "
                "to inspect raw_*, clean_*, or summary tables."
            ),
            parameters=types.Schema(
                type=types.Type.OBJECT,
                properties={
                    "query": types.Schema(
                        type=types.Type.STRING,
                        description="Single SELECT query in PostgreSQL dialect.",
                    ),
                },
                required=["query"],
            ),
        ),
        types.FunctionDeclaration(
            name="search_runbooks",
            description=(
                "Hybrid vector + full-text search over incident runbooks. Returns top 5 chunks with source filenames."
            ),
            parameters=types.Schema(
                type=types.Type.OBJECT,
                properties={
                    "query": types.Schema(
                        type=types.Type.STRING,
                        description="Error message or symptom keywords to search for.",
                    ),
                },
                required=["query"],
            ),
        ),
    ]
)


def _strip_code_fences(text: str) -> str:
    cleaned = text.strip()
    match = re.match(r"^```(?:json)?\s*(.*?)\s*```$", cleaned, flags=re.DOTALL | re.IGNORECASE)
    return match.group(1).strip() if match else cleaned


def _parse_retry_delay(exc: BaseException) -> float | None:
    msg = str(exc)
    match = re.search(r"retry(?: in|Delay['\"]?\s*[:=]\s*['\"]?)\s*(\d+(?:\.\d+)?)s", msg, flags=re.IGNORECASE)
    if match:
        return min(float(match.group(1)) + 1.0, 90.0)
    return None


def _is_rate_limit(exc: BaseException) -> bool:
    code = getattr(exc, "code", None)
    if code == 429:
        return True
    msg = str(exc)
    return "429" in msg or "RESOURCE_EXHAUSTED" in msg


def _is_permanent_client_error(exc: BaseException) -> bool:
    code = getattr(exc, "code", None)
    return isinstance(code, int) and 400 <= code < 500 and code != 429


def _call_llm_with_retry(
    client: genai.Client,
    model: str,
    contents: list[types.Content],
    config: types.GenerateContentConfig,
    *,
    retries: int = LLM_MAX_RETRIES,
    base_delay: float = 1.0,
):
    last_exc: BaseException | None = None
    max_attempts = max(retries, 4)
    for attempt in range(max_attempts):
        try:
            return client.models.generate_content(
                model=model,
                contents=contents,
                config=config,
            )
        except Exception as exc:
            last_exc = exc
            if _is_permanent_client_error(exc):
                raise
            if _is_rate_limit(exc):
                if attempt >= max_attempts - 1:
                    raise
                delay = _parse_retry_delay(exc) or (15.0 * (2**attempt))
                time.sleep(min(delay, 90.0))
                continue
            if attempt >= retries - 1:
                raise
            time.sleep(base_delay * (2**attempt))
    assert last_exc is not None
    raise last_exc


def _extract_tokens(response: Any) -> int:
    usage = getattr(response, "usage_metadata", None)
    if not usage:
        return 0
    total = getattr(usage, "total_token_count", None)
    if isinstance(total, int):
        return total
    prompt = getattr(usage, "prompt_token_count", 0) or 0
    candidates = getattr(usage, "candidates_token_count", 0) or 0
    return int(prompt) + int(candidates)


def _build_tool_dispatch(
    *,
    log_file: str | Path | None = None,
    data_file: str | Path | None = None,
) -> dict[str, Callable[[dict[str, Any]], dict[str, Any]]]:
    def _run_get_logs(args: dict[str, Any]) -> dict[str, Any]:
        return get_logs(
            dag_id=args["dag_id"],
            run_id=args["run_id"],
            task_id=args.get("task_id"),
            log_file=log_file,
        )

    def _run_get_schema(args: dict[str, Any]) -> dict[str, Any]:
        source = args["source"]
        use_data_file = data_file if (data_file and source.endswith(".csv")) else None
        return get_schema(source=source, data_file=use_data_file)

    def _run_get_run_history(args: dict[str, Any]) -> dict[str, Any]:
        return get_run_history(dag_id=args["dag_id"], limit=args.get("limit", 10))

    def _run_readonly_sql(args: dict[str, Any]) -> dict[str, Any]:
        return run_readonly_sql(query=args["query"])

    def _run_search_runbooks(args: dict[str, Any]) -> dict[str, Any]:
        return search_runbooks(query=args["query"])

    return {
        "get_logs": _run_get_logs,
        "get_run_history": _run_get_run_history,
        "get_schema": _run_get_schema,
        "run_readonly_sql": _run_readonly_sql,
        "search_runbooks": _run_search_runbooks,
    }


def investigate(
    dag_id: str,
    run_id: str,
    *,
    task_id: str | None = None,
    log_file: str | Path | None = None,
    data_file: str | Path | None = None,
    max_steps: int = DEFAULT_MAX_STEPS,
    model: str | None = None,
    client: genai.Client | None = None,
) -> InvestigationResult:
    """Investigate a failed Airflow run with a bounded Gemini tool-calling loop."""
    load_dotenv()
    started = time.perf_counter()
    model_name = model or os.environ.get("GEMINI_MODEL", DEFAULT_MODEL)

    if client is None:
        api_key = os.environ.get("GEMINI_API_KEY") or os.environ.get("GOOGLE_API_KEY")
        if not api_key:
            raise RuntimeError(
                "GEMINI_API_KEY is not set. Add GEMINI_API_KEY=... to .env before running live investigations."
            )
        client = genai.Client(api_key=api_key)

    dispatch = _build_tool_dispatch(log_file=log_file, data_file=data_file)
    config = types.GenerateContentConfig(
        system_instruction=SYSTEM_PROMPT,
        tools=[TOOL_DECLARATIONS],
        automatic_function_calling=types.AutomaticFunctionCallingConfig(disable=True),
        temperature=0.0,
    )
    repair_config = types.GenerateContentConfig(
        system_instruction=SYSTEM_PROMPT,
        temperature=0.0,
        response_mime_type="application/json",
    )

    contents: list[types.Content] = [
        types.Content(
            role="user",
            parts=[types.Part.from_text(text=build_prompt(dag_id, run_id, task_id=task_id))],
        )
    ]

    total_tokens = 0
    trace: list[ToolCallTrace] = []
    repaired = False
    tracer = InvestigationTracer(dag_id=dag_id, run_id=run_id, model=model_name)

    for step in range(1, max_steps + 1):
        response = _call_llm_with_retry(client, model_name, contents, config)
        total_tokens += _extract_tokens(response)

        function_calls = getattr(response, "function_calls", None) or []
        if function_calls:
            contents.append(response.candidates[0].content)
            response_parts: list[types.Part] = []
            for call in function_calls:
                args = dict(call.args or {})
                handler = dispatch.get(call.name)
                if handler is None:
                    result: dict[str, Any] = {"error": f"Unknown tool: {call.name}"}
                else:
                    try:
                        result = handler(args)
                    except Exception as exc:
                        result = {"error": f"Tool {call.name} failed: {exc}"}

                preview = json.dumps(result)[:240]
                tracer.log_tool(call.name, args, preview)
                trace.append(
                    ToolCallTrace(step=step, tool=call.name, args=args, result_preview=preview)
                )
                response_parts.append(
                    types.Part.from_function_response(name=call.name, response=result)
                )

            contents.append(types.Content(role="user", parts=response_parts))
            continue

        # Model returned a final text response; validate against Report schema.
        raw_text = _strip_code_fences(getattr(response, "text", "") or "")
        try:
            report = Report.model_validate_json(raw_text)
        except ValidationError as exc:
            # One repair attempt for invalid structured output.
            repaired = True
            contents.append(response.candidates[0].content)
            contents.append(
                types.Content(
                    role="user",
                    parts=[types.Part.from_text(text=build_repair_prompt(str(exc)))],
                )
            )
            repair_resp = _call_llm_with_retry(client, model_name, contents, repair_config)
            total_tokens += _extract_tokens(repair_resp)
            repaired_text = _strip_code_fences(getattr(repair_resp, "text", "") or "")
            try:
                report = Report.model_validate_json(repaired_text)
            except ValidationError as repair_exc:
                report = Report.unknown(f"invalid report after repair attempt: {repair_exc.errors()[0]['msg']}")

        latency_ms = int((time.perf_counter() - started) * 1000)
        tracer.finish(report.model_dump(), tokens=total_tokens, latency_ms=latency_ms, steps=step)
        return InvestigationResult(
            dag_id=dag_id,
            run_id=run_id,
            report=report,
            steps=step,
            tokens=total_tokens,
            latency_ms=latency_ms,
            repaired=repaired,
            tool_trace=trace,
        )

    latency_ms = int((time.perf_counter() - started) * 1000)
    fallback_report = Report.unknown(f"step limit reached ({max_steps})")
    tracer.finish(fallback_report.model_dump(), tokens=total_tokens, latency_ms=latency_ms, steps=max_steps)
    return InvestigationResult(
        dag_id=dag_id,
        run_id=run_id,
        report=fallback_report,
        steps=max_steps,
        tokens=total_tokens,
        latency_ms=latency_ms,
        repaired=repaired,
        tool_trace=trace,
    )


def _load_dev_case(case_id: str) -> dict[str, Any]:
    path = Path("evals/cases.jsonl")
    for line in path.read_text().splitlines():
        if not line.strip():
            continue
        case = json.loads(line)
        if case["case_id"] == case_id:
            return case
    raise SystemExit(f"Case '{case_id}' not found in {path}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Investigate a failed Airflow run with Gemini.")
    parser.add_argument("--case", help="Dev case_id from evals/cases.jsonl (e.g. sc_01).")
    parser.add_argument("--dag-id", help="Airflow DAG ID (for live runs).")
    parser.add_argument("--run-id", help="Airflow run ID (for live runs).")
    parser.add_argument("--task-id", help="Optional failed task ID.")
    args = parser.parse_args()

    if args.case:
        case = _load_dev_case(args.case)
        res = investigate(
            dag_id=case["dag_id"],
            run_id=case["run_id"],
            task_id=case["failed_task"],
            log_file=case["log_file"],
            data_file=case["data_file"],
        )
    elif args.dag_id and args.run_id:
        res = investigate(dag_id=args.dag_id, run_id=args.run_id, task_id=args.task_id)
    else:
        parser.error("Provide either --case <case_id> or both --dag-id and --run-id.")

    print(res.model_dump_json(indent=2))


if __name__ == "__main__":
    main()
