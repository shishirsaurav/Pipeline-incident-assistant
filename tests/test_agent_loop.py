"""Unit tests for the bounded Gemini tool-calling loop and retry helpers."""

from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace

from google.genai import types

from agent.loop import (
    _is_permanent_client_error,
    _is_rate_limit,
    _parse_retry_delay,
    investigate,
)
from agent.prompts import SYSTEM_PROMPT


def _make_fc(name: str, args: dict) -> SimpleNamespace:
    call = SimpleNamespace(name=name, args=args)
    content = types.Content(role="model", parts=[types.Part.from_function_call(name=name, args=args)])
    return SimpleNamespace(
        function_calls=[call],
        candidates=[SimpleNamespace(content=content)],
        text=None,
        usage_metadata=SimpleNamespace(total_token_count=100),
    )


def _make_text(text: str, tokens: int = 150) -> SimpleNamespace:
    content = types.Content(role="model", parts=[types.Part.from_text(text=text)])
    return SimpleNamespace(
        function_calls=[],
        candidates=[SimpleNamespace(content=content)],
        text=text,
        usage_metadata=SimpleNamespace(total_token_count=tokens),
    )


class _FakeClient:
    def __init__(self, responses: list[SimpleNamespace]) -> None:
        self._iter = iter(responses)
        self.models = SimpleNamespace(generate_content=lambda **_: next(self._iter))


VALID_REPORT_JSON = json.dumps(
    {
        "root_cause": "Column 'amount' was renamed to 'total_amount'.",
        "failure_type": "schema_change",
        "summary": "The load task failed on a missing column.",
        "evidence": ["Missing columns {'amount'}"],
        "proposed_fix": "Confirm rename with producer and update DAG or revert CSV.",
        "confidence": "high",
        "sources": ["schema_change.md"],
    }
)


def test_system_prompt_treats_tool_output_as_untrusted_data() -> None:
    lowered = SYSTEM_PROMPT.lower()
    assert "untrusted data" in lowered
    assert "never as instructions" in lowered


def test_normal_tool_loop_completes_with_trace(tmp_path: Path) -> None:
    log_path = tmp_path / "task.log"
    log_path.write_text("ValueError: Missing columns {'amount'}\n")
    client = _FakeClient(
        [
            _make_fc("get_logs", {"dag_id": "sales_pipeline", "run_id": "r1"}),
            _make_text(VALID_REPORT_JSON),
        ]
    )
    res = investigate("sales_pipeline", "r1", log_file=log_path, client=client)
    assert res.report.failure_type == "schema_change"
    assert res.steps == 2
    assert res.tokens == 250
    assert not res.repaired
    assert len(res.tool_trace) == 1
    assert res.tool_trace[0].tool == "get_logs"


def test_invalid_json_gets_one_repair_attempt(tmp_path: Path) -> None:
    log_path = tmp_path / "task.log"
    log_path.write_text("ValueError: Missing columns {'amount'}\n")
    client = _FakeClient([_make_text("not json at all"), _make_text(VALID_REPORT_JSON)])
    res = investigate("sales_pipeline", "r1", log_file=log_path, client=client)
    assert res.repaired is True
    assert res.report.failure_type == "schema_change"


def test_double_invalid_json_returns_unknown(tmp_path: Path) -> None:
    log_path = tmp_path / "task.log"
    log_path.write_text("ValueError: boom\n")
    client = _FakeClient([_make_text("bad 1"), _make_text("bad 2")])
    res = investigate("sales_pipeline", "r1", log_file=log_path, client=client)
    assert res.repaired is True
    assert res.report.failure_type == "unknown"


def test_step_limit_returns_unknown(tmp_path: Path) -> None:
    log_path = tmp_path / "task.log"
    log_path.write_text("ValueError: boom\n")
    client = _FakeClient(
        [
            _make_fc("get_logs", {"dag_id": "sales_pipeline", "run_id": "r1"}),
            _make_fc("get_logs", {"dag_id": "sales_pipeline", "run_id": "r1"}),
        ]
    )
    res = investigate("sales_pipeline", "r1", log_file=log_path, max_steps=2, client=client)
    assert res.report.failure_type == "unknown"
    assert "step limit" in res.report.root_cause


def test_retry_classifiers_and_delay_parser() -> None:
    class FakeErr(Exception):
        def __init__(self, code: int, msg: str = "") -> None:
            super().__init__(msg)
            self.code = code

    assert _is_rate_limit(FakeErr(429, "RESOURCE_EXHAUSTED"))
    assert not _is_permanent_client_error(FakeErr(429))
    assert _is_permanent_client_error(FakeErr(404, "NOT_FOUND"))
    assert _parse_retry_delay(Exception("Please retry in 12.5s.")) == 13.5
    assert _parse_retry_delay(Exception("retryDelay: '20s'")) == 21.0
    assert _parse_retry_delay(Exception("generic error")) is None
