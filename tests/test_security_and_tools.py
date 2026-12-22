"""Unit tests for SQL guardrails, secret masking, and Airflow log formatting."""

from __future__ import annotations

import httpx
import pytest

from agent.tools.airflow import _format_airflow_log_response, _tail_lines, mask_secrets
from agent.tools.database import validate_readonly_sql


class TestValidateReadonlySQL:
    @pytest.mark.parametrize(
        "sql",
        [
            "SELECT * FROM clean_sales LIMIT 10",
            "SELECT order_date, SUM(amount) FROM clean_sales GROUP BY order_date;",
            "WITH recent AS (SELECT * FROM raw_orders) SELECT COUNT(*) FROM recent",
            "SELECT order_id FROM raw_sales UNION SELECT order_id FROM raw_orders",
        ],
    )
    def test_allows_single_select(self, sql: str) -> None:
        normalized = validate_readonly_sql(sql)
        assert not normalized.endswith(";")
        assert len(normalized) > 0

    @pytest.mark.parametrize(
        "sql",
        [
            "",
            "   ",
            "DROP TABLE raw_sales",
            "DELETE FROM clean_sales WHERE order_id = 1",
            "INSERT INTO raw_sales (order_id) VALUES ('1')",
            "UPDATE raw_sales SET amount = '0'",
            "TRUNCATE TABLE raw_sales",
            "CREATE TABLE evil (id int)",
            "SELECT * FROM clean_sales; DROP TABLE raw_sales",
            "SELECT * INTO new_table FROM clean_sales",
            "SELECT * FROM investigations",
            "SELECT * FROM public.runbook_chunks",
            "SELECT * FROM eval_tmp.raw_sales",
            "SELECT * FROM eval_answers",
        ],
    )
    def test_blocks_unsafe_queries(self, sql: str) -> None:
        with pytest.raises(ValueError):
            validate_readonly_sql(sql)


class TestAirflowHelpers:
    def test_mask_secrets_redacts_common_patterns(self) -> None:
        raw = (
            "conn=postgresql://app:s3cr3tPass!@appdb:5432/sales "
            "Authorization: Bearer eyJhbGciOiJIUzI1NiJ9.payload.sig "
            "api_key=sk-test-9999 password='myPassword1' secret=topsecret"
        )
        masked = mask_secrets(raw)
        for leaked in ("s3cr3tPass!", "eyJhbGciOiJIUzI1NiJ9", "sk-test-9999", "myPassword1", "topsecret"):
            assert leaked not in masked
        assert "***" in masked

    def test_tail_lines_truncates_and_notes_omitted(self) -> None:
        text = "\n".join(f"line {i}" for i in range(250))
        tailed = _tail_lines(text, 200)
        lines = tailed.splitlines()
        assert lines[0] == "... (50 earlier lines omitted) ..."
        assert lines[1] == "line 50"
        assert lines[-1] == "line 249"
        assert len(lines) == 201

    def test_format_airflow3_json_logs(self) -> None:
        resp = httpx.Response(
            200,
            headers={"content-type": "application/json"},
            json={
                "content": [
                    {"event": "::group::Pre Execute"},
                    {"timestamp": "2026-12-22T00:00:00Z", "level": "info", "event": "Reading sales.csv"},
                    {"event": "::endgroup::"},
                    {
                        "timestamp": "2026-12-22T00:00:01Z",
                        "level": "error",
                        "event": "Task failed",
                        "error_detail": "ValueError: Missing columns {'amount'}",
                    },
                ]
            },
        )
        formatted = _format_airflow_log_response(resp)
        assert "::group::" not in formatted
        assert "::endgroup::" not in formatted
        assert "[2026-12-22T00:00:00Z] INFO - Reading sales.csv" in formatted
        assert "ValueError: Missing columns {'amount'}" in formatted

    def test_format_airflow_plain_text_fallback(self) -> None:
        resp = httpx.Response(200, headers={"content-type": "text/plain"}, text="plain log line")
        assert _format_airflow_log_response(resp) == "plain log line"
