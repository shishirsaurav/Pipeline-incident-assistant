"""Unit tests for RRF hybrid search, runbook chunking, and eval scoring."""

from __future__ import annotations

from agent.tools.search import build_or_tsquery, reciprocal_rank_fusion
from evals.run_eval import _score_case, _summarize
from runbooks.ingest import chunk_markdown


class TestChunkingAndRRF:
    def test_chunk_markdown_preserves_title_per_section(self) -> None:
        md = "# Runbook: Test\n\n## Symptoms\nBad stuff.\n\n## Fix\nDo good stuff.\n"
        chunks = chunk_markdown(md)
        assert len(chunks) == 2
        assert chunks[0].startswith("# Runbook: Test\n\n## Symptoms")
        assert chunks[1].startswith("# Runbook: Test\n\n## Fix")

    def test_chunk_markdown_empty(self) -> None:
        assert chunk_markdown("") == []
        assert chunk_markdown("   \n  ") == []

    def test_build_or_tsquery_sanitizes_and_joins_with_or(self) -> None:
        q = build_or_tsquery("ValueError: Missing 'amount' & amount!! (a)")
        assert q == "valueerror | missing | amount"

    def test_rrf_boosts_items_in_both_lists_and_caps_top_k(self) -> None:
        vector_rows = [
            (1, "a.md", "doc a"),
            (2, "b.md", "doc b"),
            (3, "c.md", "doc c"),
        ]
        fts_rows = [
            (2, "b.md", "doc b"),
            (4, "d.md", "doc d"),
            (5, "e.md", "doc e"),
        ]
        merged = reciprocal_rank_fusion(vector_rows, fts_rows, k=60, top_k=3)
        assert len(merged) == 3
        # Doc 2 appears in both (vector rank 2, fts rank 1) -> highest RRF score
        assert merged[0]["id"] == 2
        assert merged[0]["rrf_score"] == round((1 / 62) + (1 / 61), 6)
        assert merged[0]["vector_rank"] == 2
        assert merged[0]["fts_rank"] == 1


class TestEvalScoring:
    def test_score_case_and_summarize_excludes_errors_from_latency(self) -> None:
        case_ok = {
            "case_id": "c1",
            "dag_id": "sales_pipeline",
            "failure_type": "schema_change",
            "expected_evidence_keywords": ["amount", "total_amount"],
            "expected_runbook": "schema_change.md",
        }
        res_ok = {
            "report": {
                "root_cause": "Column amount renamed to total_amount",
                "failure_type": "schema_change",
                "summary": "Schema mismatch.",
                "evidence": ["Missing columns {'amount'}", "Added total_amount"],
                "sources": ["schema_change.md"],
            },
            "steps": 3,
            "tokens": 6000,
            "latency_ms": 5000,
            "repaired": False,
            "tool_trace": [
                {"step": 2, "tool": "search_runbooks", "args": {}, "result_preview": "schema_change.md"}
            ],
        }
        case_err = {
            "case_id": "c2",
            "dag_id": "orders_pipeline",
            "failure_type": "duplicates",
            "expected_evidence_keywords": ["duplicate"],
            "expected_runbook": "duplicates.md",
        }
        res_err = {
            "report": {
                "root_cause": "Eval error: 429",
                "failure_type": "unknown",
                "summary": "429",
                "evidence": [],
                "sources": [],
            },
            "steps": 0,
            "tokens": 0,
            "latency_ms": 0,
            "repaired": False,
            "tool_trace": [],
        }

        s1 = _score_case(case_ok, res_ok)
        s2 = _score_case(case_err, res_err)
        assert s1["type_correct"] and s1["runbook_cited"] and s1["evidence_all_kw"]
        assert not s2["type_correct"] and not s2["runbook_cited"] and not s2["evidence_backed"]

        summary = _summarize([s1, s2])
        assert summary["error_count"] == 1
        assert summary["type_accuracy"] == 0.5
        # Averages ignore steps==0 error rows
        assert summary["avg_steps"] == 3.0
        assert summary["avg_tokens"] == 6000
        assert summary["avg_latency_ms"] == 5000
