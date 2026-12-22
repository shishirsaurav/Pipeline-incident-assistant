"""Benchmark Vector-only vs FTS-only vs Hybrid RRF over the runbook corpus.

Uses general diagnostic queries (never references evals/test_cases.jsonl).
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

import psycopg
from dotenv import load_dotenv

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from agent.tools.search import (
    CANDIDATE_LIMIT,
    _embed_query,
    _vector_literal,
    build_or_tsquery,
    reciprocal_rank_fusion,
)

# (query, expected_runbook) — general DE diagnostic phrasings (mix of exact error terms + natural language)
BENCH_QUERIES: list[tuple[str, str]] = [
    ("ValueError Missing columns found unexpected header rename", "schema_change.md"),
    ("downstream query failed because upstream dropped a field", "schema_change.md"),
    ("InvalidTextRepresentation invalid input syntax for numeric", "data_quality.md"),
    ("rows have null amounts and unknown categorical status", "data_quality.md"),
    ("duplicate primary keys from double delivered batch replay", "duplicates.md"),
    ("same id appears twice with conflicting values", "duplicates.md"),
    ("EmptyDataError No columns to parse zero byte file", "missing_input.md"),
    ("FileNotFoundError input csv not delivered by upstream", "missing_input.md"),
    ("AirflowNotFoundException missing conn_id or password authentication failed", "code_or_config.md"),
    ("SQL syntax typo wrong table relation name in DAG query", "code_or_config.md"),
    ("task stuck queued then SIGKILL exit code -9 heartbeat lost", "airflow_scheduler_and_workers.md"),
    ("celery worker out of memory zombie task", "airflow_scheduler_and_workers.md"),
    ("rerunning historical date range double counts aggregates", "backfills_and_idempotency.md"),
    ("QueryCanceled statement timeout deadlock too many clients", "database_locks_and_performance.md"),
    ("UnicodeDecodeError utf-8 BOM prefix on first CSV column", "etl_type_casting_and_encodings.md"),
    ("HTTP 429 Too Many Requests expired oauth token pagination", "upstream_api_and_rate_limits.md"),
    ("PermissionError Errno 13 bind mount UID mismatch", "permissions_and_volumes.md"),
    ("pipeline succeeded green with zero rows sudden volume drop", "silent_data_drift_and_anomalies.md"),
]


def _score_rankings(ranked_sources: list[str], expected: str) -> tuple[int, int, float]:
    r1 = 1 if ranked_sources and ranked_sources[0] == expected else 0
    r3 = 1 if expected in ranked_sources[:3] else 0
    mrr = 0.0
    for idx, src in enumerate(ranked_sources, start=1):
        if src == expected:
            mrr = 1.0 / idx
            break
    return r1, r3, mrr


def main() -> None:
    load_dotenv()
    db_url = os.environ.get("APPDB_URL", "postgresql://app:app@localhost:5433/sales")
    totals = {
        "vector": [0, 0, 0.0],
        "fts": [0, 0, 0.0],
        "rrf": [0, 0, 0.0],
    }

    with psycopg.connect(db_url, connect_timeout=5) as conn:
        with conn.cursor() as cur:
            for query, expected in BENCH_QUERIES:
                vec_lit = _vector_literal(_embed_query(query))
                cur.execute(
                    """
                    SELECT id, source, content FROM runbook_chunks
                    WHERE embedding IS NOT NULL
                    ORDER BY embedding <=> %s::vector
                    LIMIT %s
                    """,
                    (vec_lit, CANDIDATE_LIMIT),
                )
                vec_rows = list(cur.fetchall())

                ts_query = build_or_tsquery(query)
                cur.execute(
                    """
                    SELECT id, source, content
                    FROM runbook_chunks, to_tsquery('english', %s) AS q
                    WHERE tsv @@ q
                    ORDER BY ts_rank_cd(tsv, q) DESC
                    LIMIT %s
                    """,
                    (ts_query, CANDIDATE_LIMIT),
                )
                fts_rows = list(cur.fetchall())

                rrf_rows = reciprocal_rank_fusion(vec_rows, fts_rows, top_k=5)

                for name, srcs in [
                    ("vector", [r[1] for r in vec_rows]),
                    ("fts", [r[1] for r in fts_rows]),
                    ("rrf", [r["source"] for r in rrf_rows]),
                ]:
                    r1, r3, mrr = _score_rankings(srcs, expected)
                    totals[name][0] += r1
                    totals[name][1] += r3
                    totals[name][2] += mrr

    n = len(BENCH_QUERIES)
    print(f"=== Retrieval Benchmark ({n} queries, 12 runbooks) ===")
    print(f"  {'Method':<10} {'Recall@1':>10} {'Recall@3':>10} {'MRR':>8}")
    for name in ("vector", "fts", "rrf"):
        r1, r3, mrr = totals[name]
        print(f"  {name:<10} {r1/n*100:>9.1f}% {r3/n*100:>9.1f}% {mrr/n:>8.3f}")


if __name__ == "__main__":
    main()
