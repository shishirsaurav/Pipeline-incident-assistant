"""Hybrid runbook search (pgvector cosine + Postgres full-text merged via RRF)."""

from __future__ import annotations

import os
import re
from typing import Any

import psycopg
from google import genai
from google.genai import types

DEFAULT_EMBEDDING_MODEL = "gemini-embedding-001"
EMBEDDING_DIM = 1536
RRF_K = 60
CANDIDATE_LIMIT = 15
DEFAULT_TOP_K = 5


def build_or_tsquery(query: str) -> str:
    """Build a safe OR-joined Postgres tsquery string so multi-word queries don't require every term."""
    tokens = re.findall(r"[A-Za-z0-9_]+", query.lower())
    unique = list(dict.fromkeys(t for t in tokens if len(t) >= 2))[:20]
    return " | ".join(unique)


def _get_appdb_url() -> str:
    return os.environ.get("APPDB_URL", "postgresql://app:app@localhost:5433/sales")


def _vector_literal(vec: list[float]) -> str:
    return "[" + ",".join(f"{x:.8f}" for x in vec) + "]"


def _embed_query(query: str) -> list[float]:
    api_key = os.environ.get("GEMINI_API_KEY") or os.environ.get("GOOGLE_API_KEY")
    if not api_key:
        raise RuntimeError("GEMINI_API_KEY is not set.")
    model = os.environ.get("GEMINI_EMBEDDING_MODEL", DEFAULT_EMBEDDING_MODEL)
    client = genai.Client(api_key=api_key)
    response = client.models.embed_content(
        model=model,
        contents=query,
        config=types.EmbedContentConfig(
            task_type="RETRIEVAL_QUERY",
            output_dimensionality=EMBEDDING_DIM,
        ),
    )
    return list(response.embeddings[0].values)


def reciprocal_rank_fusion(
    vector_rows: list[tuple[int, str, str]],
    fts_rows: list[tuple[int, str, str]],
    *,
    k: int = RRF_K,
    top_k: int = DEFAULT_TOP_K,
) -> list[dict[str, Any]]:
    """Merge ranked vector and full-text hits using Reciprocal Rank Fusion."""
    merged: dict[int, dict[str, Any]] = {}

    for rank, (row_id, source, content) in enumerate(vector_rows, start=1):
        entry = merged.setdefault(
            row_id,
            {"id": row_id, "source": source, "content": content, "rrf_score": 0.0, "vector_rank": None, "fts_rank": None},
        )
        entry["vector_rank"] = rank
        entry["rrf_score"] += 1.0 / (k + rank)

    for rank, (row_id, source, content) in enumerate(fts_rows, start=1):
        entry = merged.setdefault(
            row_id,
            {"id": row_id, "source": source, "content": content, "rrf_score": 0.0, "vector_rank": None, "fts_rank": None},
        )
        entry["fts_rank"] = rank
        entry["rrf_score"] += 1.0 / (k + rank)

    ranked = sorted(merged.values(), key=lambda x: x["rrf_score"], reverse=True)
    for item in ranked:
        item["rrf_score"] = round(item["rrf_score"], 6)
    return ranked[:top_k]


def search_runbooks(query: str, *, top_k: int = DEFAULT_TOP_K) -> dict[str, Any]:
    """Return top `top_k` runbook chunks combining vector and full-text search via RRF."""
    if not query.strip():
        return {"error": "Query must not be empty.", "results": []}

    vector_error: str | None = None
    vec_literal: str | None = None
    try:
        vec_literal = _vector_literal(_embed_query(query))
    except Exception as exc:
        vector_error = str(exc)

    vector_rows: list[tuple[int, str, str]] = []
    fts_rows: list[tuple[int, str, str]] = []

    try:
        with psycopg.connect(_get_appdb_url(), connect_timeout=5) as conn:
            with conn.cursor() as cur:
                if vec_literal is not None:
                    cur.execute(
                        """
                        SELECT id, source, content
                        FROM runbook_chunks
                        WHERE embedding IS NOT NULL
                        ORDER BY embedding <=> %s::vector
                        LIMIT %s
                        """,
                        (vec_literal, CANDIDATE_LIMIT),
                    )
                    vector_rows = list(cur.fetchall())

                ts_query = build_or_tsquery(query)
                if ts_query:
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
    except Exception as exc:
        return {"error": f"Runbook search failed: {exc}", "results": []}

    results = reciprocal_rank_fusion(vector_rows, fts_rows, top_k=top_k)
    payload: dict[str, Any] = {
        "query": query,
        "result_count": len(results),
        "sources": sorted({r["source"] for r in results}),
        "results": [
            {
                "source": r["source"],
                "content": r["content"],
                "rrf_score": r["rrf_score"],
                "vector_rank": r["vector_rank"],
                "fts_rank": r["fts_rank"],
            }
            for r in results
        ],
    }
    if vector_error:
        payload["vector_warning"] = f"Fell back to full-text only: {vector_error}"
    return payload
