"""Split runbooks/*.md by section, embed with Gemini, and load into pgvector."""

from __future__ import annotations

import os
import re
from pathlib import Path

import psycopg
from dotenv import load_dotenv
from google import genai
from google.genai import types

RUNBOOKS_DIR = Path(__file__).resolve().parent
EMBEDDING_DIM = 1536
DEFAULT_EMBEDDING_MODEL = "gemini-embedding-001"


def chunk_markdown(text: str) -> list[str]:
    """Split markdown into section-level chunks, preserving the document title."""
    lines = text.strip().splitlines()
    if not lines:
        return []

    title = ""
    body_start = 0
    if lines[0].startswith("# "):
        title = lines[0].strip()
        body_start = 1

    body = "\n".join(lines[body_start:]).strip()
    sections = re.split(r"(?m)^(?=## )", body)
    chunks: list[str] = []
    for section in sections:
        cleaned = section.strip()
        if not cleaned:
            continue
        chunk = f"{title}\n\n{cleaned}" if title else cleaned
        chunks.append(chunk)
    return chunks


def _embed_batch(
    client: genai.Client,
    model: str,
    texts: list[str],
) -> list[list[float]]:
    response = client.models.embed_content(
        model=model,
        contents=texts,
        config=types.EmbedContentConfig(
            task_type="RETRIEVAL_DOCUMENT",
            output_dimensionality=EMBEDDING_DIM,
        ),
    )
    return [list(emb.values) for emb in response.embeddings]


def _vector_literal(vec: list[float]) -> str:
    return "[" + ",".join(f"{x:.8f}" for x in vec) + "]"


def ingest() -> int:
    load_dotenv()
    api_key = os.environ.get("GEMINI_API_KEY") or os.environ.get("GOOGLE_API_KEY")
    if not api_key:
        raise RuntimeError("GEMINI_API_KEY is required to embed runbooks.")

    model = os.environ.get("GEMINI_EMBEDDING_MODEL", DEFAULT_EMBEDDING_MODEL)
    db_url = os.environ.get("APPDB_URL", "postgresql://app:app@localhost:5433/sales")
    client = genai.Client(api_key=api_key)

    records: list[tuple[str, str]] = []
    for md_path in sorted(RUNBOOKS_DIR.glob("*.md")):
        chunks = chunk_markdown(md_path.read_text())
        for chunk in chunks:
            records.append((md_path.name, chunk))

    if not records:
        print("No runbook markdown files found.")
        return 0

    texts = [content for _, content in records]
    embeddings = _embed_batch(client, model, texts)

    with psycopg.connect(db_url, connect_timeout=5) as conn:
        with conn.cursor() as cur:
            cur.execute("TRUNCATE TABLE runbook_chunks RESTART IDENTITY")
            for (source, content), emb in zip(records, embeddings, strict=True):
                cur.execute(
                    """
                    INSERT INTO runbook_chunks (source, content, embedding)
                    VALUES (%s, %s, %s::vector)
                    """,
                    (source, content, _vector_literal(emb)),
                )
        conn.commit()

    print(f"Ingested {len(records)} chunks from {len({s for s, _ in records})} runbooks using {model}.")
    return len(records)


if __name__ == "__main__":
    ingest()
