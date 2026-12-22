"""Database and schema inspection tools (Phase 3: get_schema)."""

from __future__ import annotations

import csv
import json
import os
from pathlib import Path
from typing import Any

import psycopg

REPO_ROOT = Path(__file__).resolve().parents[2]
DATA_DIR = REPO_ROOT / "data"


def get_appdb_url() -> str:
    return os.environ.get("APPDB_URL", "postgresql://app:app@localhost:5433/sales")


def _read_csv_columns(path: Path) -> list[str] | None:
    if not path.exists() or path.stat().st_size == 0:
        return None
    with path.open(newline="", errors="replace") as f:
        reader = csv.reader(f)
        header = next(reader, None)
        return header if header else None


def _get_last_good_snapshot(source: str) -> dict[str, Any] | None:
    with psycopg.connect(get_appdb_url(), connect_timeout=5) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT columns, captured_at
                FROM schema_snapshots
                WHERE source = %s
                ORDER BY captured_at DESC, id DESC
                LIMIT 1
                """,
                (source,),
            )
            row = cur.fetchone()
    if not row:
        return None
    columns, captured_at = row
    return {
        "columns": columns,
        "captured_at": captured_at.isoformat() if captured_at else None,
    }


def _get_table_columns(table_name: str) -> list[dict[str, str]] | None:
    with psycopg.connect(get_appdb_url(), connect_timeout=5) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT column_name, data_type
                FROM information_schema.columns
                WHERE table_schema = 'public' AND table_name = %s
                ORDER BY ordinal_position
                """,
                (table_name,),
            )
            rows = cur.fetchall()
    if not rows:
        return None
    return [{"name": col, "type": dtype} for col, dtype in rows]


def get_schema(
    source: str,
    *,
    data_file: str | Path | None = None,
) -> dict[str, Any]:
    """Compare current columns for a CSV or table against its last good snapshot."""
    result: dict[str, Any] = {"source": source}

    # Fetch last good snapshot from schema_snapshots table.
    snapshot = None
    try:
        snapshot = _get_last_good_snapshot(source)
    except Exception as exc:
        result["snapshot_error"] = f"Could not query schema_snapshots: {exc}"

    if snapshot:
        result["last_good_columns"] = snapshot["columns"]
        result["last_good_captured_at"] = snapshot["captured_at"]
    else:
        result["last_good_columns"] = None

    # Inspect current schema from CSV fixture, local data/, or Postgres table.
    current_columns: list[str] | list[dict[str, str]] | None = None
    if data_file is not None:
        current_columns = _read_csv_columns(Path(data_file))
        result["inspected_path"] = str(data_file)
    elif source.endswith(".csv"):
        csv_path = DATA_DIR / Path(source).name
        current_columns = _read_csv_columns(csv_path)
        result["inspected_path"] = str(csv_path)
    else:
        try:
            current_columns = _get_table_columns(source)
        except Exception as exc:
            result["table_error"] = f"Could not query information_schema: {exc}"

    result["current_columns"] = current_columns

    # Compute exact diff when both sides are column-name lists.
    last_cols = snapshot["columns"] if snapshot else None
    if (
        isinstance(last_cols, list)
        and isinstance(current_columns, list)
        and all(isinstance(c, str) for c in last_cols)
        and all(isinstance(c, str) for c in current_columns)
    ):
        last_set = set(last_cols)
        curr_set = set(current_columns)
        result["diff"] = {
            "missing_columns": [c for c in last_cols if c not in curr_set],
            "added_columns": [c for c in current_columns if c not in last_set],
        }

    return result


def seed_schema_snapshots() -> list[str]:
    """Capture baseline column snapshots for all CSV files in data/."""
    seeded: list[str] = []
    with psycopg.connect(get_appdb_url(), connect_timeout=5) as conn:
        with conn.cursor() as cur:
            for csv_path in sorted(DATA_DIR.glob("*.csv")):
                cols = _read_csv_columns(csv_path)
                if not cols:
                    continue
                cur.execute(
                    "SELECT 1 FROM schema_snapshots WHERE source = %s LIMIT 1",
                    (csv_path.name,),
                )
                if cur.fetchone():
                    continue
                cur.execute(
                    "INSERT INTO schema_snapshots (source, columns) VALUES (%s, %s::jsonb)",
                    (csv_path.name, json.dumps(cols)),
                )
                seeded.append(csv_path.name)
        conn.commit()
    return seeded


if __name__ == "__main__":
    from dotenv import load_dotenv

    load_dotenv()
    created = seed_schema_snapshots()
    print(f"Seeded schema_snapshots: {created or 'already seeded'}")
