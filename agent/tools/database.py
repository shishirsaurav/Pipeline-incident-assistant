"""Database and schema inspection tools (get_schema + strict read-only SQL)."""

from __future__ import annotations

import csv
import datetime as dt
import decimal
import json
import os
from pathlib import Path
from typing import Any

import psycopg
import sqlglot
from sqlglot import exp

REPO_ROOT = Path(__file__).resolve().parents[2]
DATA_DIR = REPO_ROOT / "data"
DEFAULT_MAX_ROWS = 50
DEFAULT_TIMEOUT_MS = 10_000
BLOCKED_TABLES = {"investigations", "runbook_chunks"}
BLOCKED_NODE_TYPES = (
    exp.Insert,
    exp.Update,
    exp.Delete,
    exp.Drop,
    exp.Create,
    exp.Alter,
    exp.TruncateTable,
    exp.Command,
    exp.Into,
    exp.Lock,
)


def get_appdb_url() -> str:
    return os.environ.get("APPDB_URL", "postgresql://app:app@localhost:5433/sales")


def get_appdb_ro_url() -> str:
    return os.environ.get("APPDB_RO_URL", "postgresql://agent_ro:agent_ro@localhost:5433/sales")


def _json_safe(value: Any) -> Any:
    if isinstance(value, (dt.date, dt.datetime)):
        return value.isoformat()
    if isinstance(value, decimal.Decimal):
        return float(value)
    return value


def validate_readonly_sql(query: str) -> str:
    """Ensure SQL parses as a single read-only SELECT statement."""
    cleaned = query.strip()
    if not cleaned:
        raise ValueError("SQL query must not be empty.")

    statements = sqlglot.parse(cleaned, read="postgres")
    non_empty = [s for s in statements if s is not None]
    if len(non_empty) != 1:
        raise ValueError(f"Expected exactly 1 SQL statement, got {len(non_empty)}.")

    stmt = non_empty[0]
    if not isinstance(stmt, (exp.Select, exp.Union)):
        raise ValueError(f"Only SELECT queries are allowed (got {type(stmt).__name__}).")

    for node in stmt.walk():
        if isinstance(node, BLOCKED_NODE_TYPES):
            raise ValueError(f"Disallowed SQL operation: {type(node).__name__}.")
        if isinstance(node, exp.Table):
            tname = (node.name or "").lower()
            sname = (node.db or "").lower()
            if tname in BLOCKED_TABLES or tname.startswith("eval_") or sname.startswith("eval_"):
                raise ValueError(f"Access to table '{node.sql()}' is not permitted.")

    return cleaned.rstrip(";").strip()


def run_readonly_sql(
    query: str,
    *,
    max_rows: int = DEFAULT_MAX_ROWS,
    timeout_ms: int = DEFAULT_TIMEOUT_MS,
) -> dict[str, Any]:
    """Execute a validated single SELECT against appdb using the SELECT-only role."""
    try:
        safe_sql = validate_readonly_sql(query)
    except Exception as exc:
        return {"error": f"Rejected SQL query: {exc}"}

    row_limit = max(1, min(int(max_rows), DEFAULT_MAX_ROWS))
    timeout_val = max(500, min(int(timeout_ms), DEFAULT_TIMEOUT_MS))

    try:
        with psycopg.connect(get_appdb_ro_url(), connect_timeout=5) as conn:
            with conn.transaction():
                with conn.cursor() as cur:
                    cur.execute("SET TRANSACTION READ ONLY")
                    cur.execute(f"SET LOCAL statement_timeout = {timeout_val}")
                    cur.execute(safe_sql)
                    if cur.description is None:
                        return {"columns": [], "rows": [], "row_count": 0, "truncated": False}
                    columns = [desc.name for desc in cur.description]
                    fetched = cur.fetchmany(row_limit + 1)
                    truncated = len(fetched) > row_limit
                    rows = [
                        [_json_safe(v) for v in row]
                        for row in fetched[:row_limit]
                    ]
    except Exception as exc:
        return {"error": f"SQL execution failed: {exc}"}

    return {
        "query": safe_sql,
        "columns": columns,
        "rows": rows,
        "row_count": len(rows),
        "truncated": truncated,
    }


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
