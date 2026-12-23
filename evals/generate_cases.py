"""Generate 30 labelled failure cases (20 dev, 10 held-out test) with authentic logs.

Executes failing pipeline logic against an isolated `eval_tmp` schema in appdb
(dropped immediately after each run) so every saved log contains real pandas /
PostgreSQL / Airflow exceptions without modifying `public.*` tables or clean CSVs.
"""

from __future__ import annotations

import csv
import io
import json
import os
import shutil
import traceback
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
from airflow.providers.postgres.hooks.postgres import PostgresHook

OUT_DIR = Path(os.environ.get("EVALS_OUT_DIR", "/tmp/evals_out"))
DATA_DIR = Path(os.environ.get("DATA_DIR", "/opt/airflow/data"))
FIXTURES_DIR = OUT_DIR / "fixtures"

SCHEMA_COLS = {
    "sales_pipeline": ["order_id", "order_date", "customer_id", "amount"],
    "customers_pipeline": ["customer_id", "name", "email", "region", "signup_date"],
    "orders_pipeline": [
        "order_id",
        "customer_id",
        "order_date",
        "status",
        "item_count",
        "total_amount",
    ],
}

DATA_FILES = {
    "sales_pipeline": "sales.csv",
    "customers_pipeline": "customers.csv",
    "orders_pipeline": "orders.csv",
}

VALID_STATUSES = ("completed", "pending", "cancelled", "refunded")


def read_clean_csv(dag_id: str) -> tuple[list[str], list[dict[str, str]]]:
    path = DATA_DIR / DATA_FILES[dag_id]
    with path.open(newline="") as f:
        reader = csv.DictReader(f)
        return list(reader.fieldnames or []), list(reader)


def write_csv(path: Path, fieldnames: list[str], rows: list[dict[str, str]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def format_log(dag_id: str, run_id: str, task_id: str, exc: BaseException, info_lines: list[str]) -> str:
    ts = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    lines = [
        f"[{ts}] INFO - Dependencies all met for dep_context=non-requeueable deps ti=<TaskInstance: {dag_id}.{task_id} {run_id}>",
        f"[{ts}] INFO - Starting attempt 1 of 1",
        f"[{ts}] INFO - Executing <Task(_PythonDecoratedOperator): {task_id}>",
    ]
    for msg in info_lines:
        lines.append(f"[{ts}] INFO - {msg}")
    tb = "".join(traceback.format_exception(type(exc), exc, exc.__traceback__))
    lines.append(f"[{ts}] ERROR - Task failed with exception")
    lines.append(tb.rstrip())
    lines.append(f"[{ts}] INFO - Marking task as FAILED. dag_id={dag_id}, task_id={task_id}, run_id={run_id}")
    return "\n".join(lines) + "\n"


def reset_eval_schema(hook: PostgresHook) -> None:
    hook.run("drop schema if exists eval_tmp cascade")
    hook.run("create schema eval_tmp")


def drop_eval_schema(hook: PostgresHook) -> None:
    hook.run("drop schema if exists eval_tmp cascade")


def run_load_and_clean(
    dag_id: str,
    csv_path: Path,
    *,
    conn_id: str = "appdb",
    clean_sql_override: str | None = None,
    summarise_sql_override: str | None = None,
    force_permission_error: bool = False,
) -> tuple[str, list[str], BaseException]:
    """Run load -> clean -> summarise inside eval_tmp until an exception occurs."""
    info: list[str] = []
    cols = SCHEMA_COLS[dag_id]
    current_task = "load"

    try:
        # ---- load ----
        info.append(f"Reading input file {csv_path}")
        if force_permission_error:
            raise PermissionError(13, "Permission denied", str(csv_path))
        df = pd.read_csv(csv_path, dtype=str)
        info.append(f"Loaded {len(df)} rows with columns {list(df.columns)}")
        missing = set(cols) - set(df.columns)
        if missing:
            raise ValueError(f"Missing columns {missing}; found {list(df.columns)}")
        df = df[cols].astype(object)
        rows = df.where(df.notna(), None).values.tolist()

        hook = PostgresHook(conn_id)
        if conn_id == "appdb":
            reset_eval_schema(hook)
        else:
            # Force connection lookup for non-existent / broken connections
            hook.get_conn()

        if dag_id == "sales_pipeline":
            raw_tbl = "eval_tmp.raw_sales"
            clean_tbl = "eval_tmp.clean_sales"
            hook.run(f"create table {raw_tbl} (order_id text, order_date text, customer_id text, amount text)")
            hook.insert_rows(raw_tbl, rows, target_fields=cols)
        elif dag_id == "customers_pipeline":
            raw_tbl = "eval_tmp.raw_customers"
            clean_tbl = "eval_tmp.clean_customers"
            hook.run(
                f"create table {raw_tbl} "
                "(customer_id text, name text, email text, region text, signup_date text)"
            )
            hook.insert_rows(raw_tbl, rows, target_fields=cols)
        else:
            raw_tbl = "eval_tmp.raw_orders"
            clean_tbl = "eval_tmp.clean_orders"
            hook.run(
                f"create table {raw_tbl} "
                "(order_id text, customer_id text, order_date text, status text, "
                "item_count text, total_amount text)"
            )
            hook.insert_rows(raw_tbl, rows, target_fields=cols)
        info.append(f"Inserted {len(rows)} rows into {raw_tbl}")

        # ---- clean ----
        current_task = "clean"
        info.append(f"Running quality checks and type casts on {raw_tbl}")
        if clean_sql_override:
            hook.run(clean_sql_override)
        elif dag_id == "sales_pipeline":
            nulls = hook.get_first(f"select count(*) from {raw_tbl} where amount is null")[0]
            dupes = hook.get_first(f"select count(*) - count(distinct order_id) from {raw_tbl}")[0]
            if nulls or dupes:
                raise ValueError(f"Quality check failed: {nulls} null amounts, {dupes} duplicate ids")
            hook.run(
                f"create table {clean_tbl} as "
                f"select order_id::int, order_date::date, customer_id, amount::numeric from {raw_tbl}"
            )
        elif dag_id == "customers_pipeline":
            null_emails = hook.get_first(f"select count(*) from {raw_tbl} where email is null")[0]
            null_regions = hook.get_first(f"select count(*) from {raw_tbl} where region is null")[0]
            dupes = hook.get_first(f"select count(*) - count(distinct customer_id) from {raw_tbl}")[0]
            if null_emails or null_regions or dupes:
                raise ValueError(
                    f"Quality check failed: {null_emails} null emails, "
                    f"{null_regions} null regions, {dupes} duplicate ids"
                )
            hook.run(
                f"create table {clean_tbl} as "
                f"select customer_id, name, lower(email) as email, region, signup_date::date as signup_date from {raw_tbl}"
            )
        else:
            null_totals = hook.get_first(f"select count(*) from {raw_tbl} where total_amount is null")[0]
            dupes = hook.get_first(f"select count(*) - count(distinct order_id) from {raw_tbl}")[0]
            bad_statuses = hook.get_first(
                f"select count(*) from {raw_tbl} where status is null or status not in {VALID_STATUSES}"
            )[0]
            if null_totals or dupes or bad_statuses:
                raise ValueError(
                    f"Quality check failed: {null_totals} null totals, "
                    f"{dupes} duplicate ids, {bad_statuses} invalid statuses"
                )
            hook.run(
                f"create table {clean_tbl} as "
                f"select order_id::int, customer_id, order_date::date, status, "
                f"item_count::int, total_amount::numeric from {raw_tbl}"
            )
        info.append(f"Created {clean_tbl}")

        # ---- summarise ----
        current_task = "summarise"
        info.append(f"Building summary table from {clean_tbl}")
        if summarise_sql_override:
            hook.run(summarise_sql_override)
        raise RuntimeError(f"Expected failure did not trigger for {dag_id}")
    except BaseException as exc:
        return current_task, info, exc
    finally:
        if conn_id == "appdb":
            try:
                drop_eval_schema(PostgresHook("appdb"))
            except Exception:
                pass


def build_cases() -> list[dict]:
    cases: list[dict] = []

    def rename_cols(dag_id: str, mapping: dict[str, str]) -> tuple[list[str], list[dict[str, str]]]:
        fields, rows = read_clean_csv(dag_id)
        new_fields = [mapping.get(c, c) for c in fields]
        new_rows = [{mapping.get(k, k): v for k, v in r.items()} for r in rows]
        return new_fields, new_rows

    def drop_col(dag_id: str, col: str) -> tuple[list[str], list[dict[str, str]]]:
        fields, rows = read_clean_csv(dag_id)
        new_fields = [c for c in fields if c != col]
        new_rows = [{k: v for k, v in r.items() if k != col} for r in rows]
        return new_fields, new_rows

    def mutate_rows(dag_id: str, fn) -> tuple[list[str], list[dict[str, str]]]:
        fields, rows = read_clean_csv(dag_id)
        rows = [dict(r) for r in rows]
        rows = fn(rows)
        return fields, rows

    def run_conn_uri_error(dag_id: str, uri: str, info_msg: str) -> tuple[str, list[str], BaseException]:
        import psycopg

        info = [info_msg]
        try:
            psycopg.connect(uri, connect_timeout=3)
            raise RuntimeError("Expected connection error did not trigger")
        except BaseException as exc:
            return "load", info, exc

    specs = [
        # ---------------- SCHEMA CHANGE (4 dev, 2 test) ----------------
        dict(
            case_id="sc_01", split="dev", dag_id="sales_pipeline", failure_type="schema_change",
            expected_root_cause="Column 'amount' was renamed to 'total_amount' in sales.csv.",
            expected_evidence_keywords=["amount", "total_amount", "Missing columns"],
            expected_runbook="schema_change.md",
            csv_builder=lambda: rename_cols("sales_pipeline", {"amount": "total_amount"}),
        ),
        dict(
            case_id="sc_02", split="dev", dag_id="customers_pipeline", failure_type="schema_change",
            expected_root_cause="Required column 'email' was dropped from customers.csv.",
            expected_evidence_keywords=["email", "Missing columns"],
            expected_runbook="schema_change.md",
            csv_builder=lambda: drop_col("customers_pipeline", "email"),
        ),
        dict(
            case_id="sc_03", split="dev", dag_id="orders_pipeline", failure_type="schema_change",
            expected_root_cause="Column 'item_count' was renamed to 'qty' in orders.csv.",
            expected_evidence_keywords=["item_count", "qty", "Missing columns"],
            expected_runbook="schema_change.md",
            csv_builder=lambda: rename_cols("orders_pipeline", {"item_count": "qty"}),
        ),
        dict(
            case_id="sc_04", split="dev", dag_id="sales_pipeline", failure_type="schema_change",
            expected_root_cause="Columns 'order_date' and 'customer_id' were renamed to 'txn_date' and 'cust_id' in sales.csv.",
            expected_evidence_keywords=["order_date", "customer_id", "txn_date", "cust_id"],
            expected_runbook="schema_change.md",
            csv_builder=lambda: rename_cols("sales_pipeline", {"order_date": "txn_date", "customer_id": "cust_id"}),
        ),
        dict(
            case_id="sc_05", split="test", dag_id="customers_pipeline", failure_type="schema_change",
            expected_root_cause="Column 'signup_date' was renamed to 'created_at' in customers.csv.",
            expected_evidence_keywords=["signup_date", "created_at", "Missing columns"],
            expected_runbook="schema_change.md",
            csv_builder=lambda: rename_cols("customers_pipeline", {"signup_date": "created_at"}),
        ),
        dict(
            case_id="sc_06", split="test", dag_id="orders_pipeline", failure_type="schema_change",
            expected_root_cause="Columns 'total_amount' and 'status' were renamed to 'order_total' and 'order_status' in orders.csv.",
            expected_evidence_keywords=["total_amount", "status", "order_total", "order_status"],
            expected_runbook="schema_change.md",
            csv_builder=lambda: rename_cols("orders_pipeline", {"total_amount": "order_total", "status": "order_status"}),
        ),
        # ---------------- DATA QUALITY (4 dev, 2 test) ----------------
        dict(
            case_id="dq_01", split="dev", dag_id="sales_pipeline", failure_type="data_quality",
            expected_root_cause="5 rows in sales.csv have null/empty values in 'amount'.",
            expected_evidence_keywords=["5", "null amounts", "amount"],
            expected_runbook="data_quality.md",
            csv_builder=lambda: mutate_rows(
                "sales_pipeline",
                lambda rs: [dict(r, amount="" if i in (2, 11, 27, 45, 88) else r["amount"]) for i, r in enumerate(rs)],
            ),
        ),
        dict(
            case_id="dq_02", split="dev", dag_id="sales_pipeline", failure_type="data_quality",
            expected_root_cause="Non-numeric currency/text values ('$4,744.54', 'TBD') in 'amount' failed numeric cast.",
            expected_evidence_keywords=["numeric", "$4,744.54"],
            expected_runbook="data_quality.md",
            csv_builder=lambda: mutate_rows(
                "sales_pipeline",
                lambda rs: [
                    dict(r, amount="$4,744.54" if i == 0 else ("TBD" if i == 19 else r["amount"]))
                    for i, r in enumerate(rs)
                ],
            ),
        ),
        dict(
            case_id="dq_03", split="dev", dag_id="customers_pipeline", failure_type="data_quality",
            expected_root_cause="3 null emails and 2 null regions in customers.csv failed the quality check.",
            expected_evidence_keywords=["3 null emails", "2 null regions"],
            expected_runbook="data_quality.md",
            csv_builder=lambda: mutate_rows(
                "customers_pipeline",
                lambda rs: [
                    dict(
                        r,
                        email="" if i in (1, 5, 14) else r["email"],
                        region="" if i in (3, 18) else r["region"],
                    )
                    for i, r in enumerate(rs)
                ],
            ),
        ),
        dict(
            case_id="dq_04", split="dev", dag_id="orders_pipeline", failure_type="data_quality",
            expected_root_cause="Invalid status values ('shipped', 'UNKNOWN') in orders.csv failed validation.",
            expected_evidence_keywords=["invalid statuses", "status"],
            expected_runbook="data_quality.md",
            csv_builder=lambda: mutate_rows(
                "orders_pipeline",
                lambda rs: [
                    dict(r, status="shipped" if i in (4, 17) else ("UNKNOWN" if i == 63 else r["status"]))
                    for i, r in enumerate(rs)
                ],
            ),
        ),
        dict(
            case_id="dq_05", split="test", dag_id="sales_pipeline", failure_type="data_quality",
            expected_root_cause="Malformed 'order_date' value ('not-a-date') in sales.csv failed date cast.",
            expected_evidence_keywords=["date", "not-a-date"],
            expected_runbook="data_quality.md",
            csv_builder=lambda: mutate_rows(
                "sales_pipeline",
                lambda rs: [dict(r, order_date="not-a-date" if i == 7 else r["order_date"]) for i, r in enumerate(rs)],
            ),
        ),
        dict(
            case_id="dq_06", split="test", dag_id="orders_pipeline", failure_type="data_quality",
            expected_root_cause="Non-integer values ('2.5', 'three') in 'item_count' failed integer cast.",
            expected_evidence_keywords=["integer", "2.5"],
            expected_runbook="data_quality.md",
            csv_builder=lambda: mutate_rows(
                "orders_pipeline",
                lambda rs: [
                    dict(r, item_count="2.5" if i == 3 else ("three" if i == 25 else r["item_count"]))
                    for i, r in enumerate(rs)
                ],
            ),
        ),
        # ---------------- DUPLICATES (4 dev, 2 test) ----------------
        dict(
            case_id="dup_01", split="dev", dag_id="sales_pipeline", failure_type="duplicates",
            expected_root_cause="3 exact duplicate rows appended to sales.csv caused duplicate order_id failure.",
            expected_evidence_keywords=["3 duplicate ids", "duplicate"],
            expected_runbook="duplicates.md",
            csv_builder=lambda: mutate_rows("sales_pipeline", lambda rs: rs + rs[:3]),
        ),
        dict(
            case_id="dup_02", split="dev", dag_id="sales_pipeline", failure_type="duplicates",
            expected_root_cause="Conflicting duplicate order_id (1005) with two different amounts in sales.csv.",
            expected_evidence_keywords=["1 duplicate ids", "duplicate"],
            expected_runbook="duplicates.md",
            csv_builder=lambda: mutate_rows("sales_pipeline", lambda rs: rs + [dict(rs[4], amount="9999.99")]),
        ),
        dict(
            case_id="dup_03", split="dev", dag_id="customers_pipeline", failure_type="duplicates",
            expected_root_cause="2 duplicate customer_id rows (replay with updated email/region) in customers.csv.",
            expected_evidence_keywords=["2 duplicate ids", "duplicate"],
            expected_runbook="duplicates.md",
            csv_builder=lambda: mutate_rows(
                "customers_pipeline",
                lambda rs: rs + [dict(rs[0], region="West"), dict(rs[9], email="updated@example.com")],
            ),
        ),
        dict(
            case_id="dup_04", split="dev", dag_id="orders_pipeline", failure_type="duplicates",
            expected_root_cause="4 duplicate order_id rows from double-delivered batch in orders.csv.",
            expected_evidence_keywords=["4 duplicate ids", "duplicate"],
            expected_runbook="duplicates.md",
            csv_builder=lambda: mutate_rows("orders_pipeline", lambda rs: rs + rs[10:14]),
        ),
        dict(
            case_id="dup_05", split="test", dag_id="customers_pipeline", failure_type="duplicates",
            expected_root_cause="Entire customers.csv file was duplicated (20 duplicate customer_id values).",
            expected_evidence_keywords=["20 duplicate ids", "duplicate"],
            expected_runbook="duplicates.md",
            csv_builder=lambda: mutate_rows("customers_pipeline", lambda rs: rs + rs),
        ),
        dict(
            case_id="dup_06", split="test", dag_id="orders_pipeline", failure_type="duplicates",
            expected_root_cause="Single order_id repeated 5 times with different statuses (4 duplicate ids) in orders.csv.",
            expected_evidence_keywords=["4 duplicate ids", "duplicate"],
            expected_runbook="duplicates.md",
            csv_builder=lambda: mutate_rows(
                "orders_pipeline",
                lambda rs: rs + [
                    dict(rs[0], status="pending"),
                    dict(rs[0], status="completed"),
                    dict(rs[0], status="cancelled"),
                    dict(rs[0], status="refunded"),
                ],
            ),
        ),
        # ---------------- MISSING INPUT (4 dev, 2 test) ----------------
        dict(
            case_id="mi_01", split="dev", dag_id="sales_pipeline", failure_type="missing_input",
            expected_root_cause="Input file /opt/airflow/data/sales.csv is missing (FileNotFoundError).",
            expected_evidence_keywords=["FileNotFoundError", "No such file"],
            expected_runbook="missing_input.md",
            missing_file=True,
        ),
        dict(
            case_id="mi_02", split="dev", dag_id="customers_pipeline", failure_type="missing_input",
            expected_root_cause="Input file /opt/airflow/data/customers.csv is missing (FileNotFoundError).",
            expected_evidence_keywords=["FileNotFoundError", "No such file"],
            expected_runbook="missing_input.md",
            missing_file=True,
        ),
        dict(
            case_id="mi_03", split="dev", dag_id="orders_pipeline", failure_type="missing_input",
            expected_root_cause="Input file orders.csv is empty (0 bytes, EmptyDataError).",
            expected_evidence_keywords=["EmptyDataError", "No columns to parse"],
            expected_runbook="missing_input.md",
            empty_file=True,
        ),
        dict(
            case_id="mi_04", split="dev", dag_id="sales_pipeline", failure_type="missing_input",
            expected_root_cause="Airflow worker lacks read permission on sales.csv (PermissionError).",
            expected_evidence_keywords=["PermissionError", "Permission denied"],
            expected_runbook="missing_input.md",
            force_permission_error=True,
        ),
        dict(
            case_id="mi_05", split="test", dag_id="orders_pipeline", failure_type="missing_input",
            expected_root_cause="Input file /opt/airflow/data/orders.csv is missing (FileNotFoundError).",
            expected_evidence_keywords=["FileNotFoundError", "No such file"],
            expected_runbook="missing_input.md",
            missing_file=True,
        ),
        dict(
            case_id="mi_06", split="test", dag_id="customers_pipeline", failure_type="missing_input",
            expected_root_cause="Input file customers.csv is empty (0 bytes, EmptyDataError).",
            expected_evidence_keywords=["EmptyDataError", "No columns to parse"],
            expected_runbook="missing_input.md",
            empty_file=True,
        ),
        # ---------------- CODE OR CONFIG (4 dev, 2 test) ----------------
        dict(
            case_id="cc_01", split="dev", dag_id="sales_pipeline", failure_type="code_or_config",
            expected_root_cause="Airflow connection 'appdb_prod' is missing / not defined (AirflowNotFoundException).",
            expected_evidence_keywords=["appdb_prod", "AirflowNotFoundException"],
            expected_runbook="code_or_config.md",
            conn_id="appdb_prod",
        ),
        dict(
            case_id="cc_02", split="dev", dag_id="customers_pipeline", failure_type="code_or_config",
            expected_root_cause="Database authentication failed for appdb (wrong password configured).",
            expected_evidence_keywords=["password authentication failed", "OperationalError"],
            expected_runbook="code_or_config.md",
            custom_uri="postgresql://app:wrong_password@appdb:5432/sales",
            custom_info="Connecting to Postgres connection 'appdb' (postgresql://app:***@appdb:5432/sales)",
        ),
        dict(
            case_id="cc_03", split="dev", dag_id="orders_pipeline", failure_type="code_or_config",
            expected_root_cause="SQL syntax error ('form' typo instead of 'from') in summarise task query.",
            expected_evidence_keywords=["syntax error", "form"],
            expected_runbook="code_or_config.md",
            summarise_sql_override=(
                "create table eval_tmp.daily_order_summary as "
                "select order_date, status, sum(total_amount) as total_amount "
                "form eval_tmp.clean_orders group by order_date, status"
            ),
        ),
        dict(
            case_id="cc_04", split="dev", dag_id="sales_pipeline", failure_type="code_or_config",
            expected_root_cause="Typo in table name 'raw_sale' instead of 'raw_sales' in clean task query.",
            expected_evidence_keywords=["raw_sale", "does not exist"],
            expected_runbook="code_or_config.md",
            clean_sql_override=(
                "create table eval_tmp.clean_sales as "
                "select order_id::int, order_date::date, customer_id, amount::numeric from eval_tmp.raw_sale"
            ),
        ),
        dict(
            case_id="cc_05", split="test", dag_id="orders_pipeline", failure_type="code_or_config",
            expected_root_cause="Database host 'appdb-wrong' cannot be resolved / reached in appdb connection config.",
            expected_evidence_keywords=["appdb-wrong", "OperationalError"],
            expected_runbook="code_or_config.md",
            custom_uri="postgresql://app:app@appdb-wrong:5432/sales",
            custom_info="Connecting to Postgres connection 'appdb' (postgresql://app:***@appdb-wrong:5432/sales)",
        ),
        dict(
            case_id="cc_06", split="test", dag_id="customers_pipeline", failure_type="code_or_config",
            expected_root_cause="Column typo 'regions' instead of 'region' in customers_pipeline summarise query.",
            expected_evidence_keywords=["regions", "does not exist"],
            expected_runbook="code_or_config.md",
            summarise_sql_override=(
                "create table eval_tmp.customers_by_region as "
                "select regions, count(*) as customer_count from eval_tmp.clean_customers group by regions"
            ),
        ),
    ]

    for spec in specs:
        cid = spec["case_id"]
        split = spec["split"]
        dag_id = spec["dag_id"]
        run_id = f"eval__{cid}"
        case_dir = FIXTURES_DIR / split / cid
        case_dir.mkdir(parents=True, exist_ok=True)
        filename = DATA_FILES[dag_id]
        fixture_csv = case_dir / filename
        rel_data_file: str | None = f"evals/fixtures/{split}/{cid}/{filename}"

        if spec.get("missing_file"):
            csv_path = case_dir / filename  # intentionally not created
            rel_data_file = None
        elif spec.get("empty_file"):
            fixture_csv.write_text("")
            csv_path = fixture_csv
        elif "csv_builder" in spec:
            fields, rows = spec["csv_builder"]()
            write_csv(fixture_csv, fields, rows)
            csv_path = fixture_csv
        else:
            # code_or_config cases use clean CSV snapshot
            shutil.copy2(DATA_DIR / filename, fixture_csv)
            csv_path = fixture_csv

        if "custom_uri" in spec:
            failed_task, info_lines, exc = run_conn_uri_error(dag_id, spec["custom_uri"], spec["custom_info"])
        else:
            failed_task, info_lines, exc = run_load_and_clean(
                dag_id,
                csv_path,
                conn_id=spec.get("conn_id", "appdb"),
                clean_sql_override=spec.get("clean_sql_override"),
                summarise_sql_override=spec.get("summarise_sql_override"),
                force_permission_error=spec.get("force_permission_error", False),
            )

        log_text = format_log(dag_id, run_id, failed_task, exc, info_lines)
        (case_dir / "task.log").write_text(log_text)

        cases.append(
            {
                "case_id": cid,
                "split": spec["split"],
                "dag_id": dag_id,
                "run_id": run_id,
                "failed_task": failed_task,
                "failure_type": spec["failure_type"],
                "expected_root_cause": spec["expected_root_cause"],
                "expected_evidence_keywords": spec["expected_evidence_keywords"],
                "expected_runbook": spec["expected_runbook"],
                "expected_schema_source": filename,
                "data_file": rel_data_file,
                "log_file": f"evals/fixtures/{split}/{cid}/task.log",
                "exception_type": type(exc).__name__,
            }
        )

    return cases


def main() -> None:
    if OUT_DIR.exists():
        shutil.rmtree(OUT_DIR)
    FIXTURES_DIR.mkdir(parents=True, exist_ok=True)

    cases = build_cases()
    dev = [c for c in cases if c["split"] == "dev"]
    test = [c for c in cases if c["split"] == "test"]

    with (OUT_DIR / "cases.jsonl").open("w") as f:
        for c in dev:
            f.write(json.dumps(c) + "\n")

    with (OUT_DIR / "test_cases.jsonl").open("w") as f:
        for c in test:
            f.write(json.dumps(c) + "\n")

    print(f"Generated {len(dev)} dev cases and {len(test)} test cases in {OUT_DIR}")


if __name__ == "__main__":
    main()
