from datetime import datetime

import pandas as pd
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import dag, task

COLS = ["order_id", "customer_id", "order_date", "status", "item_count", "total_amount"]
VALID_STATUSES = ("completed", "pending", "cancelled", "refunded")


@dag(schedule=None, start_date=datetime(2026, 1, 1), catchup=False)
def orders_pipeline():
    @task
    def load():
        df = pd.read_csv("/opt/airflow/data/orders.csv", dtype=str)
        missing = set(COLS) - set(df.columns)
        if missing:
            raise ValueError(f"Missing columns {missing}; found {list(df.columns)}")
        df = df[COLS].astype(object)
        rows = df.where(df.notna(), None).values.tolist()
        hook = PostgresHook("appdb")
        hook.run("drop table if exists raw_orders")
        hook.run(
            "create table raw_orders "
            "(order_id text, customer_id text, order_date text, status text, "
            "item_count text, total_amount text)"
        )
        hook.insert_rows("raw_orders", rows, target_fields=COLS)

    @task
    def clean():
        hook = PostgresHook("appdb")
        null_totals = hook.get_first(
            "select count(*) from raw_orders where total_amount is null"
        )[0]
        dupes = hook.get_first(
            "select count(*) - count(distinct order_id) from raw_orders"
        )[0]
        bad_statuses = hook.get_first(
            "select count(*) from raw_orders "
            f"where status is null or status not in {VALID_STATUSES}"
        )[0]
        if null_totals or dupes or bad_statuses:
            raise ValueError(
                f"Quality check failed: {null_totals} null totals, "
                f"{dupes} duplicate ids, {bad_statuses} invalid statuses"
            )
        hook.run("drop table if exists clean_orders")
        hook.run(
            "create table clean_orders as "
            "select order_id::int, customer_id, order_date::date, status, "
            "item_count::int, total_amount::numeric "
            "from raw_orders"
        )

    @task
    def summarise():
        hook = PostgresHook("appdb")
        hook.run("drop table if exists daily_order_summary")
        hook.run(
            "create table daily_order_summary as "
            "select order_date, status, count(*) as order_count, "
            "sum(item_count) as total_items, sum(total_amount) as total_amount "
            "from clean_orders group by order_date, status"
        )

    load() >> clean() >> summarise()


orders_pipeline()
