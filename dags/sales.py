from datetime import datetime

import pandas as pd
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import dag, task

COLS = ["order_id", "order_date", "customer_id", "amount"]


@dag(schedule=None, start_date=datetime(2026, 1, 1), catchup=False)
def sales_pipeline():
    @task
    def load():
        df = pd.read_csv("/opt/airflow/data/sales.csv", dtype=str)
        missing = set(COLS) - set(df.columns)
        if missing:
            raise ValueError(f"Missing columns {missing}; found {list(df.columns)}")
        df = df[COLS].astype(object)
        rows = df.where(df.notna(), None).values.tolist()
        hook = PostgresHook("appdb")
        hook.run("drop table if exists raw_sales")
        hook.run(
            "create table raw_sales "
            "(order_id text, order_date text, customer_id text, amount text)"
        )
        hook.insert_rows("raw_sales", rows, target_fields=COLS)

    @task
    def clean():
        hook = PostgresHook("appdb")
        nulls = hook.get_first("select count(*) from raw_sales where amount is null")[0]
        dupes = hook.get_first(
            "select count(*) - count(distinct order_id) from raw_sales"
        )[0]
        if nulls or dupes:
            raise ValueError(
                f"Quality check failed: {nulls} null amounts, {dupes} duplicate ids"
            )
        hook.run("drop table if exists clean_sales")
        hook.run(
            "create table clean_sales as "
            "select order_id::int, order_date::date, customer_id, amount::numeric "
            "from raw_sales"
        )

    @task
    def summarise():
        hook = PostgresHook("appdb")
        hook.run("drop table if exists daily_sales")
        hook.run(
            "create table daily_sales as "
            "select order_date, sum(amount) as total "
            "from clean_sales group by order_date"
        )

    load() >> clean() >> summarise()


sales_pipeline()
