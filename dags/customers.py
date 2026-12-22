from datetime import datetime

import pandas as pd
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import dag, task

COLS = ["customer_id", "name", "email", "region", "signup_date"]


@dag(schedule=None, start_date=datetime(2026, 1, 1), catchup=False)
def customers_pipeline():
    @task
    def load():
        df = pd.read_csv("/opt/airflow/data/customers.csv", dtype=str)
        missing = set(COLS) - set(df.columns)
        if missing:
            raise ValueError(f"Missing columns {missing}; found {list(df.columns)}")
        df = df[COLS].astype(object)
        rows = df.where(df.notna(), None).values.tolist()
        hook = PostgresHook("appdb")
        hook.run("drop table if exists raw_customers")
        hook.run(
            "create table raw_customers "
            "(customer_id text, name text, email text, region text, signup_date text)"
        )
        hook.insert_rows("raw_customers", rows, target_fields=COLS)

    @task
    def clean():
        hook = PostgresHook("appdb")
        null_emails = hook.get_first(
            "select count(*) from raw_customers where email is null"
        )[0]
        null_regions = hook.get_first(
            "select count(*) from raw_customers where region is null"
        )[0]
        dupes = hook.get_first(
            "select count(*) - count(distinct customer_id) from raw_customers"
        )[0]
        if null_emails or null_regions or dupes:
            raise ValueError(
                f"Quality check failed: {null_emails} null emails, "
                f"{null_regions} null regions, {dupes} duplicate ids"
            )
        hook.run("drop table if exists clean_customers")
        hook.run(
            "create table clean_customers as "
            "select customer_id, name, lower(email) as email, region, "
            "signup_date::date as signup_date "
            "from raw_customers"
        )

    @task
    def summarise():
        hook = PostgresHook("appdb")
        hook.run("drop table if exists customers_by_region")
        hook.run(
            "create table customers_by_region as "
            "select region, count(*) as customer_count "
            "from clean_customers group by region"
        )

    load() >> clean() >> summarise()


customers_pipeline()
