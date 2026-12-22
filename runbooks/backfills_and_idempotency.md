# Runbook: Backfills and Idempotency

## Symptoms
- Re-running a historical date range overwrites newer data, double-counts aggregates, or fails unique constraints.
- Unexpected surge of queued runs immediately after unpausing a DAG with `catchup=True`.

## Investigation Steps
1. Call `get_run_history` to inspect logical dates, trigger types (`manual` vs `backfill` vs `scheduled`), and overlapping runs.
2. Check whether task SQL uses idempotent partition replacement (`DELETE WHERE date = ...` + `INSERT` or `MERGE`) versus blind `INSERT`.
3. Inspect row counts by date using `run_readonly_sql` to spot duplicated or missing partitions.

## Proposed Fix Options (Human Approval Required)
- Keep `catchup=False` unless automatic historical backfill is intentionally required.
- Replace blind appends with transactional delete-and-insert per partition date or `UPSERT` (`ON CONFLICT`).
- Run backfills sequentially (`max_active_runs=1`) when downstream tables share full-refresh staging tables.
