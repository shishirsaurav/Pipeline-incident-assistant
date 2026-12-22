# Runbook: Database Locks and Performance

## Symptoms
- Postgres raises `QueryCanceled: canceling statement due to statement timeout` or `DeadlockDetected`.
- Connections fail with `OperationalError: sorry, too many clients already`.

## Investigation Steps
1. Capture the exact SQL error code and failing statement from `get_logs`.
2. Check whether concurrent DAG runs are writing or dropping the same staging table simultaneously (`get_run_history`).
3. Verify Postgres connection pool saturation and long-running blocking queries using `pg_stat_activity` (as an operator with admin privileges).

## Proposed Fix Options (Human Approval Required)
- Serialize overlapping runs writing the same table or isolate staging tables per `run_id`.
- Add indexes on join/filter keys or convert row-by-row `insert_rows` loops into bulk `COPY` loads.
- Close idle connections cleanly and size `max_connections` / pooling (PgBouncer) appropriately.
