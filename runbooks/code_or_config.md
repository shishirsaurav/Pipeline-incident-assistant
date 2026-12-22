# Runbook: Code or Config

## Symptoms
- `AirflowNotFoundException`: a referenced Airflow connection ID does not exist.
- `OperationalError`: database authentication failed (wrong password), host cannot be resolved, or connection refused.
- `UndefinedTable`, `UndefinedColumn`, or `SyntaxError`: typos in SQL statements inside DAG tasks.

## Investigation Steps
1. Call `get_logs` to capture the exact exception class, failing SQL statement or connection ID, and line number in the DAG.
2. Classify the failure:
   - **Airflow connection missing**: verify the exact `conn_id` requested against configured `AIRFLOW_CONN_*` env vars or Airflow Connections UI.
   - **Database auth/connectivity**: check credentials, hostname, port, and container health (never echo raw passwords).
   - **SQL/code bug**: inspect the failing query for syntax typos (for example misspelled keywords, wrong table names, or wrong column names).
3. Call `get_schema` on the target table (if applicable) to verify real column names in `appdb`.
4. Call `get_run_history` to see if the failure began immediately after a code or configuration change.

## Proposed Fix Options (Human Approval Required)
- Fix missing connection IDs or wrong credentials via environment variables / Airflow Connections (never commit secrets to Git).
- Fix SQL typos or bad table/column references in the DAG code, review the diff, and retrigger the run.
- Verify database service health and DNS resolution inside the Docker network before retrying.
