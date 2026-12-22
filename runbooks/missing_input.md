# Runbook: Missing Input

## Symptoms
- Task `load` fails immediately with `FileNotFoundError: [Errno 2] No such file or directory`.
- Pandas fails with `EmptyDataError: No columns to parse from file` because the input CSV is zero bytes.
- Task fails with `PermissionError: [Errno 13] Permission denied` when opening the input file.

## Investigation Steps
1. Call `get_logs` to capture the exact exception type (`FileNotFoundError`, `EmptyDataError`, or `PermissionError`) and the exact path attempted.
2. Call `get_run_history` to check whether prior runs succeeded and whether this coincides with a missed schedule or upstream delay.
3. Verify the failure subtype:
   - **Missing file**: upstream job failed to drop the CSV, filename/date changed, or the Docker volume mount is misconfigured.
   - **Empty file (0 bytes)**: upstream export wrote an empty file or crashed before flushing data.
   - **Permission denied**: file ownership or POSIX mode prevents the Airflow worker UID from reading the file.

## Proposed Fix Options (Human Approval Required)
- Confirm the upstream producer delivered the expected file to `/opt/airflow/data/` (or host `./data/`).
- If the file is 0 bytes, re-run the upstream export and verify non-empty size and valid header before retriggering the DAG.
- If permission is denied, adjust file ownership/permissions so the Airflow UID can read it, then rerun the failed task.
