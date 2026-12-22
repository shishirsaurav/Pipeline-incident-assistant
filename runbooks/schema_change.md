# Runbook: Schema Change

## Symptoms
- Task `load` fails with `ValueError: Missing columns {...}; found [...]`.
- Downstream SQL tasks fail because an expected column is absent from the staging table.
- Comparing current headers against `schema_snapshots` shows one or more `missing_columns` and often matching `added_columns`.

## Investigation Steps
1. Call `get_logs` to inspect the exact `Missing columns` and `found` column lists reported by pandas.
2. Call `get_schema` for the relevant CSV source (for example `sales.csv`, `customers.csv`, or `orders.csv`) to compare current headers with the last good snapshot.
3. Call `get_run_history` to confirm whether previous runs succeeded and pinpoint when the schema drift started.
4. Distinguish between:
   - **Renamed column**: a column is missing while a semantically similar new column was added.
   - **Dropped column**: a required column disappeared with no replacement column.
   - **Extra/reordered columns**: normally safe unless a required column is missing or misnamed.

## Proposed Fix Options (Human Approval Required)
- If the upstream rename or drop was unintentional, revert the producer change and re-deliver the file, then rerun the failed DAG run.
- If the schema change is intentional, update the DAG's expected column list, staging DDL, downstream transforms, and capture a new `schema_snapshots` baseline after verifying the run succeeds.
- Avoid silently filling missing critical fields with defaults without confirming with the data owner.
