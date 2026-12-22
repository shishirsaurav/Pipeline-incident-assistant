# Runbook: Data Quality

## Symptoms
- Task `clean` raises `ValueError: Quality check failed: ... null ...` or reports invalid categorical/status values.
- Postgres raises `InvalidTextRepresentation` or `DataException` while casting raw text columns to `numeric`, `int`, or `date`.

## Investigation Steps
1. Read the full exception in `get_logs` to determine whether a Python quality check failed or a PostgreSQL type cast failed.
2. Identify the offending column and example bad value from the error message (for example currency symbols, commas, unexpected text placeholders, malformed date strings, or unknown status labels).
3. Use `run_readonly_sql` on the relevant `raw_*` or `clean_*` table (if loaded) to check distributions, null counts, or malformed patterns when inspecting the last good state.
4. Call `get_run_history` to check whether this is a one-off bad extract or a recurring upstream quality regression.

## Proposed Fix Options (Human Approval Required)
- Request a corrected extract from the upstream source or quarantine the bad rows for review before reloading.
- For known formatting issues (such as currency symbols or whitespace), propose explicit sanitization in the `clean` task only after confirming with stakeholders.
- For new valid enum values, update the allowed-values check in the DAG and document the contract update.
