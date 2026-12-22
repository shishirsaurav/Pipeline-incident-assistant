# Runbook: Duplicates

## Symptoms
- Task `clean` raises `ValueError: Quality check failed: ... duplicate ids`.
- Counts show `count(*) - count(distinct <primary_key>) > 0` in a staging table.

## Investigation Steps
1. Call `get_logs` to record the exact count of duplicate primary keys and which table/pipeline failed.
2. Call `get_run_history` to check whether an upstream retry, double delivery, or replay occurred around the failing run.
3. Determine whether duplicates are:
   - **Exact row duplicates**: safe to investigate as double-delivered batches or repeated file appends.
   - **Conflicting duplicates**: the same primary key appears multiple times with different values (such as amounts, statuses, or attributes), which indicates a CDC/update replay or key collision.
4. Use `run_readonly_sql` if needed to compare against the last known good `clean_*` table row counts and primary key ranges.

## Proposed Fix Options (Human Approval Required)
- For exact duplicate replays, confirm the root cause with the producer and deduplicate on load (or request a clean snapshot) before rerunning.
- For conflicting duplicates, do **not** drop arbitrary rows automatically—confirm the business tie-breaker (for example latest `updated_at` timestamp or source correction) with the data owner first.
- Add idempotency checks or staging dedupe logic only after agreeing on uniqueness rules.
