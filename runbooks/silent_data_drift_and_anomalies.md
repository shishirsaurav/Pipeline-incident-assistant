# Runbook: Silent Data Drift and Anomalies

## Symptoms
- DAG run reports `success`, yet downstream dashboards show zero rows, sudden volume drops, or skewed totals.
- Freshness SLA alerts fire even though no Python or SQL exception was raised.

## Investigation Steps
1. Run `run_readonly_sql` to compare today's row counts, min/max dates, null rates, and aggregate totals against prior days in `clean_*` and summary tables.
2. Call `get_run_history` to check whether execution duration suddenly dropped (hinting at an empty or truncated input file).
3. Inspect upstream delivery timestamps and header-only CSV exports (0 data rows pass column checks silently if no row-count assertion exists).

## Proposed Fix Options (Human Approval Required)
- Add explicit minimum row-count, freshness, and anomaly threshold checks (for example fail if daily rows drop >50% vs trailing 7-day average).
- Quarantine suspect loads before swapping production summary tables.
- Confirm with the upstream owner whether a holiday/outage legitimately reduced volume before backfilling.
