# Runbook: Upstream API and Rate Limits

## Symptoms
- Extract tasks fail with HTTP `429 Too Many Requests`, `502`/`503`/`504` gateway errors, or `401 Unauthorized` / expired token responses.
- Downstream row counts are lower than expected when pagination stops early.

## Investigation Steps
1. Check `get_logs` for HTTP status codes, `Retry-After` headers, and endpoint paths (never reveal raw tokens or secrets).
2. Call `get_run_history` to see whether failures cluster at peak schedule times or started after a credential rotation.
3. Confirm whether the connector honors cursor/page tokens until exhaustion before committing staging tables.

## Proposed Fix Options (Human Approval Required)
- Use exponential backoff honoring `Retry-After` on `429` and transient `5xx` responses; fail fast on permanent `4xx` errors.
- Rotate expired API keys/OAuth credentials via secret manager or environment variables.
- Stagger DAG schedules to avoid bursting shared upstream rate limits.
