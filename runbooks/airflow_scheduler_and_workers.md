# Runbook: Airflow Scheduler and Workers

## Symptoms
- Task stays stuck in `queued` or `running` before failing with `AirflowTaskTimeout` or SIGKILL (`exit code -9`).
- Logs mention `heartbeat lost`, `zombie task detected`, or Celery worker restart.

## Investigation Steps
1. Call `get_logs` to look for OOM signals (`Killed`, return code `-9`), timeouts, or worker disconnects.
2. Call `get_run_history` to check whether multiple DAGs stalled at the same time (cluster-wide worker exhaustion vs single task bug).
3. Inspect container memory limits, Celery concurrency, and scheduler/dag-processor heartbeats via Airflow health endpoint (`/api/v2/monitor/health`).

## Proposed Fix Options (Human Approval Required)
- For OOM kills, switch large pandas loads to chunked reads or SQL COPY, or raise worker memory limits.
- For stuck zombie tasks, clear the task instance after confirming the worker container is healthy.
- Set explicit `execution_timeout` and retry policies on long-running operators.
