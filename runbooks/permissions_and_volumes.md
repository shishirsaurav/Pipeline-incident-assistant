# Runbook: Permissions and Volumes

## Symptoms
- `PermissionError: [Errno 13] Permission denied` when reading input files or writing Airflow task logs.
- Files visible on the host are missing inside the container (`FileNotFoundError`) due to bind-mount mismatches.

## Investigation Steps
1. Verify the container path logged in `get_logs` (for example `/opt/airflow/data/...`).
2. Compare `AIRFLOW_UID` in `.env` with the host owner and mode of mounted directories (`data/`, `dags/`, `logs/`).
3. Confirm `docker-compose.yaml` mounts the same host directory into every service that reads it (scheduler, worker, dag-processor, and API).

## Proposed Fix Options (Human Approval Required)
- Align `AIRFLOW_UID` with the host file owner or grant group read permission to the Airflow container UID.
- Add missing volume mounts in `docker-compose.yaml` and recreate affected containers (avoid baking mutable data files into images).
