# Copilot Instructions for `airflow_ssh_simulation`

## Big picture (what this repo is)
- This repo is an Apache Airflow simulation workspace for remote infrastructure automation via SSH, mainly around MinIO and NFS deployment/error scenarios.
- Core execution lives in `dags/` as `SSHOperator`/`PythonOperator` DAGs; each DAG models a reproducible operational flow (deploy, validate, cleanup, or fail intentionally).
- A separate parsing layer (`parser.py`, `rag_formatter.py`, `models.py`) converts Airflow run logs into structured failure/success summaries and RAG-ready chunks.

## Critical workflow commands (local dev)
- Use the project venv and AIRFLOW_HOME from repo root:
  - `cd ~/Desktop/airflow_ssh_simulation`
  - `source venv/bin/activate`
  - `export AIRFLOW_HOME="$(pwd)"`
- Start services in background:
  - `airflow webserver --port 8080 -D`
  - `airflow scheduler -D`
- Runtime artifacts are local to this workspace (`airflow.db`, `logs/`, `airflow-*.pid`, `airflow-*.err`, `airflow-*.log`).

## Airflow connection and SSH conventions
- `ssh_conn_id` values in DAGs are connection IDs (e.g., `worker1`, `worker2`), not literal hosts.
- If network endpoints change, update Airflow Connection host settings for `worker1`/`worker2`; do not replace `ssh_conn_id` with IP strings in DAGs.
- For dynamic host assignment, follow `dags/NFS.py` pattern: subclass `SSHOperator` with templated `ssh_conn_id` and pass XCom-selected connection IDs.

## DAG authoring patterns in this repo
- Keep tasks idempotent for reruns: most shell steps start with cleanup (`docker rm -f ... || true`, volume cleanup, mkdir with `-p`).
- Use explicit, sequential step names and linear dependencies for infra bring-up.
- Error simulation DAGs should mirror their “happy path” DAG and inject exactly one failure at a controlled task.
  - Example: `dags/minio_worker1_error_simulation_suite.py` uses `build_error_injected_dag(...)` + `ERROR_SCENARIOS` list.
- Prefer `cmd_timeout` where remote startup can hang (`deploy_server`, `wait_for_server_boot`, client mount tasks).

## Log parsing and RAG data flow
- `models.py` defines canonical payload contracts: `TaskRecord`, `FailedTaskRecord`, `ParsedDagRun`, and structured event logging helpers.
- `parser.py` expects Airflow log layout under `logs/` and detects status from structured JSON events plus fallback line heuristics.
- `rag_formatter.py` transforms parser output into retrieval chunks with metadata (`dag_id`, `run_id`, `task_id`, `step_number`, `is_failed`).
- JSON artifacts in repo root (`*_parsed_output.json`, `*_rag_chunks.json`, `all_parsed_and_chunks.json`) are generated outputs/examples; keep schemas stable when modifying parser code.

## Important examples to follow
- Dynamic role assignment over two workers: `dags/NFS.py`, `dags/nfs_dynamic_roles_deployment_error_injected.py`.
- Multi-step MinIO full setup: `dags/minio_worker1_full_configuration.py`.
- Scenario matrix via DAG factory: `dags/minio_worker1_error_simulation_suite.py`.
- Local validation orchestration with `TaskGroup` + failure aggregation: `dags/os_validation_local_dag.py`.

## Scope guardrails for agents
- Make narrow, scenario-specific DAG edits; avoid refactoring multiple DAG families unless required.
- Preserve existing task IDs and DAG IDs unless explicitly asked (log parsing and historic runs depend on them).
- Do not introduce new framework/tooling layers; this project is plain Airflow DAG Python + lightweight parsing utilities.