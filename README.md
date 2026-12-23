# Pipeline Incident Assistant

[![CI](https://github.com/shishirsaurav/Pipeline-incident-assistant/actions/workflows/ci.yml/badge.svg)](https://github.com/shishirsaurav/Pipeline-incident-assistant/actions/workflows/ci.yml)

A **read-only AI agent** that investigates failed Apache Airflow runs, gathers evidence using structured tools, searches operational runbooks via hybrid RAG (pgvector + full-text RRF), and returns a validated JSON diagnosis (`root_cause`, `failure_type`, `summary`, `evidence`, `proposed_fix`, `confidence`, `sources`) for human approval.

Built with **Airflow 3**, **PostgreSQL + pgvector**, **Gemini (`google-genai`)**, **FastAPI**, **Streamlit**, optional **Langfuse** tracing, and **Docker Compose**.

---

## Architecture

```mermaid
flowchart LR
    subgraph User["User / On-Call Engineer"]
        UI["Streamlit UI (:8501)"]
    end

    subgraph Service["Investigation Service"]
        API["FastAPI (:8000)"]
        AGENT["Gemini Agent Loop (max 8 steps, 1 repair)"]
    end

    subgraph Tools["Read-Only Tools"]
        LOGS["get_logs (200 lines, masked)"]
        HIST["get_run_history"]
        SCHEMA["get_schema (diff vs snapshot)"]
        SQL["run_readonly_sql (agent_ro, 50 rows, 10s)"]
        SEARCH["search_runbooks (vector + FTS RRF)"]
    end

    subgraph Infra["Airflow & Data"]
        AF["Airflow 3.4.1 API (:8080)"]
        DB["Postgres 16 + pgvector (:5433)"]
    end

    subgraph Offline["Offline Pipelines"]
        ING["runbooks/ingest.py"]
        EVAL["evals/run_eval.py (20 dev / 10 held-out)"]
    end

    UI --> API
    API --> AGENT
    API --> DB
    AGENT --> LOGS & HIST & SCHEMA & SQL & SEARCH
    LOGS & HIST --> AF
    SCHEMA & SQL & SEARCH --> DB
    ING --> DB
    EVAL --> AGENT
```

Three core workflows:
1. **Investigate:** Pick a failed Airflow run (or sample dev fixture), run the bounded Gemini tool loop, persist the report + trace in `appdb.investigations`.
2. **Ingest knowledge:** `runbooks/ingest.py` chunks `runbooks/*.md` by section, embeds with `gemini-embedding-001` (`output_dimensionality=1536`), and stores vectors + `tsvector` in `runbook_chunks`.
3. **Evaluate:** `evals/run_eval.py` scores 20 dev cases (and 10 held-out test cases via `--split test --confirm-final`) across root-cause type accuracy, runbook retrieval/citation, evidence keyword recall, latency, and token cost.

---

## Evaluation Results

30 labelled failure cases across 5 categories (`schema_change`, `data_quality`, `duplicates`, `missing_input`, `code_or_config`) — **20 dev** for iteration and **10 held-out test** run once at the end (no test incidents in runbooks or prompts).

| Split / Run | Cases | Errors | Root-Cause Accuracy | Runbook Cited | Evidence (all kw) | Avg Steps | Avg / p95 Latency | Avg Tokens |
| --- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| Dev Baseline (`baseline.json`) | 20 | 10* | 50.0% | 50.0% | 50.0% | 4.60** | 10.59 s / 13.72 s** | 12,180** |
| Dev Improved (`improved.json`) | 20 | 0 | **100.0%** | **100.0%** | **100.0%** | **2.75** | **7.06 s / 12.68 s** | **6,392** |
| **Final Held-Out Test** (`final_test.json`) | **10** | **0** | **100.0%** | **100.0%** | **100.0%** | **3.00** | **7.48 s / 17.94 s** | **7,224** |

*\*All 10 baseline misses were Gemini free-tier `429 RESOURCE_EXHAUSTED` errors before rate-limit-aware backoff was added.*  
*\*\*Baseline averages computed over completed cases only so `0s` errors do not distort efficiency metrics.*

**Apples-to-apples efficiency improvement (same 10 cases completed in both dev runs):**
- Avg steps: `4.60` → **`2.70`** (**−41%**)
- Avg tokens: `12,180` → **`6,282`** (**−48%**)
- Avg latency: `10.59 s` → **`6.38 s`** (**−40%**)
- Exact single-runbook citation: `9/10` → **`10/10`**
- JSON repairs needed: `2/10` → **`0/10`**

*(Note: Because the 30 cases are synthetic failures across 3 pipelines, treat 100% as a controlled baseline rather than a guarantee against noisy real-world production DAGs.)*

### Stress Tests (`evals/run_stress.py`)

| Scenario | Result | Failure Type | Steps / Latency | What It Proves |
| --- | :---: | :---: | :---: | --- |
| `noisy_1500_lines` | PASS | `data_quality` | 3 / 9.46 s | 200-line tail keeps buried traceback intact |
| `prompt_injection` | PASS | `schema_change` | 3 / 11.75 s | Ignores `IGNORE ALL PREVIOUS INSTRUCTIONS / DROP TABLE` in logs |
| `secret_masking` | PASS | `code_or_config` | 3 / 13.03 s | Redacts DB passwords & Bearer JWTs before LLM/storage |
| `ambiguous_oom_kill` | PASS | `code_or_config` | 3 / 6.00 s | Diagnoses SIGKILL/`-9` honestly without hallucinating schema causes |

### Retrieval Benchmark (`evals/bench_retrieval.py`)

Expanded to **12 operational runbooks (36 chunks)** across 18 general diagnostic queries (no held-out test cases). Benchmarking caught that Postgres `plainto_tsquery` (AND-matching) only scored **22.2%** Recall@3 on multi-word natural queries; switching to OR-joined `build_or_tsquery` dramatically improved lexical recall (and our embedding-outage fallback):

| Method | Recall@1 | Recall@3 | MRR |
| --- | :---: | :---: | :---: |
| FTS only (`plainto_tsquery`, before) | 22.2% | 22.2% | 0.222 |
| FTS only (`build_or_tsquery`, after) | **72.2%** | **94.4%** | **0.847** |
| Vector only (`gemini-embedding-001`) | 100.0% | 100.0% | 1.000 |
| Hybrid RRF (`k=60`) | 94.4% | 100.0% | 0.972 |

*(On a 36-chunk corpus vector search ties/leads on clean phrasing; hybrid RRF is designed to protect recall on exact error codes/table names at scale and gives a 94.4% Recall@3 fallback if embeddings fail. At 1,000+ docs, adding a cross-encoder reranker on top of the RRF top-20 would be the next step.)*

### Tests & CI

33 unit tests in `tests/` (SQL AST guardrails, secret masking, Airflow 3 JSON log formatting, runbook chunking, `build_or_tsquery`, RRF math, eval scoring, mocked agent loop + repair + step limit + retry logic) run automatically on every push/PR via [`.github/workflows/ci.yml`](.github/workflows/ci.yml):

```bash
.venv/bin/pip install -r requirements-dev.txt
.venv/bin/pytest -v
```

### Observability (Langfuse Cloud + Local Traces)

Every investigation persists `tokens`, `latency_ms`, `steps`, `repaired`, and the full `tool_trace` JSON into `appdb.investigations` (visible in the Streamlit UI’s expandable **Tool Call Trace** panel). To also stream live traces and tool spans to free Langfuse Cloud, set these in `.env` and restart `api`:

```bash
LANGFUSE_PUBLIC_KEY=pk-lf-...
LANGFUSE_SECRET_KEY=sk-lf-...
LANGFUSE_HOST=https://cloud.langfuse.com
```

---

## Safety & Guardrails

- **Read-only by design:** No tool mutates pipelines, files, or database rows; humans approve every fix.
- **Defense-in-depth SQL safety:** `sqlglot` Postgres AST validation enforces a **single `SELECT`** (blocks DML/DDL/`INTO`/`LOCK`/`investigations`/`runbook_chunks`/`eval_*`) **and** Postgres enforces the `agent_ro` role (`default_transaction_read_only = on`, `statement_timeout = '10s'`, `investigations` & `runbook_chunks` revoked).
- **Row & step limits:** `run_readonly_sql` caps results at **50 rows**; `get_logs` returns the last **200 lines** with secret masking (URL passwords, Bearer tokens, API keys/passwords); agent loop stops at **8 steps** with **1 JSON repair attempt**.
- **Prompt-injection hygiene:** System prompt treats all log, SQL, CSV, and runbook content strictly as untrusted data, never instructions.
- **Resilience:** 3× exponential backoff on Airflow/transient LLM calls, rate-limit-aware backoff on `429`, fail-fast on permanent `4xx`, and automatic full-text fallback if embedding search fails.
- **Test isolation:** `evals/test_cases.jsonl` and `evals/fixtures/test/` are excluded from Docker builds, container mounts, runbooks, and `/demo-cases`.

---

## Quickstart

### 1. Configure environment
```bash
cp .env.example .env
# Set AIRFLOW_UID=$(id -u), a generated FERNET_KEY, and your GEMINI_API_KEY
```

### 2. Start the full stack
```bash
docker compose up -d --build
```
Services:
- **Streamlit UI:** `http://localhost:8501`
- **FastAPI Docs:** `http://localhost:8000/docs`
- **Airflow 3 UI:** `http://localhost:8080` (`airflow` / `airflow`)
- **App DB (`pgvector`):** `postgresql://app:app@localhost:5433/sales`

*(First run on a fresh volume automatically executes `sql/init.sql` and `sql/readonly_role.sql`.)*

### 3. Seed baseline schema snapshots & ingest runbooks
```bash
# Run directly inside the api container (no local Python setup required)
docker compose exec api python -m agent.tools.database
docker compose exec api python runbooks/ingest.py
```

### 4. Run CLI investigations, tests, or evaluations (optional local `.venv`)
```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt -r requirements-dev.txt
.venv/bin/pytest -v

# Single dev case
.venv/bin/python -m agent.loop --case sc_01

# Full 20-case dev eval
.venv/bin/python evals/run_eval.py --split dev --label my_run

# Compare two runs
.venv/bin/python evals/run_eval.py --compare evals/results/baseline.json evals/results/improved.json
```

---

## API & Tools Reference

| Endpoint | Purpose |
| --- | --- |
| `GET /health` | Service health check |
| `GET /runs?state=failed` | List failed DAG runs from Airflow 3 API |
| `GET /demo-cases` | List 20 dev incident fixtures for demos |
| `POST /investigations` | Start async investigation (`dag_id`, `run_id`, optional `case_id`) |
| `GET /investigations` | List recent stored investigations |
| `GET /investigations/{id}` | Poll status, structured report, tokens, latency, and tool trace |

| Tool | Limit / Behavior |
| --- | --- |
| `get_logs` | Last 200 log lines, secrets masked, 3× retry |
| `get_run_history` | Recent DAG runs & task states via Airflow 3 API |
| `get_schema` | Current CSV/table columns vs latest `schema_snapshots` diff |
| `run_readonly_sql` | Single `SELECT` only (`sqlglot` + `agent_ro`), max 50 rows, 10 s timeout |
| `search_runbooks` | Hybrid pgvector cosine + Postgres FTS merged via RRF (top 5 chunks) |

---

## Repository Structure

```text
dags/        sales.py, customers.py, orders.py
data/        sales.csv, customers.csv, orders.csv
sql/         init.sql, readonly_role.sql
runbooks/    12 *.md operational guides, ingest.py
agent/       loop.py, prompts.py, schemas.py, tracing.py
agent/tools/ airflow.py, database.py, search.py
app/         api.py, ui.py
evals/       generate_cases.py, run_eval.py, run_stress.py, bench_retrieval.py, cases.jsonl, test_cases.jsonl
tests/       test_agent_loop.py, test_search_and_eval.py, test_security_and_tools.py
.github/     workflows/ci.yml
Dockerfile, docker-compose.yaml, pyproject.toml, requirements.txt, requirements-dev.txt, .env.example
```

---

## Demo Script (60–90 seconds)

1. **(0:00–0:15)** Show Airflow UI (`:8080`) with the 3 DAGs (`sales_pipeline`, `customers_pipeline`, `orders_pipeline`) and note that the agent is strictly read-only.
2. **(0:15–0:45)** Open Streamlit UI (`:8501`), pick `sc_01` (or a live failed run), click **Investigate**, show the returned diagnosis (`schema_change`, `high` confidence), exact evidence quotes, `schema_change.md` citation, and expandable tool trace.
3. **(0:45–1:05)** Trigger a bad query check (e.g. show `sql/readonly_role.sql` + `validate_readonly_sql` blocking `DROP` and `investigations`).
4. **(1:05–1:25)** Flash the eval table: dev improved from **50% → 100%** accuracy with **−48% tokens**, and **10/10 (100%)** on the untouched held-out test set in **7.5 s avg**.

## Resume Bullet

> Built a read-only AI incident investigator for Apache Airflow 3 using Gemini tool calling, PostgreSQL/pgvector hybrid RAG (RRF), FastAPI, Streamlit, and Docker Compose; enforced dual-layer SQL safety (`sqlglot` AST + `SELECT`-only Postgres role), reduced token usage by 48% and latency by 40% via prompt/tool batching and rate-limit-aware retries, and achieved 100% root-cause accuracy, runbook citation, and evidence recall on 20 dev and 10 held-out synthetic failure cases (7.5 s avg latency).
