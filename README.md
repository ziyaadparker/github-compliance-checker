# Scytale GitHub Compliance Monitor

A scheduled, containerized data pipeline that audits pull-request hygiene
across every repository in a GitHub organization. It runs daily on
Airflow, collects PR metadata / reviews / CI status / commits, derives
per-PR compliance flags, and stores the result as Parquet for downstream
reporting.

The default target organization is
[`Scytale-exercise`](https://github.com/Scytale-exercise).

---

## Contents

- [Architecture](#architecture)
- [Approach](#approach)
- [Tech stack](#tech-stack)
- [Repository layout](#repository-layout)
- [Quick start (Docker + Airflow)](#quick-start-docker--airflow)
- [Running locally without Docker](#running-locally-without-docker)
- [Pipeline tasks](#pipeline-tasks)
- [Output schema](#output-schema)
- [Sample outputs](#sample-outputs)
- [Logging & alerting](#logging--alerting)
- [Configuration](#configuration)
- [Testing](#testing)
- [Design decisions](#design-decisions)

---

## Architecture

```
        ┌───────────────────────┐
        │  Airflow Scheduler    │  (cron: 0 0 * * *)
        └──────────┬────────────┘
                   │ triggers
                   ▼
     ┌────────────────────────────┐
     │   DAG: github_compliance_  │
     │         monitor            │
     └───────┬──────────┬─────────┘
             │          │
             ▼          ▼
        extract  ─►  transform  ─►  load
            │            │             │
            ▼            ▼             ▼
   data/raw/*.json  (in-memory DF)  data/processed/*.parquet
                                    data/processed/*.summary.json
```

Each task is a thin Airflow `PythonOperator` that delegates to a pure
Python function in `src/`. The same functions can be imported and run
outside Airflow (`python main.py`) which makes development + testing
fast.

## Approach

The pipeline follows a classic **extract → transform → load** pattern
on a fixed schedule, with **Airflow only orchestrating** and **all
business logic in `src/`**.

**Extract** walks the configured GitHub organization: list repos, list
closed PRs, then for each PR fetch reviews, legacy combined status,
modern check runs, and commits. A small **HTTP client** centralizes
pagination, retries with backoff, and rate-limit handling; PR-level
fetches run **concurrently** to keep wall-clock time down. Raw payloads
are written to **JSON on disk** so runs are inspectable and XComs stay
small.

**Transform** reads that JSON, **validates** each record with a
JSON-Schema (invalid rows are logged and skipped), then applies
**explicit compliance rules** in Pandas: at least one current approval
per PR, and all completed checks passing (Statuses + Checks APIs).

**Load** writes a **timestamped Parquet** file plus a small **summary
JSON** for dashboards or alerts. Outputs are append-only so each run
leaves an audit trail without overwriting prior results.

## Tech stack

| Layer | Tool |
|---|---|
| Orchestration | Apache Airflow **2.11.0** (LocalExecutor) |
| Metadata DB | Postgres 15 |
| Containerization | Docker + Docker Compose |
| Language | Python 3.11 (type-hinted throughout) |
| Data | Pandas 2.2, PyArrow 17 (Parquet) |
| Validation | `jsonschema` (Draft-07) |
| HTTP | `requests` (session + retries) |
| Tests | `pytest`, `responses` |

## Repository layout

```
.
├── dags/
│   └── github_compliance_dag.py     # Airflow DAG wiring extract->transform->load
├── src/
│   ├── config.py                    # Env-driven runtime settings
│   ├── logger.py                    # Unified logging config
│   ├── github_client.py             # Resilient REST client (pagination, retries, rate limits)
│   ├── schemas.py                   # JSON-Schema for extracted PR records
│   ├── extract.py                   # Task 1: fetch PRs + reviews + checks + commits
│   ├── transform.py                 # Task 2: validate, apply compliance rules
│   └── load.py                      # Task 3: write Parquet + summary JSON
├── tests/                           # pytest suite
├── data/
│   ├── raw/                         # Extract outputs (JSON)
│   └── processed/                   # Load outputs (Parquet + summary)
├── logs/                            # Airflow task logs (bind-mounted)
├── Dockerfile                       # Airflow 2.11.0 + project deps
├── docker-compose.yml               # Postgres + airflow-init + webserver + scheduler
├── requirements.txt
├── main.py                          # Local runner (non-Airflow)
├── .env.example
└── README.md
```

## Quick start (Docker + Airflow)

### 1. Prerequisites

- Docker Engine 24+ and Docker Compose v2.
- (Optional but recommended) a GitHub personal access token with the
  `public_repo` scope. Without it you are capped at 60 requests/hour.

### 2. Configure environment

```bash
cp .env.example .env
# edit .env, at minimum set AIRFLOW_UID=$(id -u) on Linux
echo "AIRFLOW_UID=$(id -u)" >> .env
# (optional, highly recommended)
# GITHUB_TOKEN=ghp_...
```

### 3. Start Airflow

```bash
docker compose up -d --build
```

The first boot builds the custom image (Airflow 2.11.0 + pipeline deps),
initializes the metadata DB, and creates an `admin` user.

Visit http://localhost:8080 and log in with `admin` / `admin` (or
whatever you set in `.env`).

### 4. Trigger the DAG

The DAG `github_compliance_monitor` is scheduled for **00:00 UTC
daily**. To run it on demand:

- Web UI → DAGs → `github_compliance_monitor` → ▶ "Trigger DAG".
- Or from the CLI:

  ```bash
  docker compose exec airflow-scheduler airflow dags trigger github_compliance_monitor
  ```

### 5. Inspect the output

```bash
ls data/raw/         # JSON snapshots (one per run)
ls data/processed/   # Parquet + summary JSON (one per run)
```

### 6. Tear down

```bash
docker compose down          # keep volumes (preserve metadata + data)
docker compose down -v       # also delete the postgres volume
```

## Running locally without Docker

For development iteration the same code runs under a plain virtualenv.

```bash
pyenv activate env311
pip install -r requirements.txt
export GITHUB_TOKEN=ghp_...      # optional
python main.py
```

This executes the full extract → transform → load chain and prints a
summary to stdout. Outputs land in `data/raw/` and `data/processed/`
exactly like the Airflow run.

## Pipeline tasks

### 1. `extract`

- Lists every repository in the org (`GET /orgs/{org}/repos`).
- For every repo, lists closed PRs (`GET /repos/{owner}/{repo}/pulls?state=closed`)
  and for each PR fetches, **in parallel**:
  - `GET /repos/{owner}/{repo}/pulls/{n}/reviews`
  - `GET /repos/{owner}/{repo}/commits/{head_sha}/status` (legacy Statuses API)
  - `GET /repos/{owner}/{repo}/commits/{head_sha}/check-runs` (modern Checks API)
  - `GET /repos/{owner}/{repo}/pulls/{n}/commits`
- Writes a single `data/raw/github_raw_<run_id>.json` payload.

Resilience features built into `src/github_client.py`:

- **Pagination** via the RFC 5988 `Link` header (works for any list endpoint).
- **Retries with exponential backoff + jitter** for connection errors,
  5xx, 429, and 403s that signal rate-limit exhaustion.
- **Rate-limit awareness**: proactively sleeps until `x-ratelimit-reset`
  when the remaining budget drops under a configurable buffer.
- **Concurrency**: PR-level extraction runs in a `ThreadPoolExecutor`
  (default 8 workers, configurable via `GITHUB_MAX_WORKERS`).

### 2. `transform`

- Loads the raw JSON.
- Validates each record against a Draft-07 JSON-Schema (`src/schemas.py`).
  Invalid records are logged and dropped (the run is not aborted).
- Derives per-PR booleans:
  - `code_review_passed` — at least one **approved, not superseded**
    review by a distinct user.
  - `status_checks_passed` — all completed check-runs have a passing
    conclusion AND the legacy combined status is not `failure`.
    Missing CI → pass (configurable).
  - `is_compliant = code_review_passed AND status_checks_passed`.
- Produces summary statistics: total PRs, compliant count, compliance
  rate, violations by repository.

### 3. `load`

- Writes the DataFrame to
  `data/processed/compliance_<run_id>.parquet` (PyArrow engine).
- Writes a human-readable summary to
  `data/processed/compliance_<run_id>.summary.json`.

## Output schema

`data/processed/compliance_<run_id>.parquet` columns:

| Column | Type | Description |
|---|---|---|
| `pr_number` | Int64 | Pull request number |
| `pr_title` | string | PR title |
| `author` | string | `user.login` of the PR author |
| `author_id` | Int64 | `user.id` of the PR author |
| `repository` | string | Repo name (without the owner prefix) |
| `owner` | string | GitHub organization / user |
| `base_branch` | string | `base.ref` |
| `head_branch` | string | `head.ref` |
| `merged_at` | datetime64[ns, UTC] | Merge timestamp (null if not merged) |
| `state` | string | GitHub PR state (`closed`, `open`) |
| `merged` | boolean | Whether the PR was actually merged |
| `approved_review_count` | Int64 | Distinct reviewers whose *latest* review is APPROVED |
| `review_count` | Int64 | Total reviews (raw) |
| `code_review_passed` | boolean | At least one approved review |
| `total_checks` | Int64 | Legacy statuses + check runs seen for head SHA |
| `failed_checks` | Int64 | How many did not pass (incl. incomplete) |
| `status_checks_passed` | boolean | All required checks successful |
| `commit_count` | Int64 | Number of commits in the PR |
| `is_compliant` | boolean | `code_review_passed AND status_checks_passed` |

## Sample outputs

File paths in JSON summaries, XComs, and `main.py` stdout are **relative to
the project root** (for example `data/raw/...`, `data/processed/...`), not
absolute host paths.

`data/processed/compliance_<run_id>.summary.json` looks like:

```json
{
  "run_id": "20260421T000000Z",
  "generated_at": "2026-04-21T00:05:12.128173+00:00",
  "parquet_path": "data/processed/compliance_20260421T000000Z.parquet",
  "total_prs": 42,
  "compliant_prs": 35,
  "non_compliant_prs": 7,
  "compliance_rate": 0.8333,
  "violations_by_repository": {
    "repo-a": 4,
    "repo-b": 2,
    "repo-c": 1
  }
}
```

## Logging & alerting

### Format

Every module funnels through `src.logger.get_logger()`, which installs a
single stdout handler using the format:

```
2026-04-21T00:00:00+0000 | INFO     | scytale.extract | pid=123 | Fetched 42 PRs from repo foo
```

Fields: ISO-8601 timestamp (with timezone), level, logger name (module
path), process id, message. Level is controlled by `LOG_LEVEL`
(defaults to `INFO`).

In Airflow:

- Each task's stdout is captured in the task log (UI: *Graph → task →
  Logs*).
- The same logs are bind-mounted to `./logs/` on the host.
- Retries log a warning line of the form
  `Retryable HTTP 503 on GET ... (attempt 2/5). Retrying in 1.7s.` so
  rate-limit pressure is obvious at a glance.

### Alerting

`default_args` in the DAG set `retries=2` with exponential backoff so
transient failures self-heal. For a real deployment, set:

- `email_on_failure=True` + `email` list + SMTP env vars, or
- an `on_failure_callback` that posts to Slack / PagerDuty.

Both hooks are wired in Airflow and only need SMTP/webhook credentials;
no code changes are required.

## Configuration

All knobs are environment variables (see `.env.example`):

| Variable | Default | Purpose |
|---|---|---|
| `GITHUB_ORG` | `Scytale-exercise` | Organization to audit |
| `GITHUB_TOKEN` | *(unset)* | PAT for authenticated requests (5k req/hr) |
| `GITHUB_API_BASE` | `https://api.github.com` | Useful for GHE |
| `GITHUB_PER_PAGE` | `100` | Page size |
| `GITHUB_MAX_WORKERS` | `8` | Thread-pool size for PR extraction |
| `GITHUB_MAX_RETRIES` | `5` | Max retry attempts |
| `GITHUB_BACKOFF_BASE` | `1.0` | Initial backoff seconds |
| `GITHUB_BACKOFF_CAP` | `30.0` | Max backoff seconds |
| `GITHUB_RATE_LIMIT_BUFFER` | `5` | Pause when remaining ≤ this |
| `ONLY_CLOSED_PRS` | `true` | Limit extraction to closed PRs |
| `REQUIRE_MERGED` | `false` | Further filter to merged PRs |
| `LOG_LEVEL` | `INFO` | Log verbosity |

## Testing

```bash
pyenv activate env311
pip install -r requirements.txt
pytest -q
```

The suite covers:

- Pagination via the `Link` header.
- Retry behavior on 5xx and 403-with-secondary-rate-limit.
- Compliance rules (review latest-wins, mixed check conclusions,
  incomplete runs, "no CI configured" edge case).
- JSON-Schema validation (accept valid, drop malformed, allow extras).

## Design decisions

1. **Thin DAG, fat library.** The DAG file contains *only* plumbing
   (operators, dependencies, XComs). All business logic lives in
   `src/` so it can be unit-tested and also driven from `main.py`.
   This keeps Airflow out of the test path and makes iteration quick.

2. **Pass-by-filesystem, not XCom.** Large payloads (raw JSON,
   DataFrames) go to disk; only file paths go through XCom. XComs are
   backed by the Airflow metadata DB and aren't meant to store
   multi-megabyte blobs.

3. **LocalExecutor, not Celery.** A single DAG with three tasks does
   not justify the Redis + workers complexity of CeleryExecutor. We
   still get task-level parallelism (scheduler spawns subprocesses).

4. **Both Statuses and Checks APIs.** GitHub has two overlapping CI
   signal APIs. A faithful compliance check must examine both; looking
   at only one misses failures from either Travis-style statuses or
   GitHub Actions check-runs.

5. **"Latest review wins" for approvals.** Treating historic approvals
   as still valid would let a reviewer's later "changes requested"
   review be silently overridden. We dedupe by user and keep the most
   recent state.

6. **In-progress checks count as failures.** Conservative default: if
   CI hasn't finished, the PR has not proven it passes. A team that
   wants to whitelist optional/experimental checks can adjust the
   `PASSING_CHECK_CONCLUSIONS` / `TERMINAL_CHECK_STATUSES` sets in
   `src/transform.py`.

7. **Timestamped, append-only outputs.** Each run writes uniquely
   named files (`compliance_<run_id>.parquet`). Nothing is mutated in
   place, which gives us a free audit trail and makes re-running a
   DAG safe.

8. **Schema-validated, but permissive.** The JSON-Schema checks the
   fields we actually consume; unknown fields are allowed. This
   prevents GitHub adding a new attribute from breaking the pipeline
   while still catching real structural drift.

9. **Invalid records are dropped, not fatal.** One malformed PR
   response should not fail the whole daily run. The number of dropped
   records is logged loudly so drift is noticed.
