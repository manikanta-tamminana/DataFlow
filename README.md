# DataFlow

[![CI](https://github.com/manikanta-tamminana/DataFlow/actions/workflows/ci.yml/badge.svg)](https://github.com/manikanta-tamminana/DataFlow/actions/workflows/ci.yml) · [Public GitHub repository](https://github.com/manikanta-tamminana/DataFlow)

DataFlow is a small, end-to-end e-commerce analytics platform built to demonstrate the reliable path from a structured source file to a queryable warehouse and business dashboard. It includes an API, a deterministic 60-row sample feed, a pandas transformation, a PostgreSQL star schema, an Airflow trigger DAG, and a React analytics console. The local API defaults to SQLite so the core project can be explored without Docker; Compose runs PostgreSQL and the full service set.

## Problem and objectives

Operational commerce records are useful only after they can be trusted and queried consistently. DataFlow keeps original rows for traceability, normalizes and checks incoming orders, loads customer/product/date dimensions and order facts idempotently, then exposes aggregates through a documented API. It is a portfolio-scale implementation, not a claim of production certification.

## Features

- Repeatable CSV ingestion with raw batch records and normalized order rows.
- Pandas cleaning, duplicate handling, explicit reject counts, and Pandera validation contract.
- PostgreSQL-compatible fact and dimension tables with constraints and indexes.
- Duplicate-safe order fact loading by unique order ID and pipeline run metadata.
- FastAPI health, source, pipeline, run, quality, warehouse, and analytics endpoints.
- Airflow daily DAG that triggers the pipeline API with retries; manual triggering is available in both UI and API.
- Responsive Tailwind CSS plus React dashboard for live revenue, order, quality, pipeline, product, and activity metrics.
- Compose services for PostgreSQL, API, frontend, and Airflow scheduler/web UI.

## Architecture

```mermaid
flowchart LR
  SRC[CSV, JSON, or REST source] --> ING[Ingestion adapter]
  ING --> RAW[(Raw records with source and batch)]
  ING --> TR[ pandas normalization and reject handling ]
  TR --> VAL[Pandera contract]
  VAL --> WH[(PostgreSQL warehouse)]
  WH --> API[FastAPI analytics and monitoring API]
  API --> UI[React and Recharts dashboard]
  AF[Airflow daily DAG] --> API
```

```mermaid
sequenceDiagram
  participant S as Sample CSV
  participant P as Pipeline service
  participant R as Raw layer
  participant T as Transform and validation
  participant W as Warehouse
  participant A as API and dashboard
  S->>P: Read source rows
  P->>R: Persist source payload and batch ID
  P->>T: Normalize dates, numbers, strings; classify invalid rows
  T->>W: Upsert dimensions and unseen order facts
  W-->>A: SQL aggregates for dashboard
  P-->>A: Persist run counts, status, duration timestamps
```

## Repository layout

- `backend/app`: FastAPI routes, configuration, SQLAlchemy session, models, pipeline service.
- `backend/migrations`: Alembic environment and schema revisions.
- `backend/tests`: transformation unit tests.
- `data_engine`: source adapters and transformation/validation code.
- `airflow/dags`: scheduled pipeline trigger DAG.
- `frontend`: TypeScript React dashboard and Vite configuration.
- `sample_data/orders.csv`: deterministic, locally bundled feed.

## Data model

`fact_orders` stores one order line per unique `order_id`, quantity, revenue, date and foreign keys. `dim_customers`, `dim_products` and `dim_dates` hold descriptive attributes. `raw_records` holds original serialized records with source, batch ID and ingestion timestamp. `pipeline_runs` records status, start/end, extracted/loaded/rejected counts, quality score and failure detail. Foreign keys connect facts to dimensions; unique order IDs prevent repeat loads. Revenue is quantity multiplied by unit price. A run’s quality score is accepted input count divided by eligible extracted input count; a successful replay with no new eligible rows has no new records to validate.

## ETL and orchestration

The source adapters read CSV and JSON files or paginated HTTPS JSON APIs. File paths must remain under `sample_data/`; REST requests validate public HTTPS hosts, disable redirects, use bounded pagination, timeouts, and retries. Transformation uses pandas to trim strings, parse UTC dates, coerce numbers, keep the last repeated order ID while explicitly rejecting earlier duplicate rows, derive revenue, and return invalid rows with a reason. The pipeline applies a Pandera schema to normalized accepted rows. The pipeline stores raw rows, persisted reject reasons, dimensions, facts, source state, watermarks, and its run record in one transaction. Source watermarks advance only after a successful non-backfill run with no rejects; date backfills record their requested range and do not advance the watermark. Existing order IDs are skipped, so replay is safe for this immutable sample source. Airflow's `dataflow_orders` DAG runs daily, supports manual source/date parameters, disables historical catchup by default, and retries the API trigger twice. Manual execution uses `POST /api/pipelines/run`, `POST /api/pipelines/backfill`, or the Airflow UI.

## API

Interactive OpenAPI documentation is at `http://localhost:8000/docs` (local API) or `http://localhost:8000/docs` in Compose.

| Method | Endpoint | Purpose |
|---|---|---|
| GET | `/api/health` | Service health |
| GET/POST | `/api/sources` | List or add validated sources (writes require admin key in production) |
| PATCH/DELETE | `/api/sources/{source_id}` | Enable/disable or safely remove source |
| GET | `/api/pipelines` | Pipeline metadata and latest state |
| POST | `/api/pipelines/run` | Run a configured source (writes require admin key in production) |
| POST | `/api/pipelines/backfill` | Run a bounded date-range backfill without moving the watermark |
| GET | `/api/runs?limit=20` | Recent execution history |
| GET | `/api/quality` | Recent validation totals and score |
| GET | `/api/rejections?limit=50&offset=0` | Paginated rejects with sensitive fields redacted |
| GET | `/api/settings` | Safe runtime settings (never returns secrets) |
| GET | `/api/warehouse` | Table descriptions and row counts |
| GET | `/api/analytics` | Revenue, order, product, category, region aggregates |

## Prerequisites and local setup

Python 3.12 recommended, Node.js 22 recommended. Docker Desktop is needed for PostgreSQL and Airflow Compose services. PostgreSQL 16 is used in Compose.

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r backend/requirements.txt
cd backend && PYTHONPATH=. alembic upgrade head
PYTHONPATH=. uvicorn app.main:app --reload --port 8000
```

In another terminal:

```bash
cd frontend
npm install
npm run dev
```

Open `http://localhost:5173`, then choose **Run pipeline** to load the included data. The Vite dev server proxies API requests to port 8000. The local app uses SQLite at `backend/dataflow.db` (run commands from `backend`).

## Docker Compose

```bash
./scripts/init-secrets.sh
docker compose up --build
```

Services: dashboard `http://localhost:8080`, API and docs `http://localhost:8000` and `/docs`, Airflow UI `http://localhost:8081`, PostgreSQL internal to the Compose network. `scripts/init-secrets.sh` creates a mode-600, Git-ignored `.env` containing unique random passwords and an API admin token. Paste `ADMIN_TOKEN` into **Settings → Admin API key** to enable dashboard writes. The API and Airflow metadata databases use distinct non-superuser roles; the PostgreSQL bootstrap account is used only for role/database setup. If `.env` already exists, the script refuses to overwrite it by default; `./scripts/init-secrets.sh --upgrade-existing` merges separate service-role secrets and rotates the configured Airflow UI password while preserving the current database bootstrap password for existing volumes. Keep the file local and use a deployment secret store when running outside a development machine. `docker compose down` stops services; `docker compose down -v` also deletes the local database volume.

## Migrations, sample data, and tests

The API applies Alembic migrations at startup. Migrations can also be run manually: from `backend`, run `PYTHONPATH=. alembic upgrade head`. The sample dataset is loaded by the manual API trigger, not by startup. Run backend tests from the `backend` directory with `PYTHONPATH=.. ../.venv/bin/python -m pytest -q`; run Ruff with `PYTHONPATH=.. ../.venv/bin/ruff check .`. Frontend checks: `cd frontend && npm install && npm run lint && npm run build`. Ruff: `ruff check backend/app data_engine backend/tests`.

## Recovery and reliability

- Each run stores source, batch, fetched/extracted/loaded/rejected counts, status, timestamps, duration, and failure details.
- Raw rows and warehouse changes commit transactionally. A failed run rolls back the batch and persists a sanitized failure record; a later retry can safely replay.
- Persisted rejects include reasons and batch lineage. The read endpoint paginates and redacts email and other sensitive fields.
- Source watermarks advance only after a successful, reject-free, non-backfill execution. Backfills keep their date range in run history and preserve the watermark.
- Existing order IDs are skipped, preventing duplicates for repeat runs. Updates to changed source rows are not implemented; the bundled sample is immutable.

## Security and limitations

REST source URLs require public HTTPS addresses, reject embedded credentials, validate DNS results before requests, disable redirects, and use bounded retries and pagination. File sources are restricted to CSV/JSON files under `sample_data/`. API write endpoints require the configured `ADMIN_TOKEN`; production mode also rejects writes when no token is configured. Generate a unique token and rotate it through the environment. CORS is configurable. Compose requires credentials through the ignored `.env` file and provides no shared default passwords. Use secret management, TLS, least-privilege DB users, and network restrictions before exposing services. Compose uses a bootstrap superuser only during database role setup; the API and Airflow use distinct non-superuser roles with access limited to their own databases.

Airflow has one orchestration task that calls the shared API pipeline, rather than separate extract/transform/load Airflow tasks. Changed-record updates, role-based API permissions, production-grade secret rotation, high-volume streaming, and managed cloud deployment are outside this portfolio implementation. Headless Chrome review covered all seven dashboard sections at desktop and mobile sizes. Hosted CI runs include Airflow retry/recovery, backfill/watermark, and database-role integration tests.

## CI and validation

GitHub Actions runs `pip-audit`, Ruff, Alembic migrations and PostgreSQL pipeline integration tests, frontend tests/lint/build and npm audit, Compose validation, plus a Compose-backed Airflow integration job covering retry exhaustion, recovery, historical backfill, watermark preservation, and service-role separation. Local verification on 2026-12-08 included 15 backend tests, Ruff, 5 frontend tests, TypeScript, production build, live PostgreSQL Compose health, two API pipeline runs (60 initial inserts and zero duplicate inserts), a date backfill with unchanged watermark, a persisted failure/recovery scenario, and a successful manual Airflow DAG run. Python dependency auditing after upgrades reported no known vulnerabilities; npm audit also reported zero vulnerabilities. Live Airflow verification also covered a date-range backfill and a forced missing-source failure that exhausted the configured retries. The latest hosted workflow status is shown in the badge above; it runs on pushes and pull requests.

## Dashboard screenshots

Reviewed in headless Chrome at desktop and 390px mobile widths. The screenshots use the bundled synthetic sample data.

![DataFlow overview at desktop width](docs/screenshots/dashboard-desktop.png)

![DataFlow overview at mobile width](docs/screenshots/dashboard-mobile.png)

![DataFlow analytics view](docs/screenshots/dashboard-analytics.png)

## Further development

Potential next steps include update-aware fact loading, per-stage Airflow tasks, managed production secret integration, deeper end-to-end UI automation, load testing, and deploying to a managed cloud environment. These are enhancements beyond the implemented and locally verified workflow above.
