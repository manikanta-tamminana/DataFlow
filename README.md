# DataFlow

DataFlow is a small, end-to-end e-commerce analytics platform built to demonstrate the reliable path from a structured source file to a queryable warehouse and business dashboard. It includes an API, a deterministic 60-row sample feed, a pandas transformation, a PostgreSQL star schema, an Airflow trigger DAG, and a React analytics console. The local API defaults to SQLite so the core project can be explored without Docker; Compose runs PostgreSQL and the full service set.

## Problem and objectives

Operational commerce records are useful only after they can be trusted and queried consistently. DataFlow keeps original rows for traceability, normalizes and checks incoming orders, loads customer/product/date dimensions and order facts idempotently, then exposes aggregates through a documented API. It is a portfolio-scale implementation, not a claim of production certification.

## Features

- Repeatable CSV ingestion with raw batch records and normalized order rows.
- Pandas cleaning, duplicate handling, explicit reject counts, and Pandera validation contract.
- PostgreSQL-compatible fact and dimension tables with constraints and indexes.
- Idempotent order upserts by unique order ID and pipeline run metadata.
- FastAPI health, source, pipeline, run, quality, warehouse, and analytics endpoints.
- Airflow daily DAG that triggers the pipeline API with retries; manual triggering is available in both UI and API.
- Responsive Tailwind CSS plus React dashboard for live revenue, order, quality, pipeline, product, and activity metrics.
- Compose services for PostgreSQL, API, frontend, and Airflow scheduler/web UI.

## Architecture

```mermaid
flowchart LR
  CSV[Sample CSV or future REST adapter] --> ING[Ingestion adapter]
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
- `backend/migrations`: Alembic environment and initial schema revision.
- `backend/tests`: transformation unit tests.
- `data_engine`: source adapters and transformation/validation code.
- `airflow/dags`: scheduled pipeline trigger DAG.
- `frontend`: TypeScript React dashboard and Vite configuration.
- `sample_data/orders.csv`: deterministic, locally bundled feed.

## Data model

`fact_orders` stores one order line per unique `order_id`, quantity, revenue, date and foreign keys. `dim_customers`, `dim_products` and `dim_dates` hold descriptive attributes. `raw_records` holds original serialized records with source, batch ID and ingestion timestamp. `pipeline_runs` records status, start/end, extracted/loaded/rejected counts, quality score and failure detail. Foreign keys connect facts to dimensions; unique order IDs prevent repeat loads. Revenue is quantity multiplied by unit price. The dashboard's quality score is accepted input count divided by extracted input count for the latest run.

## ETL and orchestration

The sample adapter reads CSV with the Python standard library. Transformation uses pandas to trim strings, parse UTC dates, coerce numbers, keep the last repeated order ID while explicitly rejecting earlier duplicate rows, derive revenue, and return invalid rows with a reason. The pipeline applies a Pandera schema to normalized accepted rows. The pipeline stores raw rows, dimensions, facts and its run record in one database session. Existing order IDs are skipped, so replay is safe for this immutable sample source. Airflow's `dataflow_orders` DAG runs daily, disables historical catchup by default, and retries the API trigger twice. Manual execution uses `POST /api/pipelines/run` or the Airflow UI.

## API

Interactive OpenAPI documentation is at `http://localhost:8000/docs` (local API) or `http://localhost:8000/docs` in Compose.

| Method | Endpoint | Purpose |
|---|---|---|
| GET | `/api/health` | Service health |
| GET | `/api/sources` | Configured sample source and loaded count |
| GET | `/api/pipelines` | Pipeline metadata and latest state |
| POST | `/api/pipelines/run` | Run the bundled sample pipeline |
| GET | `/api/runs?limit=20` | Recent execution history |
| GET | `/api/quality` | Recent validation totals and score |
| GET | `/api/warehouse` | Table descriptions and row counts |
| GET | `/api/analytics` | Revenue, order, product, category, region aggregates |

## Prerequisites and local setup

Python 3.12 recommended, Node.js 22 recommended. Docker Desktop is needed for PostgreSQL and Airflow Compose services. PostgreSQL 16 is used in Compose.

```bash
cp .env.example .env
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
cp .env.example .env
docker compose up --build
```

Services: dashboard `http://localhost:8080`, API and docs `http://localhost:8000` and `/docs`, Airflow UI `http://localhost:8081`, PostgreSQL is internal to the Compose network. Set `POSTGRES_PASSWORD`, `AIRFLOW_USERNAME`, and `AIRFLOW_PASSWORD` in `.env` before sharing a network or using non-local environments. `docker compose down` stops services; `docker compose down -v` also deletes the local database volume.

## Migrations, sample data, and tests

The API creates tables on startup for convenient local evaluation. Alembic's initial revision is also available: from `backend`, run `PYTHONPATH=. alembic upgrade head`. The sample dataset is loaded by the manual API trigger, not by startup. Run backend tests from repository root with `PYTHONPATH=.:backend pytest -q backend/tests`. Frontend checks: `cd frontend && npm install && npm run lint && npm run build`. Ruff: `ruff check backend/app data_engine backend/tests`.

## Recovery and reliability

- If a future API source is unavailable, retries belong in that adapter; the supplied CSV path remains deterministic and independent of external services.
- Invalid CSV rows are counted and returned as rejects by transformation; the sample currently has no rejects. A persistent reject table and user-upload flow are future work.
- A database outage fails the pipeline request and is visible in API logs. The run endpoint reports an error; retry is safe for inserted order IDs.
- A process interruption relies on the database transaction to roll back unfinished writes. The next run replays raw data and skips fact rows already committed.
- Replaying the same order feed preserves one fact per order ID. Changed source values for an existing ID are not yet updated; the implementation favors duplicate prevention for the included immutable feed.
- Historical backfill can use Airflow manual runs, but the current DAG always reads the bundled sample file. Parameterized date-range extraction is future work.

## Security and limitations

Credentials are environment-configured and `.env` is ignored by Git. The sample Compose credentials are for local evaluation only. CORS is configurable. The current Compose setup shares one PostgreSQL account between API and Airflow; production deployments should create distinct least-privilege roles, use secret management, TLS, and network restrictions. API-level CSV uploads, REST pagination adapters, retrying external extraction, dedicated rejection persistence, full run-step logs, role-based auth, frontend tests, and high-volume batch loading are not implemented yet.

## Future improvements

Add parameterized REST/JSON/CSV source registration, a reject ledger, true incremental source watermarks, update-aware slowly changing dimensions, richer run/task event logs, API pagination, access control, load/performance tests, and user-selected backfill ranges. Metabase can be connected to the PostgreSQL warehouse if a separate BI surface is useful.
