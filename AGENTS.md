# AGENTS.md

This file provides guidance to coding agents working in this repository. `CLAUDE.md` and `GEMINI.md` are symlinks to it: edit this file only.

> **Maintenance rule:** Update `AGENTS.md` whenever making architectural changes in this project (services, data flow, databases/roles/migrations, observability, config contracts, or dev workflows).

## What this is

A portfolio data-engineering project. It moves data from PostgreSQL into BigQuery through a self-built CDC pipeline, with Airflow 3.4.0 and Metabase (`v0.65.9.2`) around it. Each top-level Python component (`cdc/`, `producer/`, `airflow/`) is managed independently with `uv` (`pyproject.toml`, `uv.lock`, `.python-version` pinned to Python 3.14). There is no shared package, no test suite and no linter config.

## GCP Authentication (`xz12321`, `asia-southeast2`)

- Single GCP environment: project `xz12321`, default region/location `asia-southeast2`.
- All GCP calls in this repo use Application Default Credentials (ADC) stored in `.config/gcloud/` inside this repo (gitignored and dockerignored, never `~/.config/gcloud`), signed in with the personal Google account (`richard.dharmawan@gmail.com`).
- Initialize or refresh credentials with `make gcloud-setup` (runs `scripts/gcloud-setup.sh xz12321`).
- `Makefile` and `docker-compose.yaml` set `CLOUDSDK_CONFIG` to `.config/gcloud`. No service account key files (`sa.json`) are used.

## Data flow

```
[Local Docker Compose Stack]                                      [GCP: xz12321 / asia-southeast2]

producer ──writes (user, loan, repayment)──▶ postgres (PG 17, wal_level=logical)
                                               ├─ dummydb  (pub/slot: repl / repl_dummydb)
metabase (:3000) ◀──app metadata───────────▶  ├─ metabase (pub/slot: metabase / repl_metabase)
airflow  (:8080) ◀──Airflow metadata───────▶  ├─ airflow
                 ◀──merger state───────────▶  └─ cdcdb (public.merger)
                                                    │
cdc-streamer (cdc/streamer.py + decoder.py) ◀───────┘ logical replication (dummydb only in Compose)
   │ writes JSONL to outputs/<db>/stream/, moves closed files to outputs/<db>/upload/
   │ sends flush LSN feedback only after move (at-least-once)
cdc-uploader (cdc/uploader.py)
   │ dynamic .proto + BQ Storage Write API (_default) ──▶ BigQuery: log__<db>.<schema>__<table>
   │ deletes uploaded files, touches outputs/<db>/merge/<db.schema.table>.txt
   └─▶ [cdc/merger.py] (WIP, unused in Compose)

airflow DAGs:
  • cdc_merger   (daily 07:00)  for pg_dummydb, pg_metabase:
      log__<db>.<schema>__<table> ──merge──▶ <db>.<schema>__<table> ──▶ validate_log
  • gsheet_to_bq (hourly 07-22)
      Google Sheets ──▶ GCS (xz12321-demo) ──transform──▶ BigQuery: datalake.*
```

Current gaps to keep in mind:
- **Two merger designs**: Airflow's `cdc_merger` DAG is the active batch merger (`cdcdb` DB, `public.merger`, migrated by `cdc/streamer.py` from `cdc/migrations/1.sql`); `cdc/merger.py` is WIP (`merge()` ends in `pass`, still references the removed `cdc.merge_table` schema) and not in `docker-compose.yaml`.
- **Metabase CDC is half-wired**: `init.sql` creates `metabase`'s publication/slot and Airflow's `CDC__MERGER_TARGET_CONN_IDS` includes `pg_metabase`, but `docker-compose.yaml` only runs `cdc-streamer`/`cdc-uploader` against `dummydb`. Each `streamer.py`/`uploader.py` process is scoped to one source database.

### CDC (`cdc/`)

- **streamer.py** runs 3 threads. *streamer* reads replication messages into a bounded queue. *consumer* blocks on `q.get(timeout=STREAM_CONSUMER_POLL_INTERVAL_S)`, decodes events, and writes one open binary JSONL file per table using `orjson` (UTF-8 compatible with `uploader.py`'s `json.loads`). *monitor* logs lag every `STREAM_DELAY_PRINT_INTERVAL_S` seconds (default `1`).
  - The flush LSN is sent back to Postgres (`send_feedback`) only after `close_all_files()` has moved the files into the upload dir. Delivery is therefore at-least-once.
  - On startup the streamer deletes any leftover files in the stream dir (replayed from the slot), then runs SQL migrations from `cdc/migrations/*.sql` against the CDC metadata DB (`CDC_DB_NAME`, default `cdcdb`; other `CDC_DB_*` fields fall back to `STREAMER_DB_*`), tracking applied files in `public.migration`.
- **decoder.py** is a hand-written parser for the pgoutput binary protocol (Relation/Begin/Insert/Update/Delete/Truncate). Each class links to the matching PG protocol docs section. It opens its own non-replication connection to look up column types and nullability, and caches the serialized `__tb` metadata dict on `PgTable.tb_dict_cache` inside `decode_relation()`.
- **uploader.py**
  - Polls the upload dir and groups files by table. The table name is the last `-`-separated part of the filename: `<commit_ts>-<write_ts>-<db.schema.table>.json`.
  - Uploads each group in a thread pool.
  - Generates a `.proto` per table at runtime and compiles it with `grpc_tools.protoc` into `output/<db>/proto/` under the cwd, then imports it. Every proto field is `optional` so that default values such as `false` and `0` are not serialized as NULL.
  - Creates the log table when missing, partitioned on `__tx_commit_ts`. Adds new columns when the source schema changes.
  - Prepends the `__m_*` / `__tx_*` metadata columns in `META_PG_COLUMNS`.
- **merger.py** is unfinished WIP: `merge()` ends in `pass` and still references the removed `cdc.merge_table` schema (not used in Compose; `cdc/migrations/1.sql` was promoted to `public.merger` for Airflow's `cdc_merger` DAG).
- **config.py** holds a single pydantic `Settings` class, read from `.env` in the cwd and shared by all three services. `UPLOADER_BQ_PROJECT_ID` / `MERGER_BQ_PROJECT_ID` default to `xz12321`, `UPLOADER_BQ_DATASET_LOCATION` defaults to `asia-southeast2`, and `CDC_DB_NAME` defaults to `cdcdb`. GCP clients use ADC.
- The modules import each other flat (`from config import settings`), so run them from inside `cdc/`.

### Airflow (`airflow/`)

- Airflow 3.4.0, LocalExecutor, run as a single container via `airflow standalone` (runs `api-server`, `scheduler`, `dag-processor`, and `triggerer` together).
- `airflow/` itself is put on `PYTHONPATH`, so code imports as `config.settings`, `plugins.hooks...` and `scripts.cdc...`. DAGs folder = `airflow/dags`, plugins folder = `airflow/plugins`.
- `config/settings.py` reads env vars at import time (`OUTPUT_DIR`, `GCS_BUCKET`, `BQ_*`, `CDC__*`). `BQ_PROJECT_ID` defaults to `xz12321` and `BQ_DATASET_LOCATION` defaults to `asia-southeast2`. All GCP hooks (`BigQueryHook`, `GCSHook`, `GSheetHook`) use ADC.
- DAGs (using Airflow 3 `airflow.sdk` + `apache-airflow-providers-standard`):
  - `cdc_merger`: one TaskGroup per conn id in `CDC__MERGER_TARGET_CONN_IDS`, running merge then validate_log.
  - `gsheet_to_bq`: GSheet → GCS → transform → BigQuery.
- The Airflow merger keeps its metadata in a separate `cdcdb` Postgres database (`public.merger`, conn `pg_cdc`). This is a different schema from the `cdc.merge_table` used by `cdc/merger.py`.
- Connections come from env as `AIRFLOW_CONN_PG_CDC` / `AIRFLOW_CONN_PG_METABASE` / `AIRFLOW_CONN_PG_DUMMYDB` (configured in `docker-compose.yaml`).

### Producer (`producer/`)

A multiprocessing load simulator that creates tables/indexes in `dummydb`, seeds initial users, and emits user/loan/repayment `INSERT`, `UPDATE`, and `DELETE` events at a configurable rate (`--rate` / `PRODUCER_RATE`, `--workers` / `PRODUCER_WORKERS`, `--batch-size` / `PRODUCER_BATCH_SIZE`). Connection details come from standard `PGHOST`/`PGPORT`/`PGDATABASE`/`PGUSER`/`PGPASSWORD` env vars.

## Observability

- **Sentry (`rdxz2/xzdemo`)**: All three components (`cdc/`, `producer/`, `airflow/`) are instrumented with `sentry-sdk==3.1.0` (`apache-airflow[sentry]==3.4.0` in Airflow) when `SENTRY_DSN` is set (`SENTRY_ENVIRONMENT` defaults to `development`; traces sampled at `1.0` non-prod, `0.1` in production).
  - `cdc/` (`common.init_sentry`) and `producer/` (`producer.init_sentry`, called after `logger.remove()`/`logger.add()` in main and worker processes) use `LoguruIntegration(level=INFO, breadcrumb_level=INFO, event_level=ERROR)` and tag events with `service`.
- **Discord**: `cdc/common.py` (`send_message` / `DISCORD_WEBHOOK_URL`) is reserved for **non-error notifications only**; all error reporting goes to Sentry.

## Local Stack (`docker-compose.yaml`)

All services (`postgres`, `producer`, `cdc-streamer`, `cdc-uploader`, `airflow`, `metabase`) can be run locally with Docker Compose:

```sh
make gcloud-setup              # one-time personal GCP ADC login into ./.config/gcloud
cp .env.example .env           # optional overrides (defaults to xz12321 / asia-southeast2)
make dd                        # docker compose up --build (see `make help` for install, psql, etc.)
```

- `docker/postgres/init.sql` bootstraps roles (`repl`, `dummy`, `airflow`, `metabase`), databases (`dummydb`, `cdcdb`, `airflow`, `metabase`), logical replication publications/slots, the `REPLICA IDENTITY FULL` event trigger on first boot, read-only `SELECT` grants for `metabase` on `dummydb` and `airflow`, and `airflow` default privileges on `cdcdb` tables created by `repl`.
- Airflow UI: `http://localhost:8080` (`SimpleAuthManager` with `ALL_ADMINS=True` locally), Metabase UI: `http://localhost:3000`.

## Commands

All Python dependencies are managed with `uv` (no `requirements.txt`):

```sh
# Run any component locally with uv
cd producer && uv sync --frozen && uv run python producer.py
cd cdc && uv sync --frozen && uv run python streamer.py        # or uploader.py / merger.py
cd airflow && uv sync --frozen && PYTHONPATH=. uv run airflow standalone
```

Docker images (build context = the component folder):

```sh
cd cdc && docker build -t cdc-streamer -f Dockerfile.streamer .   # also Dockerfile.uploader, Dockerfile.merger
cd producer && docker build -t producer .
cd airflow && docker build -t airflow .
```
