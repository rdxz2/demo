# Data Platform Demo

A self-contained, end-to-end data engineering portfolio project built by **Richard Dharmawan** ([rdxz2.github.io](https://rdxz2.github.io/)).

It implements a lending data platform from scratch: a Postgres OLTP workload simulator streams changes through a **custom-built logical replication CDC engine** into **BigQuery**, orchestrated and validated by **Airflow 3**, with **Metabase** for BI.

---

## Architecture

```mermaid
flowchart LR
    subgraph Local["Local Docker Compose Stack"]
        P["producer<br/>(user, loan, repayment)"]
        PG[("PostgreSQL 17<br/>wal_level=logical<br/>dummydb · metabase · airflow · cdc")]
        CS["cdc-streamer<br/>(pgoutput decoder · 3 threads)"]
        CU["cdc-uploader<br/>(dynamic .proto · BQ Write API)"]
        AF["Airflow 3.4.0<br/>(:8080 · LocalExecutor)"]
        MB["Metabase<br/>(:3000)"]

        P -->|"INSERT / UPDATE / DELETE"| PG
        MB <-->|"app metadata"| PG
        AF <-->|"Airflow & merger state"| PG
        PG -->|"WAL (pgoutput slot)"| CS
        CS -->|"JSONL files<br/>stream/ → upload/"| CU
    end

    subgraph GCP["Google Cloud (asia-southeast2)"]
        GS["Google Sheets"]
        GCS[("Cloud Storage")]
        BQLOG[("BigQuery Log Tables<br/>log__&lt;db&gt;.&lt;schema&gt;__&lt;table&gt;")]
        BQMAIN[("BigQuery Merged Tables<br/>&lt;db&gt;.&lt;schema&gt;__&lt;table&gt;")]
        BQDL[("BigQuery Datalake<br/>datalake.*")]
    end

    CU -->|"Storage Write API (_default)"| BQLOG
    AF -->|"cdc_merger DAG<br/>(merge → validate_log)"| BQLOG
    BQLOG -->|"daily merge"| BQMAIN
    GS -->|"gsheet_to_bq DAG"| GCS
    GCS -->|"transform & load"| BQDL
    BQMAIN -.->|"BI queries"| MB
```

---

## Components

### 1. OLTP Load Simulator (`producer/`)
A multiprocessing Python generator that creates and continuously mutates three lending tables in Postgres (`dummydb`):
- `public.user` — inserts, login updates, soft-deletes, hard-deletes
- `public.loan` — disbursements tied to active users
- `public.repayment` — payments and `is_paid_off` transitions

Throughput is tunable via environment variables (`PRODUCER_RATE`, `PRODUCER_WORKERS`, `PRODUCER_BATCH_SIZE`) or CLI flags, allowing controlled load and latency testing against the CDC pipeline.

### 2. Custom CDC Engine (`cdc/`)
Built without Debezium or managed CDC connectors to keep full control over protocol parsing, batching, and schema evolution:

- **Streamer (`cdc/streamer.py` + `cdc/decoder.py`)**
  - Hand-written binary parser for PostgreSQL's `pgoutput` logical replication protocol (`Begin`, `Relation`, `Insert`, `Update`, `Delete`, `Truncate`).
  - Runs 3 threads: *streamer* (reads WAL into a bounded queue), *consumer* (decodes messages and writes per-table JSONL files in `outputs/<db>/stream/`), and *monitor* (logs replication lag).
  - Moves closed files to `outputs/<db>/upload/` **before** sending flush LSN feedback (`send_feedback`) to Postgres, guaranteeing **at-least-once** delivery.
- **Uploader (`cdc/uploader.py`)**
  - Polls `upload/`, groups files by table, and uploads concurrently via a thread pool.
  - Dynamically generates and compiles a `.proto` schema per table at runtime using `grpc_tools.protoc`, prepends CDC metadata columns (`__m_*`, `__tx_*`), and streams rows via the **BigQuery Storage Write API** (`_default` stream).
  - Auto-creates log tables partitioned on `__tx_commit_ts` and evolves BigQuery schemas automatically when new source columns appear.
  - Sends operational alerts to Discord when `DISCORD_WEBHOOK_URL` is configured.

### 3. Orchestration & Batch Pipelines (`airflow/`)
Runs **Airflow 3.4.0** (`LocalExecutor`, `airflow standalone`) with two DAGs:
- **`cdc_merger`** (daily at `07:00`): For each configured source connection, merges append-only BigQuery log tables (`log__<db>.<schema>__<table>`) into current-state tables (`<db>.<schema>__<table>`), tracking merge watermarks in Postgres (`cdc` database, `public.merger`), followed by `validate_log` to verify log-to-target consistency.
- **`gsheet_to_bq`** (hourly `07:00–22:00`): Extracts Google Sheets ranges to GCS, runs a Python transformation step, and loads partitioned/clustered tables into BigQuery (`datalake.*`).

### 4. BI Layer (`metabase`)
Self-hosted **Metabase** (`v0.65.9.2`) backed by PostgreSQL (`metabase` database). Its database is also bootstrapped with a logical replication publication/slot and a DDL event trigger (`tg__create_table__set_replica_identity_full`) so tables without primary keys automatically receive `REPLICA IDENTITY FULL`.

---

## Key Engineering Decisions

| Area | Decision | Why |
|---|---|---|
| **Delivery semantics** | Send Postgres flush LSN only after moving closed files to `upload/`; delete leftover `stream/` files on restart | Guarantees at-least-once delivery; duplicates are resolved idempotently during the BigQuery merge step. |
| **Protobuf serialization** | Compile per-table `.proto` at runtime with every field marked `optional` | Prevents proto3 default values (`0`, `false`, `""`) from being omitted and serialized as `NULL` in BigQuery. |
| **BigQuery ingestion** | Storage Write API (`_default` stream) into partitioned log tables | Lower latency and cost than streaming inserts, while keeping raw change history for replay and audit. |
| **Schema evolution** | Inspect `pgoutput` `Relation` messages + Postgres catalog, alter BigQuery table on new columns | Handles additive source schema changes without manual intervention or pipeline downtime. |
| **GCP credentials** | Local Application Default Credentials (`.config/gcloud` via `make gcloud-setup`) | No long-lived service account JSON key files checked in or mounted. |

---

## Current Status & Known Gaps

In the spirit of keeping this repo honest about what is production-ready vs. in progress:
- **Two merger designs exist**: Airflow's `cdc_merger` DAG is the active batch merger. `cdc/merger.py` is an unfinished prototype for a standalone streaming merger (`merge()` is currently a stub) and is not wired into Docker Compose.
- **Metabase CDC is half-wired**: `docker/postgres/init.sql` creates the `metabase` publication/slot and Airflow's `CDC__MERGER_TARGET_CONN_IDS` includes `pg_metabase`, but `docker-compose.yaml` currently runs `cdc-streamer` and `cdc-uploader` for `dummydb` only.
- **Not yet added**: A `dbt` modeling layer (Bronze → Silver → Gold) on top of the merged BigQuery tables, and an automated test suite.

---

## Quickstart

### Prerequisites
- Docker & Docker Compose
- `gcloud` CLI (authenticated against a GCP project with BigQuery and GCS enabled)
- `uv` (optional, only if running Python services outside Docker)

### Run the full stack locally

```sh
# 1. One-time GCP ADC login (stored in ./.config/gcloud, isolated from ~/.config/gcloud)
make gcloud-setup

# 2. Optional: customize GCP project, region, ports, or producer rate
cp .env.example .env

# 3. Build and start all services (postgres, producer, cdc-streamer, cdc-uploader, airflow, metabase)
make up
```

Once running:
- **Airflow UI**: `http://localhost:8080` (local `SimpleAuthManager` with all-admins enabled)
- **Metabase UI**: `http://localhost:3000`
- **PostgreSQL**: `localhost:5432`

### Run individual components with `uv`

Each Python component is self-contained (Python 3.14, managed with `uv`):

```sh
cd producer && uv sync --frozen && uv run python producer.py --rate 10 --workers 2
cd cdc      && uv sync --frozen && uv run python streamer.py   # or uploader.py
cd airflow  && uv sync --frozen && PYTHONPATH=. uv run airflow standalone
```

---

## Repository Structure

```text
.
├── producer/          # Multiprocessing OLTP load simulator (user, loan, repayment)
├── cdc/               # Custom Postgres pgoutput CDC (streamer, decoder, uploader, WIP merger)
├── airflow/           # Airflow 3.4.0 DAGs (cdc_merger, gsheet_to_bq), custom hooks/operators
├── docker/
│   └── postgres/      # init.sql: roles, DBs, publications/slots, REPLICA IDENTITY trigger
├── metabase/          # Metabase helper SQL and notes
├── scripts/           # gcloud-setup.sh (repo-scoped ADC setup)
├── docker-compose.yaml
└── Makefile
```
