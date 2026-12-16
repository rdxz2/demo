# Self-Hosted PostgreSQL-to-BigQuery CDC & Data Platform

A lightweight, end-to-end data platform engineered for lean data teams: a **zero-JVM, zero-Kafka PostgreSQL logical replication (`pgoutput`) CDC engine** streaming directly into **BigQuery via the Storage Write API**, paired with **Airflow 3** watermark-driven incremental merges, **lock-free point-in-time data reconciliation**, and **Metabase** BI.

Built by **Richard Dharmawan** ([rdxz2.github.io](https://rdxz2.github.io/)).

> **Why build a custom CDC engine instead of Debezium or managed CDC?**
> Standard Debezium stacks require operating Kafka, Kafka Connect, Schema Registry, and JVM tuning—heavy operational overhead for a 1–2 person data team. Managed CDC services charge per-GB ingestion premiums and hide schema-evolution edge cases. This platform replaces that entire middle tier with two small Python processes (`cdc-streamer` + `cdc-uploader`) while keeping **at-least-once guarantees**, **automatic additive schema evolution**, **partition-enforced BigQuery cost controls**, and **automated source-to-warehouse parity checks**.

---

## System Architecture

```mermaid
flowchart LR
    subgraph OLTP["Source OLTP & Load Simulator"]
        P["producer<br/>(multiprocessing OLTP workload:<br/>user · loan · repayment)"]
        PG[("PostgreSQL 17<br/>wal_level=logical<br/>dummydb · metabase · airflow · cdc")]
        P -->|"INSERT / UPDATE / DELETE"| PG
    end

    subgraph CDC["Custom CDC Engine (Zero-JVM / Zero-Kafka)"]
        CS["cdc-streamer<br/>• hand-written pgoutput binary decoder<br/>• 3 threads (reader · consumer · monitor)<br/>• LSN feedback after atomic rename"]
        CU["cdc-uploader<br/>• per-table thread serialization<br/>• runtime proto3 compilation<br/>• BQ Storage Write API (_default)"]
        PG -->|"WAL stream<br/>(pgoutput v1)"| CS
        CS -->|"JSONL micro-batches<br/>stream/ → upload/"| CU
    end

    subgraph GCP["BigQuery & GCS (asia-southeast2)"]
        BQLOG[("BigQuery Log Tables<br/>log__&lt;db&gt;.&lt;schema&gt;__&lt;table&gt;<br/>DAY-partitioned · filter required")]
        BQMAIN[("BigQuery Serving Tables<br/>&lt;db&gt;.&lt;schema&gt;__&lt;table&gt;<br/>partitioned & clustered")]
        GS["Google Sheets"] -->|"gsheet_to_bq"| GCS[("Cloud Storage")] -->|"transform & load"| BQDL[("BigQuery Datalake<br/>datalake.*")]
    end

    subgraph Control["Orchestration & BI"]
        AF["Airflow 3.4.0<br/>(cdc_merger · validate_log · gsheet_to_bq)"]
        MB["Metabase<br/>(:3000)"]
    end

    CU -->|"ProtoRows gRPC"| BQLOG
    AF -->|"incremental MERGE<br/>(watermark in cdcdb.public.merger)"| BQLOG
    BQLOG -->|"dedup + truncate-aware"| BQMAIN
    AF -.->|"point-in-time<br/>parity check"| PG
    AF <-->|"metadata & watermarks"| PG
    BQMAIN -.->|"BI queries"| MB
```

---

## Engineering Deep-Dive

### 1. Hand-Written `pgoutput` Binary Protocol Decoder (`cdc/decoder.py`)
Rather than shelling out to `wal2json` (higher CPU/serialization overhead on Postgres) or running Debezium, the streamer consumes PostgreSQL's native **`pgoutput` binary wire protocol (`proto_version=1`)** over `psycopg2`'s `LogicalReplicationConnection`:
- Decodes big-endian signed integers, PostgreSQL epoch (`2000-01-01`) microsecond timestamps, null-terminated UTF-8 strings, and `TupleData` datum categories (`t` text, `n` null, `u` unchanged TOAST).
- Handles `Begin`, `Relation`, `Insert`, `Update` (including `K`/`O` before-images), `Delete`, and `Truncate` messages, resolving column OIDs and primary keys against Postgres system catalogs.
- **Zero-touch `REPLICA IDENTITY FULL` (`docker/postgres/init.sql`)**: A `ddl_command_end` event trigger (`tg__create_table__set_replica_identity_full`) automatically intercepts `CREATE TABLE` statements and applies `REPLICA IDENTITY FULL` to any table lacking a primary key so `UPDATE`/`DELETE` events are never silently lost.

### 2. Crash-Safe, At-Least-Once WAL Checkpointing (`cdc/streamer.py`)
The streamer separates I/O, decoding, and observability across three threads:
- **Streamer thread**: Continuously drains WAL messages from the replication slot into a bounded `Queue`, applying backpressure if downstream disk I/O stalls.
- **Consumer thread**: Decodes transactions into per-table JSONL micro-batches rotated by size (`STREAM_FILEWRITER_MAX_FILE_SIZE_B`), max open age, or idle timeout. Every row carries full provenance metadata (`__m_op`, `__m_ord`, `__m_lsn`, `__m_wal_end`, `__tx_lsn`, `__tx_commit_ts`, `__tx_id`).
- **Monitor thread**: Emits per-second throughput, commit-to-consume replication lag (`DELAY`), active LSN, and open file counts, with Sentry error reporting on thread failure.
- **LSN Commit Invariant**: `cursor.send_feedback(flush_lsn=...)` is issued **only after** `close_all_files()` atomically moves (`os.rename`) closed files from `stream/` into `upload/`. On crash/restart, `stream/` is purged so uncommitted WAL is cleanly replayed from Postgres's replication slot—guaranteeing **at-least-once delivery** with zero data loss.

### 3. Runtime Protobuf Compilation & BigQuery Storage Write API (`cdc/uploader.py`)
- **Concurrency without DDL races**: Files in `upload/` are grouped by `db.schema.table` and uploaded via a `ThreadPoolExecutor`—parallel across tables, strictly serialized per table so BigQuery schema evolution cannot race.
- **Solving the `proto3` default-value trap**: Generates and compiles a per-table `.proto` schema at runtime (`grpc_tools.protoc`) with **every field marked `optional`**. In `proto3`, non-optional fields set to default values (`0`, `false`, `""`) are omitted on the wire and interpreted as `NULL` by BigQuery's Storage Write API; explicit field presence preserves exact source semantics.
- **Cost-enforced ingestion & schema evolution**: Streams chunked `ProtoRows` into the `_default` stream, auto-creating `DAY`-partitioned log tables on `__tx_commit_ts` with `require_partition_filter = True` (blocking accidental full-table scans) and automatically altering BigQuery schemas when additive columns appear in source `Relation` metadata.

### 4. Idempotent, Truncate-Aware Incremental `MERGE` (`airflow/scripts/cdc/merger.py`)
Airflow's `cdc_merger` DAG turns append-only CDC logs into query-ready serving tables:
- **Dynamic PK & schema sync**: Introspects primary keys from Postgres `pg_index`/`pg_attribute`, auto-creates target tables with configured `partition_col` and `cluster_cols` from `cdcdb.public.merger`, and propagates new columns before merging.
- **Deterministic deduplication + `TRUNCATE` handling**: Scans only the incremental `[last_cutoff_ts, cutoff_ts]` partition window, drops any events preceding a `TRUNCATE` (`__m_op = 'T'`), and resolves at-least-once duplicates via:
  ```sql
  QUALIFY ROW_NUMBER() OVER (
      PARTITION BY <pk_cols>
      ORDER BY __tx_commit_ts DESC, __tx_id DESC, __m_ord DESC
  ) = 1
  ```
- **Thread-safe watermark updates**: Runs per-table BigQuery merges in parallel (`ThreadPoolExecutor`) while funneling `last_cutoff_ts` updates through a dedicated serial writer thread/queue to prevent Postgres connection contention.
- **Deterministic backfills**: Supports ISO-8601 UTC `cutoff_ts` overrides via Airflow 3 `Param`.

### 5. Lock-Free Point-in-Time Data Reconciliation (`airflow/scripts/cdc/validator_log.py`)
Validating CDC accuracy on a live, continuously mutating OLTP database usually fails due to in-flight writes. `validate_log` solves this without locking source tables:
1. Executes a single query on Postgres capturing `EXTRACT(EPOCH FROM CURRENT_TIMESTAMP) * 1000000` (`ms`) alongside type-normalized column aggregates (`AVG` across numeric casts, epoch seconds for dates/timestamps, integer casts for booleans, and string/JSON lengths).
2. Waits for the CDC streamer/uploader flush window so all WAL events up to `ms` have landed in BigQuery.
3. Reconstructs the exact point-in-time table state in BigQuery (`__tx_commit_ts <= TIMESTAMP_MICROS(ms)`, post-truncate, latest non-deleted row per PK) and compares aggregates with progressive floating-point rounding precision—failing the Airflow task on drift.

---

## Key Architecture Trade-Offs

| Area | Design Choice | Trade-Off / Rationale |
|---|---|---|
| **CDC Transport** | Native `pgoutput` + local JSONL spool (`stream/` → `upload/`) instead of Debezium/Kafka | Eliminates Kafka/JVM ops and cost for small teams; trades multi-consumer fan-out for simplicity and direct Postgres-to-BQ throughput. |
| **Delivery Semantics** | At-least-once WAL checkpointing + idempotent `MERGE` deduplication | Simpler and more resilient than distributed exactly-once; crash recovery is a clean slot replay with deterministic `QUALIFY` dedup downstream. |
| **BQ Ingestion** | Storage Write API (`_default` stream) + runtime `proto3` with `optional` fields | Lower latency and cost than legacy streaming inserts; preserves raw change history for replay, audit, and point-in-time validation. |
| **Cost Guardrails** | `DAY` partitioning on `__tx_commit_ts` with `require_partition_filter = True` | Forces incremental watermark queries and prevents runaway ad-hoc scans over append-only CDC logs. |
| **Credential Hygiene** | Repo-scoped Application Default Credentials (`.config/gcloud` via `make gcloud-setup`) | Eliminates long-lived static service account JSON keys on disk or in containers. |

---

## Supporting Stack

- **OLTP Load Simulator (`producer/`)**: Multiprocessing Python workload generator (`user`, `loan`, `repayment` inserts, updates, soft/hard deletes, loan pay-offs) with tunable `--rate`, `--workers`, and `--batch-size` for stress-testing CDC lag and throughput.
- **Batch Ingestion (`airflow/dags/gsheet_to_bq.py`)**: Hourly Airflow 3 DAG (using `airflow.sdk` + custom GCS/BigQuery/Google Sheets hooks and operators) extracting Google Sheets to GCS, transforming in Python, and loading partitioned/clustered tables into `datalake.*`.
- **BI Layer (`metabase`)**: Self-hosted Metabase (`v0.65.9.2`) backed by Postgres, ready to query BigQuery serving tables.

---

## Quickstart

### Prerequisites
- Docker & Docker Compose
- `gcloud` CLI (authenticated to a GCP project with BigQuery & Cloud Storage enabled)
- `uv` (only if running Python services outside Docker)

### Run the full stack locally

```sh
# 1. One-time repo-scoped GCP ADC login (stored in ./.config/gcloud, never touches ~/.config/gcloud)
make gcloud-setup

# 2. Optional: customize GCP project, region, ports, or producer rate
cp .env.example .env

# 3. Build and start all services (postgres, producer, cdc-streamer, cdc-uploader, airflow, metabase)
make up
```

Services once running:
- **Airflow 3 UI**: `http://localhost:8080` (`SimpleAuthManager`, all-admins enabled locally)
- **Metabase UI**: `http://localhost:3000`
- **PostgreSQL 17**: `localhost:5432`

### Run individual components with `uv`

Each Python component is isolated (Python 3.14, managed with `uv`):

```sh
cd producer && uv sync --frozen && uv run python producer.py --rate 10 --workers 2
cd cdc      && uv sync --frozen && uv run python streamer.py   # or uploader.py
cd airflow  && uv sync --frozen && PYTHONPATH=. uv run airflow standalone
```

---

## Repository Structure

```text
.
├── cdc/               # Custom Postgres pgoutput CDC engine (decoder, streamer, uploader, WIP streaming merger)
├── airflow/           # Airflow 3.4.0 DAGs (cdc_merger, gsheet_to_bq), reconciliation validator, custom hooks/operators
├── producer/          # Multiprocessing OLTP load simulator (user, loan, repayment)
├── docker/postgres/   # Bootstrap SQL: roles, DBs, publications/slots, REPLICA IDENTITY FULL event trigger
├── metabase/          # Metabase SQL helpers & notes
├── scripts/           # Repo-scoped GCP ADC setup script
├── docker-compose.yaml
└── Makefile
```

---

## Roadmap

- **Streaming Merger (`cdc/merger.py`)**: Complete the standalone event-driven merger (migration tracking already scaffolded in `cdc/migrations/`) as a lower-latency alternative to the daily Airflow batch merger.
- **Multi-Database CDC in Compose**: Wire Metabase's pre-provisioned publication/slot (`repl_metabase`) into `docker-compose.yaml` alongside `dummydb`.
- **Analytics Engineering Layer**: Add a `dbt` project (Bronze → Silver → Gold) on top of the merged BigQuery serving tables.
- **Automated Test Suite**: Add unit tests for `pgoutput` binary decoding and integration tests for crash-recovery and schema-evolution paths.
