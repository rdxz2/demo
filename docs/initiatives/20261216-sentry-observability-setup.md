---
title: Sentry observability setup
status: done
started: 2026-12-16
repos: [xzdemo]
links: [https://rdxz2.sentry.io/settings/projects/xzdemo/]
---
# Sentry observability setup

## Goal
Instrument `cdc/`, `producer/`, and `airflow/` with Sentry errors, tracing, and logs under org `rdxz2`.

## Decisions
- 2026-12-16: Single shared Python project `rdxz2/xzdemo` with `service` tag (`cdc-streamer`, `cdc-uploader`, `cdc-merger`, `producer`) plus Airflow built-in task tags. Why: user chose shared project over per-service projects for portfolio repo.
- 2026-12-16: Use `LoguruIntegration(level=INFO, breadcrumb_level=INFO, event_level=ERROR)` in `cdc/` and `producer/`. Why: `sentry-sdk` 3.x does not create error events from logs by default; `event_level=ERROR` captures `logger.error`/`logger.exception` while sending INFO+ to Sentry Logs + breadcrumbs.
- 2026-12-16: Call `init_sentry()` after `logger.remove()` / `logger.add()` in `producer.py` (main and worker processes). Why: `logger.remove()` wipes Loguru sinks added by earlier `sentry_sdk.init()`.
- 2026-12-16: Sample traces at `1.0` when `SENTRY_ENVIRONMENT != 'production'`, `0.1` in production; Airflow uses `AIRFLOW__SENTRY__TRACES_SAMPLE_RATE` (default `1.0`). Why: full visibility locally, safe prod default.
- 2026-12-16: Local/portfolio project only; no prod deploy wired now. Why: user confirmed no production deployment needed yet.
- 2026-12-16: Removed all error reporting via Discord (`send_message` calls in `cdc/streamer.py`, `cdc/uploader.py`, `cdc/merger.py`). Kept `common.send_message` + `DISCORD_WEBHOOK_URL` for non-error messages only. Why: user wants Sentry for errors, Discord for non-error messages only.

## Findings
- `sentry-sdk==3.1.0` compatible with Airflow 3.4.0 (`apache-airflow[sentry]==3.4.0`); `sentry_sdk.integrations.logging.ignore_logger` still exists and Airflow `conf.getsection('sentry')` parses `traces_sample_rate` as float. Source: `airflow/sdk/execution_time/sentry/configured.py`, `uv run python` check. Verified.
- `sentry-sdk` 3.1.0 removed `start_transaction` and `op` kwarg on `start_span`; use `sentry_sdk.start_span(name=...)`. Source: `producer.py` runtime check. Verified.

## Open questions
None.

## Next steps
- Optional: enable Sentry Cron Monitoring for Airflow DAGs (`cdc_merger`, `gsheet_to_bq`).
- Optional: add Profiling (`profile_session_sample_rate`) or CI release tracking (`SENTRY_RELEASE`).

## Log
### 2026-12-16
- Installed Sentry CLI, authenticated to `rdxz2`, created project `rdxz2/xzdemo`.
- Added `sentry-sdk==3.1.0` to `cdc/` and `producer/`, `apache-airflow[sentry]==3.4.0` to `airflow/`.
- Instrumented `cdc/config.py`, `cdc/common.py`, `cdc/streamer.py`, `cdc/uploader.py`, `cdc/merger.py`, `producer/producer.py`, `docker-compose.yaml`, `.env.example`, and local `.env`.
- Verified real `RuntimeError` from `producer.py` arrived as `XZDEMO-3` with readable Python stack trace; removed temporary trigger and resolved test issues (`XZDEMO-1`, `XZDEMO-2`, `XZDEMO-3`).
- Removed Discord error reporting from `cdc/streamer.py`, `cdc/uploader.py`, and `cdc/merger.py`; updated `.env.example`, `AGENTS.md`, and `README.md`.
