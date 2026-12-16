---
title: CDC Streamer Performance Improvements
status: active
started: 2026-12-16
repos: [xzdemo]
links: []
---
# CDC Streamer Performance Improvements

## Goal
Cut CPU, memory, I/O, and latency overhead in `LogicalReplicationStreamer` (`cdc/streamer.py`) and `Decoder` (`cdc/decoder.py`) without breaking `cdc/uploader.py`.

## Decisions
- 2026-12-16: Cache `__tb` dict on `PgTable.tb_dict_cache` in `Decoder.decode_relation()` instead of changing JSONL schema format. Why: zero change needed in `cdc/uploader.py` while stopping per-row dict/list rebuilds.
- 2026-12-16: Use `orjson==3.13.0` with binary `'wb'` writes in `streamer.py`, remove `json_serializer` from `decoder.py`. Why: faster serialization + native `datetime`/`EnumOp` support, writes identical UTF-8 JSONL so `uploader.py` keeps reading with `json.loads`.
- 2026-12-16: Keep `STREAM_CONSUMER_POLL_INTERVAL_S` as timeout in blocking `q.get(timeout=...)`. Why: immediate wakeup on message arrival while keeping parameterized idle-close check.

## Findings
- `write_to_file()` previously rebuilt `__tb` dict, ran `os.path.exists` + two `strftime()` calls per row, and double-counted first line size (`size=data_size` then `+= data_size`). Source: `cdc/streamer.py`. Verified.
- `orjson.dumps()` + `'wb'` output parses 100% identically via stdlib `json.loads()` and `uploader.py` `read_file_last_line()` + `PgTable(**...)` + `datetime.fromisoformat()`. Source: local Python 3.14 verification run. Verified.
- Blocking `q.get(timeout=2)` woke in 0.07 ms on `q.put()`. Source: local Python 3.14 verification run. Verified.

## Open questions
- Whether to proceed with Phase 2/3 optimizations (`Decoder` `struct.unpack_from` hot path, precomputed column converters, `slots=True`, larger file buffer / `STREAM_FILEWRITER_MAX_FILE_SIZE_B`, queue batching, moving `send_feedback()` to streamer thread).

## Next steps
- User review Phase 2/3 items from initial performance analysis.

## Log
### 2026-12-16
- Completed Phase 1 (1a-1d): added `orjson==3.13.0` to `cdc/pyproject.toml` + `cdc/uv.lock`, cached `tb_dict_cache` on `PgTable` in `cdc/data.py` & `cdc/decoder.py`, switched `cdc/streamer.py` to `orjson` binary writes with lazy file-open path construction and blocking `q.get(timeout=...)`. Verified with Python 3.14 script and `uv sync --frozen`.
