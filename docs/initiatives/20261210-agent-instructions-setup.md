---
title: Agent instructions setup (AGENTS.md + shared skills)
status: active
started: 2026-12-10
repos: [demo]
links: []
---
# Agent instructions setup (AGENTS.md + shared skills)

## Goal
One source of agent instructions and skills for all coding agents (Claude Code, Gemini CLI, Antigravity). Tool-specific paths = symlinks to shared source.

## Decisions
- 2026-12-10: `AGENTS.md` = single source of repo instructions. `CLAUDE.md` and `GEMINI.md` = relative symlinks to `AGENTS.md`. Why: one file to edit, every agent read same content.
- 2026-12-10: `AGENTS.md` header agent-neutral, say edit `AGENTS.md` only. Why: file now shared by several agents.
- 2026-12-10: skills to live in `.agents/skills/`. Tool skill folders to symlink there later. Why: same single-source rule as instructions.

## Findings
- `cdc/config.py` `Settings` has `MERGER_BQ_PROJECT_ID` required (no default). `ansible/roles/cdc/templates/.env.j2` not set it. All three CDC services share `Settings`, so streamer and uploader likely fail at startup on next deploy. Source: `cdc/config.py`, `ansible/roles/cdc/templates/.env.j2`. Assumption (read from code, not run).
- `cdc/.env.template` name streamer tuning keys `STREAMER_*`. `cdc/config.py` read `STREAM_*`. Template keys ignored. Source: both files. Verified.
- `ansible/README.md` deploy command pass `secrets_file`. `ansible/play.yaml` and GHA workflows use `secret_file`. Source: those files. Verified.
- Two merger designs: `cdc/merger.py` (WIP, `merge()` end in `pass`, table `cdc.merge_table`) vs Airflow `airflow/scripts/cdc/merger.py` (separate `cdc` DB, `public.merger`). GHA not build `Dockerfile.merger`. Source: those files, `.github/workflows/build-and-deploy-cdc.yaml`. Verified.

## Open questions
- Antigravity skills folder path not verified. Check Antigravity docs before symlink.

## Next steps
- Create `.agents/skills/`. Symlink `.claude/skills` to `../.agents/skills`.
- Symlink Antigravity skills folder to `.agents/skills` once path verified.
- Fix `MERGER_BQ_PROJECT_ID` gap: add default or add key to `.env.j2`.

## Log
### 2026-12-10
- Ran `/init`. Wrote repo guide as `CLAUDE.md`.
- Renamed `CLAUDE.md` to `AGENTS.md`. Created `CLAUDE.md` and `GEMINI.md` symlinks. Made header agent-neutral.
- Nothing committed.
