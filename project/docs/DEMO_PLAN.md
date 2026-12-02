# Demo Plan (≈ 12 minutes)

Audience: course instructor. Goal: show every requirement R1–R10 working on real data, with the
evidence, in the order the data flows. All commands run from `project/` with the venv active.

| # | Min | Requirement | Show | Command / artefact |
|---|---|---|---|---|
| 1 | 1 | Context | Stakeholder (bank fraud operations analyst), complaints ≠ confirmed fraud, Kafka removed per instructor feedback | `README.md`, `docs/ARCHITECTURE.md` diagram |
| 2 | 1 | R1 | Live API, CC0 licence, exact totals, cursor paging; spec vs. live discrepancies | `docs/API_RESEARCH.md` (re-verification table) |
| 3 | 1.5 | R2 | Small live extraction (3 pages) and its manifest; tests for 429/5xx/timeouts | `cfpb-pipeline extract --since 2026-11-20 --until 2026-11-20 --page-size 100`, open `manifest.json` |
| 4 | 1.5 | R3 | Idempotent load: reload the full snapshot → 0 inserted / 0 updated; control table | `cfpb-pipeline load --reprocess` (newest successful run again → `inserted=0 updated=0`) + `cfpb-pipeline stats` |
| 5 | 1 | R4 | Quality gate: 10 checks PASS; a corrupted value → exit 1 and rollback | `cfpb-pipeline quality`; test `test_e_invalid_snapshot_is_rolled_back` |
| 6 | 1 | R7 | Versioned Parquet + CURRENT pointer; partition pruning `Scanning Files: 1/12` | `data/parquet/complaints/`, `docs/QUERY_RESULTS.md` (EXPLAIN) |
| 7 | 1 | R8 | Star schema and 18 model tests | `cfpb-pipeline build-models` |
| 8 | 1.5 | R9 | Q1–Q3 on real data + EXPLAIN of Q3 | `cfpb-pipeline query 01`, `query 02`, `query 03`, `query 03 --explain --analyze` |
| 9 | 1.5 | R6 | Airflow UI: the 9-task DAG, a green run on real data, the failed scenario runs with retries and upstream_failed | `docker compose up -d` in `orchestration/`, http://localhost:8080 |
| 10 | 0.5 | R5 | GitHub Actions workflow and (after the first push) its run | `.github/workflows/ci.yml`, Actions tab |
| 11 | 0.5 | R10 | Retention dry run with protected snapshots; privacy decisions; AI disclosure | `cfpb-pipeline retention`, `docs/DATA_DICTIONARY.md`, README |

## Before the demo
1. `cd project/orchestration && docker compose up -d` (≈ 1.5 min to healthy); keep the DAG **paused**
   so no scheduled full extraction starts during the demo; trigger runs manually with
   `{"extract_mode": "reuse"}` for a fast (≈ 20 s) end-to-end run.
2. Check `cfpb-pipeline stats` and `cfpb-pipeline quality` pass on the real database.
3. Have the evidence files open: `docs/QUERY_RESULTS.md`, `docs/PROJECT_STATUS.md`.

## Fallbacks
* No internet: skip step 3 (live extraction); everything else uses the local raw zone and database.
* Docker problem: show the recorded DAG run results in `docs/PROJECT_STATUS.md` (Sprint 4 section)
  and run the same steps with the CLI.
