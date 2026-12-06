# Project Status

_Last updated: 2026-12-06_

## Current stage
**Sprint 4 (Airflow, CI, analytical SQL) — implemented and verified locally.** The Airflow DAG ran
successfully on the real data (including one full API extraction) and failed correctly in four
deliberate failure scenarios. The three queries and EXPLAIN were run on the real 234,917 complaints.
The GitHub Actions workflow is **verified on GitHub**: run 46897012469 on commit `34517b7`, both
jobs successful. Raw-data retention: three real runs were compressed and verified as restorable
(2026-12-02/03); no expired data has been deleted. R10 is still in progress (see below).

## Pre-release audit (2026-12-02)
Audit before the first push (no commit or push made). Results:

* **Git:** staged diff = only the two proposal deletions; proposal files present locally, untracked
  and ignored (`project/.gitignore: docs/proposal/`); `lab01/`, `lab02/` unchanged; 84 new files
  to add (`.github/workflows/ci.yml` + 83 under `project/`); no `.env`, DuckDB, raw, Parquet or log file among them.
* **Security:** no secrets or credentials in any new file (the API needs no key; the Airflow admin
  password is generated inside the container); CI sample has `zip_code`/`tags` nulled and no
  narratives; evidence files contain no local user paths; workflow permissions `contents: read`.
* **Defect fixed — cwd-dependent paths (`config.py`):** relative `CFPB_DATA_DIR` / `CFPB_DB_PATH` /
  `CFPB_RAW_DIR` values (as written in `.env.example`) were resolved against the current
  directory, so running the CLI from the repository root wrote the database and Parquet outside
  `project/`, where they are not git-ignored. They now resolve against `project/` (decision D29).
  `.env.example` also had an inline comment that would have become part of the `CFPB_RAW_DIR`
  value. Regression tests: `tests/test_config.py` (4 tests; 3 fail on the old code).
* **Fixed — retention header:** the dry-run header listed only the run protected by the DuckDB
  load; it now lists every protected run (also the newest full snapshot). Regression assertion
  in `test_cli_retention_defaults_to_dry_run`.
* **Docs:** README sample instructions now use a separate database when real data exist; the
  compose comment about `.env` was corrected; test count 112.
* **Clean installation** (fresh copy of the 84 files + tracked files, fresh `py -3.12` venv, README
  commands in order): `pip check` OK, `112 passed`, sample: validate-manifest, db-init, load (205),
  reload, `load --since`, quality 10/10, export (205 rows, 12 partitions), build-models 18/18,
  layered 1/1 + 17/17, queries 01–03, EXPLAIN ANALYZE, analytics 11/11, retention dry runs — all exit 0.
* **Airflow:** DAG imports with no errors, 9 tasks in a linear chain, `0 18 * * *`, catchup False,
  max_active_runs 1, retries as designed, 5/5 DAG tests in the container; **DAG left paused**, no
  new run triggered.
* **Retention:** dry run only on the real raw zone: 5 runs, 0 changes; protected
  `20261202T085039Z` (newest full) and `20261202T085659Z` (latest load); simulated 2026-12-20:
  3 older runs would lose their pages (157.4 MB), both protected runs kept. No `.gz` file, no
  retention log: nothing was compressed or deleted.

## Instructor feedback on the proposal (authoritative)
> "1. Ingestion: Kafka is not required. Your project must work from start to finish without it.
> You can add it later as an extra."

Applied: Kafka is removed from the mandatory architecture (decision D10). No Kafka code, service
or dependency exists in the project.

## Requirement matrix (R1–R10)
Status scale: Not started → In progress → Implemented → Tested → Demonstrated.

| Req | Implementation | Evidence | Status |
|---|---|---|---|
| R1 | CFPB Consumer Complaint Database REST API | Live requests 2026-11-10 and 2026-12-01 (`API_RESEARCH.md`); 3 full-scope extractions | **Demonstrated** |
| R2 | `api_client.py`, `extraction.py`: cursor paging, timeouts, backoff, Retry-After, atomic raw files, manifest | Full snapshots `20261201T205722Z` and `20261202T085039Z` (234,917/234,917, 235 pages each); 30 unit tests | **Demonstrated** |
| R3 | Full snapshot + SHA-256 content hash + upsert + `ops.snapshot_runs`, one transaction per load | Tests A–F; real reloads 0 inserted / 0 updated; DAG reruns skipped/unchanged | **Demonstrated** |
| R4 | 10 quality checks (staging gate + core) + reconciliation, exit 1 | Real data 10/10; DAG `test_quality_fail` stopped at load_duckdb with rollback | **Demonstrated** |
| R5 | `.github/workflows/ci.yml`: pinned install, 112 offline tests, pipeline + quality on the committed sample, Airflow DAG job | GitHub Actions run 46897012469 on commit `34517b7` (2026-12-02): `pipeline` job success (112 tests passed, sample pipeline, quality 10/10, models 1/1 + 17/17, analytics 11/11, corrupted data → exit 1) and `airflow-dag` job success (5 DAG tests passed); also local rehearsal `scripts/ci_local.sh` | **Demonstrated / Verified on GitHub** |
| R6 | Airflow 3.4.0 DAG `cfpb_complaint_pipeline` (9 tasks), Docker Compose | 5 successful runs (2 with new API extractions), 5 failure runs (extract, quality, export ×2, models) with retries and upstream_failed | **Demonstrated** |
| R7 | Versioned month-partitioned Parquet + CURRENT pointer | 234,917 rows / 12 partitions validated; pruning `Scanning Files: 1/12` | **Demonstrated** |
| R8 | `sql/staging` → `sql/marts` star schema, 18 SQL model tests | Real data 18/18 (1 staging + 17 marts); deterministic rebuilds | **Demonstrated** |
| R9 | `queries/01–03_*.sql`, `cfpb-pipeline query`, `validate-analytics` | Real outputs + EXPLAIN ANALYZE in `QUERY_RESULTS.md`; 11/11 reconciliation checks | **Demonstrated** |
| R10 | Minimisation, no secrets, logs, error handling, README + AI disclosure, retention utility, read-only integrity monitoring | Retention, integrity and DAG tests (see "Policy change D31"); real compression of 3 runs (253 pages), all verified as restorable; `check-raw` verified all 489 pages of the raw zone and of the D: backup and the 253 pages of each restore copy on 2026-12-06 | **Demonstrated** (the 14-day redaction was withdrawn by D31; the raw zone's fate after the evaluation is an open decision) |

## Retention on real data (2026-12-02/03, commit `fe1ef22`)
Command, once per run: `cfpb-pipeline retention --execute --run-id RUN_ID` (exit 0 each time).

| Run | Executed (UTC) | Pages | Original bytes | Compressed bytes |
|---|---|---|---|---|
| `20261201T205708Z` | 2026-12-02 20:57:56 | 3 | 161,695 | 18,135 |
| `20261201T205722Z` | 2026-12-02 20:58:21 | 235 | 148,368,929 | 13,134,620 |
| `20261201T235716Z` | 2026-12-03 11:17:00 | 15 | 8,859,213 | 798,500 |
| Total | | 253 | 157,389,837 | 13,951,255 (11.3× smaller) |

* **Compression and restoration:** all 253 archives decompress to the manifest SHA-256 and size and are
  byte-identical to the backup. `retention --restore` was run on a scratch copy of the three runs; the
  result is identical to the backup. The verified `.json` originals were replaced by `.json.gz`, as
  designed.
* **Unchanged:** 5/5 manifests, the DuckDB file, 27/27 files under `data/parquet`, and the protected runs
  `20261202T085039Z` and `20261202T085659Z`. All 489 pages of the raw zone are recoverable.
* **Backup:** a full copy from before the compression (494 files) is on a separate physical disk.
* **Dry run afterwards:** 5 runs inspected, 0 would change.

**Deletion was removed (D30).** No command can delete a raw run any more. The deletion phase was never run on
real data.

**Redaction of `zip_code` and `tags` (D30): withdrawn on 2026-12-06 (D31), never run on real data.** It had
only been rehearsed on isolated copies. The real raw zone, the D: backup and the restore copies were never
redacted, so nothing had to be restored.

## Daily ingestion reactivated (2026-12-06)
`cfpb_complaint_pipeline` was unpaused at 2026-12-06 18:00:55 UTC. One DagRun,
`scheduled__2026-12-06T18:00:00+00:00`, ran from 18:00:58 to 18:14:40 UTC: **success**, all 9 tasks.

| Step | Result |
|---|---|
| `extract_snapshot`, attempt 1 | raw run `20261206T180101Z` **failed** at page 55: a read timeout, then HTTP 503 five times from the CFPB API (6 attempts). Its manifest says `failed` with the error; its 54 pages are kept and never loaded |
| `extract_snapshot`, attempt 2 (Airflow task retry) | raw run `20261206T180622Z` **success**: full snapshot 2025-12-01..2026-12-05, 240 pages, 239,888 records = 239,888 reported by the API (`count_match`), 241 requests (1 retried), 151.5 MB, 454 s |
| `load_duckdb` | staged 239,888 → inserted 5,076, updated 2,180, unchanged 232,632, absent from snapshot 105 (kept, D18); `core.complaints` 234,917 → **239,993** rows, all distinct; newest `date_received` 2026-12-05 22:58:02 |
| quality, export, staging, marts, analytics, retention dry run | success; Parquet `20261206T181420513828Z-204f43654fc4`: 239,993 rows, 13 month partitions, same schema |

* The export kept two Parquet versions and removed the oldest (`20261202T001818505757Z-…`), as designed
  (D22). It and the database as they were before the run are in
  `D:\aie335-raw-backup\pre-reactivation-20261206\` (28 files, SHA-256 verified after the run).
* The 1,499 earlier files of the raw zone, the D: backup and the restore copies are unchanged (SHA-256).
* `check-raw --require-copies` after the run: OK, 783 pages of the raw zone verified; the new run is not yet
  in the D: backup (a note, not an error). Next run: 2026-12-07 18:00 UTC.

## Policy change D31 (2026-12-06): 14-day redaction withdrawn
Decided by the project owner so that daily ingestion can resume; see `TECHNICAL_DECISIONS.md` D31. It
departs from the proposal's requirement N4 (14 days for `zip_code`/`tags` in the raw zone).

| Area | Before (D30) | Now (D31) |
|---|---|---|
| CLI | `redact` (dry run / `--execute`) | removed; new read-only `check-raw` |
| `cfpb_raw_maintenance` | `redact_expired` → `compress_raw`, parameter `execute` (default false) | `check_raw` and `retention_report`, independent, no parameters, read only |
| Compression | only after redaction | successful unprotected runs older than 1 day, only by hand (`retention --execute`) |
| Windows task | `redact` (dry run), daily 12:00 | `check-raw --require-copies` with `pythonw` (no console window, real exit code), daily 12:00 |
| Raw data | — | unchanged: all 1,527 baseline files (raw zone, D: backup, restore copies, DuckDB, Parquet) match their SHA-256 of 2026-12-04 |

Open decision: what happens to the raw zone and its copies after the evaluation.

## Sprint 4 — what was done (2026-12-02)

### Files created / modified
| File | Change |
|---|---|
| `../.github/workflows/ci.yml` (repo root) | New: CI (jobs `pipeline`, `airflow-dag`) |
| `requirements/pipeline.txt`, `requirements/ci.txt` | New: exact locks (runtime; runtime + test tools) |
| `data/samples/cfpb/…` (3 pages + manifest, 140 KB) | New: committed CI sample, 205 real complaints, zip/tags nulled |
| `scripts/make_sample.py`, `scripts/ci_local.sh`, `scripts/explain_evidence.py` | New |
| `orchestration/Dockerfile`, `orchestration/docker-compose.yml` | New: Airflow 3.4.0 standalone + pipeline venv |
| `orchestration/dags/cfpb_pipeline_dag.py` | New: the DAG |
| `orchestration/scripts/prepare_failure_sandboxes.py` | New: sandboxes for failure scenarios |
| `orchestration/tests/test_dag_airflow.py` | New: 5 DAG tests (need Airflow) |
| `queries/01_…sql`, `02_…sql`, `03_…sql` | New: the three analytical queries |
| `src/cfpb_pipeline/serving.py` | New: query runner, EXPLAIN, reconciliation |
| `src/cfpb_pipeline/cli.py` | `validate-manifest`, `query`, `validate-analytics`, `build-models --layer/--sql-dir`, `retention --json`; UTF-8 console; clean `OSError` handling |
| `src/cfpb_pipeline/models.py` | Layered builds (staging / marts); stale-export fingerprint pre-check |
| `src/cfpb_pipeline/retention.py` | File-integrity inspection (missing / corrupt / stray files), JSON summary |
| `src/cfpb_pipeline/config.py` | `CFPB_RAW_DIR` override |
| `tests/conftest.py` | Autouse: network blocked; hermetic `CFPB_*` env |
| `tests/test_sample_pipeline.py`, `tests/test_dag_static.py` | New: 6 + 5 tests; 3 tests added to `test_parquet_and_models.py` |
| `docs/QUERY_RESULTS.md`, `docs/DEMO_PLAN.md`, `docs/evidence/query_outputs_20261202.txt`, `docs/evidence/explain_q3_and_parquet_20261202.txt` | New |
| `README.md`, `docs/ARCHITECTURE.md`, `docs/TECHNICAL_DECISIONS.md` (D25–D28), this file | Updated |

### Airflow DAG runs (real container, `airflow standalone`, LocalExecutor)
| Run | Conf | Result | Tasks |
|---|---|---|---|
| `scheduled__2026-12-01T18:00:00+00:00` | default (`api`) | **success**, 6 min 23 s | 9/9 success: new full extraction `20261202T085039Z` 234,917/234,917 in 235 pages (148.4 MB); load 0 inserted / 0 updated / 234,917 unchanged; quality pass; export skipped (unchanged); staging 1/1, marts 17/17; analytics 11/11; retention dry run 4 runs inspected, 0 to compress/delete, invalid {} |
| `manual_api_since_20261128` | `api`, since 2026-11-28 | **success**, 17 s | 9/9: backfill run `20261202T085659Z` (174 complaints), 0/0/174 |
| `rerun_reuse_real_1`, `rerun_reuse_real_2` | `reuse` | **success** | 9/9 each; load skipped (already loaded), export skipped → no duplicates |
| `test_sample_ok` | sandbox, sample | **success** | 9/9 |
| `test_extract_fail` | sandbox, API URL `http://127.0.0.1:9/` | **failed** | extract_snapshot failed after **3 attempts** (08:59:07, 09:01:00, 09:04:29 — exponential retry delay); 8 downstream `upstream_failed` |
| `test_quality_fail` | sandbox, one `timely = "Maybe"` | **failed** | load_duckdb failed (quality gate `accepted_values`, rolled back) after 2 attempts; 6 downstream `upstream_failed` |
| `test_export_fail`, `test_export_fail_2` | sandbox, a file blocks `parquet/complaints/versions` | **failed** | export_parquet failed after 2 attempts; 4 downstream `upstream_failed`. First run showed a Python traceback → fixed (D28); second run: `pipeline failed (filesystem): FileExistsError …` |
| `test_models_fail` | sandbox, fact SQL with a broken company join | **failed** | build_marts failed (`06_fk_company_key_resolves: 205`), rolled back, after 2 attempts; validate_analytics, retention `upstream_failed` |

Note: unpausing the DAG immediately scheduled the latest daily interval, so one unplanned **full
API extraction** ran (235 requests, the same politeness limits as the CLI). It produced the second
full snapshot `20261202T085039Z`. Failure scenarios ran in `/tmp/cfpb_sandboxes` inside the
container, never against the real raw zone or database.

### CI
* Local rehearsal (`bash project/scripts/ci_local.sh <dir>`): clean copy of the files Git would ship
  (77 files; 0 DuckDB / raw / Parquet files), fresh venv from `requirements/ci.txt`, `pip check` OK,
  `108 passed`, sample pipeline: load 205 inserted, quality 10/10, staging 1/1, marts 17/17,
  analytics 11/11, reload `inserted=0 updated=0`, export `skipped`, corrupted value → `quality`
  exit code 1, retention dry run → `LOCAL CI REHEARSAL PASSED`.
* Airflow job equivalent: `orchestration/tests` in the Airflow 3.4.0 container → `5 passed`.
* **First GitHub push (commit `933b935`, 2026-12-02):** the `ci` workflow run 46888365965 was
  **rejected before any job started** ("workflow file issue"): the `pipeline` job used
  `${{ runner.temp }}` in its job-level `env`, where GitHub does not allow the `runner` context.
  The local rehearsal could not catch this. Fix: the two paths are set from `$RUNNER_TEMP` in a
  step; `scripts/ci_local.sh` now validates every workflow with `actionlint` first (and fails if
  `actionlint` is missing).
* **Second run (commit `a9d6145`, run 46892702803):** workflow accepted; `pipeline` job success;
  `airflow-dag` job failed (`no such table: dag`): the DAG test fixture used `DagBag.get_dag()`,
  which in Airflow 3.4 queries the metadata DB that the CI runner does not have. Fix: the fixture
  uses the parsed `bag.dags` (5 passed with an empty and with the container's metadata DB).
* **Verified on GitHub (commit `34517b7`, run 46897012469,
  https://github.com/denizefekaracakaya/aie335/actions/runs/46897012469):** workflow accepted,
  both jobs started and succeeded — `pipeline`: 112 passed, quality 10/10, staging 1/1, marts
  17/17, analytics 11/11, corrupted value → `quality` exit code 1, retention dry run;
  `airflow-dag`: 5 passed. The `lab05` workflow on the same commit also succeeded.

### Analytical queries (real data) — see `docs/QUERY_RESULTS.md`
Q1 84 rows, Q2 20 rows, Q3 17 rows; `validate-analytics` 11/11. EXPLAIN ANALYZE of Q3: sequential
scans of `fact_complaint` (234,917 rows, 8 columns) and `dim_product_issue` (384), hash join with a
dynamic min/max filter, output 234,917 rows (no inflation), one HASH_GROUP_BY for all grouping
sets, 0.053 s. Parquet: `File Filters: received_month = '2026-10'`, `Scanning Files: 1/12`.

### Tests
| Suite | Where | Result |
|---|---|---|
| Main suite (`tests/`) | host venv and clean-copy rehearsal | **108 passed, 0 failed** (112 after the pre-release audit, see below) |
| — of which unit tests | `test_api_client` 15, `test_extraction` 15, `test_quality_and_hash` 18, `test_retention` 10, `test_dag_static` 5 | 63 |
| — of which integration tests (real DuckDB / files / CLI end-to-end on fixtures or the committed sample) | `test_loading` 23, `test_parquet_and_models` 16, `test_sample_pipeline` 6 | 45 |
| Airflow DAG tests (`orchestration/tests`) | Airflow 3.4.0 container | **5 passed** |
| End-to-end on the real data | Airflow DAG runs above | 4 successful runs on real data + 1 on the sample |

### Retention (dry run only)
`cfpb-pipeline retention` on 2026-12-02 09:14 UTC: 5 runs inspected, 0 would change; protected:
`20261202T085039Z` (newest full snapshot) and `20261202T085659Z` (latest load). The raw zone holds
294 MB; no `.gz` file and no retention log exist, i.e. nothing was compressed or deleted.

## Sprint 3 — what was done (2026-12-02)

### Files created / modified (all inside `project/`)
| File | Change |
|---|---|
| `src/cfpb_pipeline/parquet.py` | New: versioned month-partitioned export, validation, manifest, CURRENT pointer |
| `src/cfpb_pipeline/models.py` | New: transactional SQL model runner + model tests |
| `src/cfpb_pipeline/retention.py` | New: retention plan / execute / restore |
| `src/cfpb_pipeline/cli.py` | Added `export`, `build-models`, `retention` |
| `src/cfpb_pipeline/snapshot.py` | Loader explains how to restore a compressed run |
| `sql/staging/stg_complaints.sql` | New |
| `sql/marts/{ref_fraud_indicator_rules,dim_date,dim_company,dim_product_issue,dim_geography,fact_complaint}.sql` | New |
| `sql/tests/01…18_*.sql` | New: 18 SQL model tests |
| `tests/test_parquet_and_models.py`, `tests/test_retention.py` | New: 23 tests |
| `docs/*.md`, `README.md` | Updated |

### Real-data execution
```
cfpb-pipeline export        -> published 20261202T001818505757Z-eb0a96bebd90, 234,917 records, 12 partitions, 1.5 s
cfpb-pipeline export        -> skipped ("core.complaints unchanged since export ...")
cfpb-pipeline build-models  -> 7 models, 18/18 model tests passed, 1.6 s
  staging.stg_complaints 234917 | ref_fraud_indicator_rules 7 | dim_date 365 | dim_company 916
  dim_product_issue 384 | dim_geography 60 | fact_complaint 234917
build-models again          -> all 6 tables byte-identical (sha256 over ordered rows): "REBUILD IDENTICAL"
clean database (new file): db-init -> load (234,917 inserted) -> quality 10/10 -> export (skipped,
  same content) -> build-models 18/18 -> all tables identical to production: "CLEAN-DB BUILD IDENTICAL"
interrupted export (simulated crash after 5 of 12 partitions, real data):
  CURRENT still 20261202T001818505757Z-eb0a96bebd90, published files unchanged: True,
  readers still see (234917, 234917); recovery export removed the _tmp folder and published
  20261202T001944983665Z-eb0a96bebd90; 12/12 files byte-identical to the previous export
```

Partitions (records / bytes): 2025-12 19,339 / 1,002,440 · 2026-01 21,556 / 1,111,545 ·
2026-02 17,224 / 892,837 · 2026-03 20,007 / 1,033,027 · 2026-04 19,820 / 1,024,556 ·
2026-05 18,839 / 973,716 · 2026-06 18,713 / 969,189 · 2026-07 20,246 / 1,047,650 ·
2026-08 20,249 / 1,046,582 · 2026-09 20,919 / 1,083,983 · 2026-10 23,425 / 1,209,128 ·
2026-11 14,580 / 760,642. Total 12,155,295 bytes.

Fraud indicator on the real fact table: Other / not fraud-related 172,948; Purchase dispute
26,018; Unauthorized transaction 24,056; Fraud or scam 11,479; Identity theft or account
security 416. Geography: South 95,219; West 58,380; Northeast 43,601; Midwest 33,894; Not
provided 3,078; Territory 605; Military 140.

### Model tests (`sql/tests`, run inside every build) — 18/18 pass on the real data
fact grain unique · fact ↔ staging reconciliation (both directions) · staging ↔ core (ids and
content hashes; detects a stale export) · 5 foreign keys resolve and are non-NULL · 4 dimensions:
surrogate and business keys unique · joining fact to dimensions reproduces every source attribute ·
NULL state ↔ geography key 0 · geography reference complete · dim_date continuous and covering ·
every fraud rule still matches source values · measures valid (count = 1, days ≥ 0).

### Retention on the real raw zone (dry runs only; nothing deleted or compressed)
```
cfpb-pipeline retention                    -> 0 run(s) would change (all runs < 1 day old)
  20261201T205708Z keep (within retention) | 20261201T205722Z keep (newest successful full snapshot)
  20261201T235716Z keep (latest successful DuckDB load)
cfpb-pipeline retention --as-of 2026-12-05 -> would gzip the 3 pages of 20261201T205708Z (0.2 MB)
cfpb-pipeline retention --as-of 2026-12-20 -> would delete the 3 pages of 20261201T205708Z
cfpb-pipeline retention --as-of 2026-12-20 --execute -> exit 2 ("--as-of is only allowed for dry runs")
```

### Test suite — `94 passed in 18.44s`
| File | Tests | Covers |
|---|---|---|
| `test_api_client.py` | 15 | R2 HTTP behaviour |
| `test_extraction.py` | 15 | R2 pagination, raw zone, manifest |
| `test_loading.py` | 23 | R3 tests A–F |
| `test_quality_and_hash.py` | 18 | R4 checks, hash, CLI exit codes |
| `test_parquet_and_models.py` | 13 | R7 export (publish, skip, byte-identical, new version + prune, interrupted export, failed validation, no load) and R8 (clean build, grain/keys/optional fields, deterministic rebuild, stale export rollback, broken-FK mutation, no export) |
| `test_retention.py` | 10 | policy decisions + protection, dry run unchanged, execute, idempotency, interrupted / corrupt compression, loader refusal + byte-exact restore, corrupt restore, policy validation, protected run from DuckDB, CLI dry-run default |

Two real bugs were found by the new tests and fixed: a second retention run re-planned
`delete_pages` for runs whose pages were already gone, and a corrupt `.gz` raised instead of
being recreated.

## Sprint 2 — what was done (2026-12-02)

### Git: proposal removed from tracking (approved by the student)
`git rm -r --cached -f -- project/docs/proposal/` printed
`rm 'project/docs/proposal/AIE335_Proposal_20240809007.pdf'` and `rm 'project/docs/proposal/proposal.tex'`.
Local files still present (PDF 63,086 B, `proposal.html` 21,439 B, `proposal.tex` 27,305 B);
`git ls-files project/docs/proposal` is empty; the index holds exactly two staged deletions;
`git check-ignore` reports `project/.gitignore:22:docs/proposal/`. Nothing committed or pushed;
history not rewritten (the files remain in commit `be3721f`).

### Files created / modified (all inside `project/`)
| File | Change |
|---|---|
| `src/cfpb_pipeline/database.py` | New: schema DDL, staging SQL, content hash (SQL + Python reference) |
| `src/cfpb_pipeline/snapshot.py` | New: manifest validation, transactional load, standalone quality run, stats |
| `src/cfpb_pipeline/quality.py` | New: 10 SQL quality checks, logging, result storage |
| `src/cfpb_pipeline/cli.py` | Added `db-init`, `load`, `quality`, `stats`; `--scope-file` and `--db` are now global options (written before the command) |
| `src/cfpb_pipeline/config.py` | Added `db_path` (`CFPB_DB_PATH`) and the accepted-values file path |
| `configs/accepted_values.toml` | New: accepted categorical values (profiled from the real snapshot) |
| `pyproject.toml` | Added `duckdb==1.5.5` |
| `.env.example` | Added `CFPB_DB_PATH` |
| `tests/conftest.py` | Added raw-snapshot fixture builders (`write_run`, `complaint`) |
| `tests/test_loading.py`, `tests/test_quality_and_hash.py` | New: 41 tests |
| `docs/evidence/failed_run_20261201T205622Z_manifest.json` | The 403 failure manifest, moved out of the raw zone as diagnostic evidence |
| `docs/*.md`, `README.md` | Updated |

### Real-data execution (DuckDB 1.5.5, `warehouse/cfpb.duckdb`, 27.5 MB)
```
cfpb-pipeline db-init                                  -> exit 0
cfpb-pipeline load --run-id 20261201T205722Z           -> exit 0, 4.4 s wall time
  staging 10/10 PASS, core 11/11 PASS
  success: staged=234917 inserted=234917 updated=0 unchanged=0 absent=0 core_rows=234917
cfpb-pipeline load --run-id 20261201T205722Z           -> exit 0, "skipped" (already loaded)
cfpb-pipeline load --run-id 20261201T205722Z --reprocess
  success: staged=234917 inserted=0 updated=0 unchanged=234917 absent=0 core_rows=234917
SQL hash vs Python reference over all 234,917 raw records -> 0 mismatches
core: count(*) = count(DISTINCT complaint_id) = 234,917
cfpb-pipeline load --run-id 20261201T205722Z --since 2026-11-01
  success: staged=14580 inserted=0 updated=0 unchanged=14580 absent=0 core_rows=234917
cfpb-pipeline extract --since 2026-11-01               -> run 20261201T235716Z, 15 pages, 14,580/14,580, success
cfpb-pipeline load                                     (newest successful run = that backfill)
  success: staged=14580 inserted=0 updated=0 unchanged=14580 absent=0 core_rows=234917
cfpb-pipeline load --run-id 20261201T205722Z           -> exit 1, "run 20261201T205722Z is older than the
  already loaded run 20261201T235716Z; loading it would overwrite newer complaint versions ..."
cfpb-pipeline quality                                  -> exit 0, "quality: 10/10 checks passed"
```
The API backfill found no changes because the CFPB index had not been refreshed between the two
extractions (same `_meta.last_indexed`).

Transaction safety on real data (on COPIES of the database and the raw snapshot; production files
untouched; copies deleted afterwards): a forged newer run of all 234,917 records with a valid
manifest, one real change (complaint 22875946: "Closed with explanation" → "Closed with monetary
relief") and one invalid value (complaint 22876750: `timely = "Maybe"`):
```
quality staging FAIL accepted_values  1 rows violate: ...; examples: ['22876750 timely=Maybe']
load ... FAILED and was rolled back
core before: (234917, 2166423567044077134878149) after: (234917, 2166423567044077134878149) identical: True
forged change applied? False
ops.snapshot_runs: status 'failed', 0 success rows for the forged run; ops.quality_results: accepted_values failed, 1 row
```
The same forged run without the invalid value: `inserted 0 updated 1 unchanged 234916 core 234917`,
and the complaint's `company_response` became "Closed with monetary relief".

### Offline tests (pytest 9.2.0) — `71 passed in 10.70s`
| Test | Scenario | Result |
|---|---|---|
| `test_a_initial_load` | A: 6 complaints → 6 rows, 6 distinct ids, dropped fields absent from core | pass |
| `test_b_identical_snapshot_changes_nothing` | B: same run skipped; `--reprocess` 0/0/6; a different run with identical content in another order and page size 0/0/6; rows identical | pass |
| `test_c_new_record_is_inserted_once` | C: 1 inserted, 0 updated, 6 unchanged | pass |
| `test_d_changed_record_is_updated_not_duplicated` | D: 0/1/5, one row for the id, new hash, `first_loaded_run_id` kept, unchanged rows not touched | pass |
| `test_change_in_dropped_field_only_is_not_an_update` | zip_code/tags change → 0 updates | pass |
| `test_e_invalid_snapshot_is_rolled_back` ×7 | E: duplicate id, null id, invalid date, invalid `timely`, out-of-scope product, date outside window, missing company → load fails, core identical, no success row, failed row + check stored | pass |
| `test_e_crash_mid_merge_rolls_back` | E: exception after UPDATE, before INSERT → UPDATE rolled back | pass |
| `test_e_tampered_raw_file_is_refused_before_loading` | E: edited page → SHA-256 mismatch, nothing loaded | pass |
| `test_e_unsuccessful_runs_are_not_loadable` ×3, `test_e_manifest_count_mismatch_is_refused` | failed / partial / running manifests and inconsistent counts refused | pass |
| `test_older_run_cannot_overwrite_newer_data` | older run refused | pass |
| `test_f_since_loads_only_the_date_scoped_records` | F: `--since 2026-11-04` stages 3 of 6, updates only those, no duplicate keys | pass |
| `test_f_backfill_extraction_run_and_absent_records_are_kept` | F: backfill-window run: 1/0/2, absent=1, the absent complaint is kept | pass |
| `test_hash_ignores_key_order_and_formatting`, `test_hash_covers_kept_fields_only` | canonical hash; SQL = Python with unicode, quotes, backslash, newline | pass |
| `test_each_check_detects_its_violation` ×10 + 3 more | every check fails on its violation and passes on clean data; null state / sub_issue allowed | pass |
| `test_cli_load_quality_and_failure_exit_codes` | CLI: load 0, quality 0 → corrupted row → quality 1; invalid newer snapshot → load 1, 8 rows kept | pass |

Mutation checks (each reverted afterwards): COMMIT instead of ROLLBACK on failure → 1 test fails
(`test_e_crash_mid_merge_rolls_back`); UPDATE without the hash comparison → 2 tests fail.

### Data quality checks (R4)
| # | Check | Rule |
|---|---|---|
| 1 | `complaint_id_not_null` | id present and non-empty |
| 2 | `complaint_id_unique` | no id occurs twice |
| 3 | `complaint_id_numeric` | id is digits only |
| 4 | `dates_valid` | `date_received` and `date_sent_to_company` parse as `YYYY-MM-DDTHH:MM:SS.fffZ` |
| 5 | `date_received_in_window` (staging) / `date_received_in_scope` (core) | inside the snapshot window / between scope start and today |
| 6 | `date_order` | `date_sent_to_company` ≥ `date_received` (0 violations in the real data) |
| 7 | `required_fields_present` | 10 always-populated fields non-empty (`sub_issue`, `state` may be null) |
| 8 | `accepted_values` | product ∈ scope; timely, company_response, submitted_via, state ∈ `configs/accepted_values.toml` |
| 9 | `manifest_count_consistency` | staged rows = manifest count; core rows in window = staged + absent |
| 10 | `freshness` | newest `date_received` ≥ window end − 3 days |
| 11 | `snapshot_reconciled` (load only) | after the merge, every staged complaint is in core with the staged hash |

### Raw zone
The failed 403 run folder contained only a 2,018-byte manifest (`status: failed`, 0 pages, 0
records, no source data). Its manifest was moved to `docs/evidence/` and the empty folder removed.
Remaining raw zone: 151 MB in 3 successful runs (`20261201T205708Z` one-day demo,
`20261201T205722Z` full snapshot, `20261201T235716Z` November backfill). Retention: D21.

## Sprint 1 — what was done (2026-12-01/02)

### Files created / modified (all inside `project/`)
| File | Change |
|---|---|
| `pyproject.toml` | New: package, exact pins (`requests==2.34.2`, dev `pytest==9.2.0`), `cfpb-pipeline` command |
| `configs/scope.toml` | New: dataset scope (4 payment products, from 2025-12-01) |
| `src/cfpb_pipeline/{__init__,__main__,config,api_client,extraction,raw_storage,manifest,cli}.py` | New: the extractor |
| `tests/{conftest,test_api_client,test_extraction}.py` | New: 30 offline tests |
| `.env.example` | New: optional settings, no secrets |
| `.gitignore` | Added `data/logs/` |
| `README.md` | New: project README (setup, run, tests, privacy, AI disclosure) |
| `docs/ARCHITECTURE.md`, `docs/TECHNICAL_DECISIONS.md`, `docs/DATA_DICTIONARY.md` | New |
| `docs/API_RESEARCH.md` | Appended the 2026-12-01 re-verification section (earlier content unchanged) |
| `docs/PROJECT_STATUS.md` | This file (proposal-phase content preserved below) |

`lab01/`, `lab02/` and `docs/proposal/` were not modified.

### Commands executed and actual results
```
py -3.12 -m venv .venv && .venv/Scripts/python -m pip install -e ".[dev]"
python -m pytest                       -> 30 passed in 0.35 s
cfpb-pipeline extract --since 2025-01-01
    -> exit 2, "--since 2025-01-01 is before the scope start 2025-12-01"
cfpb-pipeline extract --since 2026-11-20 --until 2026-11-20 --page-size 100
    first attempt -> exit 1, HTTP 403 "Access Denied" (CDN blocked the custom User-Agent; failed
                     manifest kept as evidence: run 20261201T205622Z). Fixed with D14.
    after fix     -> exit 0, run 20261201T205708Z: 3 pages (100+100+66), 266/266 records, success
cfpb-pipeline extract                  (full scope 2025-12-01..2026-11-30)
    -> exit 0, run 20261201T205722Z: 235 pages, 235 requests, 0 retries, 234,917/234,917 records,
       234,917 unique ids, 148.4 MB, 5 min 33 s; all page sha256 re-verified from disk;
       every record has the same 15 fields; all dates inside the window
```
Mutation check: making the client re-serialise the JSON body instead of storing the original bytes
makes 2 tests fail (raw preservation is genuinely tested); restored afterwards.

### Test coverage (extraction)
Pagination and cursor values · exactly-full last page · `(connect, read)` timeouts sent ·
timeouts and connection errors retried · 429 + `Retry-After` (seconds and HTTP date) ·
5xx exponential backoff (2, 4, 8 s) · give-up message after max retries · non-retryable 4xx ·
403 hint · invalid JSON · five wrong-shape bodies · request spacing · raw bytes identical +
sha256 · no `.tmp` left · manifest completeness · count mismatch → `failed` manifest ·
total changes mid-run · duplicate ids across pages · zero total · API failure mid-run recorded ·
`--max-pages` → `partial` · backfill labelling · no secret-like fields · window validation ·
committed scope file valid.

Interrupted-run recovery at the DuckDB level: covered in Sprint 2.

## Known issues / remaining blockers
1. ~~GitHub Actions has not run on GitHub.~~ Resolved: run 46897012469 on `34517b7`, both jobs
   successful (see Sprint 4 → CI).
2. ~~`zip_code` / `tags` must be redacted by hand from 2026-12-15~~: withdrawn by D31 (2026-12-06). The raw
   zone keeps both fields until the owner decides otherwise after the evaluation.
3. Unpausing the DAG triggers an immediate run of the latest missed interval (Airflow 3.4,
   `catchup=False`, verified 2026-12-06). It was therefore unpaused at 18:00:55 UTC, after Airflow showed
   2026-12-06 18:00 as the next run: exactly one DagRun was created (no run for 2026-12-05). Inside it the
   `extract_snapshot` task needed its retry (see "Daily ingestion reactivated"), so there are two raw runs.
4. `airflow standalone` with SQLite is a single-user development deployment, not production.
5. The OpenAPI spec disagrees with the live API on `size` and `date_received_max`; the code follows
   measured behaviour and checks the window on every load.
6. A run that overlaps the daily CFPB re-index can see the total change and fails by design; the
   extract task's retries cover it.
7. The proposal remains in public Git history (commit `be3721f`); it is only removed from the index
   (staged deletion, not committed).

## Next action
~~Commit and push → check the first GitHub Actions run~~ (done, R5 verified) → ~~authorise
retention compression~~ (done) → ~~run `cfpb-pipeline redact` from 2026-12-15~~ (withdrawn, D31) → daily ingestion reactivated
2026-12-06 → watch `check_raw` and the daily runs → rehearse the demo (`docs/DEMO_PLAN.md`).

---

# Proposal-phase history (2026-11-10, preserved)

The content below is the status as it was during the proposal phase. Decisions D4, D5 and D6 are
superseded (see `TECHNICAL_DECISIONS.md`); the Kafka design is no longer part of the project.

### Current phase
Proposal (due 15.11.2026, 23:59). It is being redesigned in LaTeX (`docs/proposal/proposal.tex`, local only, ignored by Git). **Not yet compiled:** no TeX engine is installed, and downloading a portable one was blocked pending permission. The PDF currently in `docs/proposal/` is the OLD HTML-rendered version.

### Decisions
| # | Decision | Why | Alternative considered |
|---|---|---|---|
| D1 | R1 source = CFPB Consumer Complaint Database API | No free public API exposes real bank card transactions. CFPB keeps the banking-fraud domain, is CC0-licensed, reports an exact total, and has date filters and a stable cursor | mempool.space (crypto, undocumented ToS and limits, ~15k req/day), USAspending (POST, no total, different stakeholder) |
| D2 | Unit of analysis = consumer complaint. Fraud flag = rule-based `fraud_category` from issue/sub_issue | The source has no fraud labels; an indicator must not be called a fraud probability | ML model: no labels, so rejected |
| D3 | Batch extraction (daily), ELT | The API is refreshed about daily; the stakeholder decides weekly or monthly | Streaming from the source is impossible (polled REST) |
| D4 | Kafka (single-broker KRaft, Docker Compose) as internal transport raw zone → DuckDB | Student request; decoupling, replay, fault-recovery demo. Raw zone stays the source of truth | Direct raw→DuckDB load (kept as fallback and CI path) |
| D5 | R3 = window snapshots with dedup: daily rolling **90-day** window + hash-based upsert on `complaint_id`, plus a monthly full reconciliation snapshot of the loaded period. HWM = latest `date_received`, advanced only after load + quality | No `updated_at`. Measured 10.11.2026: 9,446 payment complaints "In progress"; 3,820 older than 30 d, 296 older than 60 d, 79 older than 90 d. The earlier 30-day lookback was therefore too short (revised) | Daily full snapshot of all 992,798 payment complaints (~1,000 requests, ~640 MB per run): wasteful |
| D6 | Delivery semantics = at-least-once + idempotent upsert; offsets committed after the DuckDB commit | Effectively-once rows without Kafka transactions | Exactly-once transactions: too complex for the value |
| D7 | Orchestrator = Apache Airflow 3 in Docker (LocalExecutor) | Course default, so no approval needed; Windows needs Docker anyway | Prefect/Dagster would need instructor approval |
| D8 | Parquet partitioned by received month | Every question groups by month; ~20k rows/month | Day partitions (~650 rows, too small), company (high cardinality) |
| D9 | Dropped fields: zip_code, tags, company_public_response, search envelope | KVKK minimisation; not needed for Q1–Q3 | — |

### Pipeline DAG (planned)
`plan_window → extract → publish → consume_load → quality → advance_hwm → parquet → models → queries`
The HWM advances only after `consume_load` and `quality` succeed. `max_active_runs=1` because DuckDB allows a single writer.

### Kafka design (planned, implement after R2)
- Topics: `cfpb-complaints` (3 partitions, RF 1, 7-day retention) and `cfpb-complaints-dlq`.
- Message: key = `complaint_id`; value = the complaint's `_source` JSON as returned. Headers: `run_id`, `raw_file`, `extracted_at`, `origin` (`api` | `replay`).
- Producer: confluent-kafka, `enable.idempotence=true`, `acks=all`; delivered count must equal the manifest count.
- Consumer: group `duckdb-loader`, `enable.auto.commit=false`, bounded drain (end offsets read at start) when run by Airflow. Each batch: parse/validate, send bad messages to the DLQ, then run the DuckDB transaction (upsert), commit, and commit offsets.
- Replay: re-publish the raw zone at N msg/s with `origin=replay` (throughput and recovery demo). Upserts make replays no-ops.
- Integration tests: Kafka service container in a separate CI job. Unit tests and quality checks run without Kafka.

### Environment verified
Python 3.12.10; Docker 29.8.0 + Compose v5.5.1 (Docker Desktop running, WSL2); 16 GB RAM.
Repository: https://github.com/denizefekaracakaya/aie335 (public, `erdincturk` is a collaborator). Local clone: `Desktop/data-eng/aie335`; the project lives in `project/` next to `lab01/` and `lab02/`.

### Requirement traceability
| Req | Implementation | Evidence | Status |
|---|---|---|---|
| R1 | CFPB API | Real requests: page 1, page 2, cursor, totals, licence (docs/API_RESEARCH.md) | In Progress (awaiting uniqueness confirmation) |
| R2–R10 | Designed in the proposal | — | Not Started |

### Files
- `docs/API_RESEARCH.md`: candidate comparison and proof.
- `docs/proposal/proposal.html`: proposal source. `docs/proposal/AIE335_Proposal_20240809007.pdf` is the submitted version.
- `project/.gitignore`: project-specific ignores (generated data, `.env.*`, Airflow logs).

### Proposal
Final PDF: `docs/proposal/AIE335_Proposal_20240809007.pdf` (3 pages, all 9 headings checked). Must be submitted by 15.11.2026, 23:59.

### Blockers / needed from the student
1. ~~Name and student number~~ done (Deniz Efe Karacakaya, 20240809007).
2. ~~Repo location~~ done (aie335 clone, `project/`).
3. Confirmation that no classmate has chosen the CFPB API.

### Next step
Fill in the student details, then produce the final PDF and submit it. Then scaffold `project/` and implement R2 extraction (target: 3 Dec).
