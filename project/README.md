# Financial Fraud and Unauthorized Transaction Complaint Monitoring

AIE 335 – Data Pipelines and Infrastructure · term project · Deniz Efe Karacakaya (20240809007)
Instructor: Dr. Erdinç Türk · Source: CFPB Consumer Complaint Database (public, CC0)

An end-to-end batch pipeline that collects public consumer **complaints** about payment products
from the CFPB API, validates and models them, and answers three questions for a bank fraud
operations analyst. The data are complaints, not card transactions and not confirmed fraud: the
CFPB database has no fraud labels, and it is not a statistically representative sample of all
consumer experiences. Kafka is **not** part of the pipeline (instructor feedback; decision D10).

```
CFPB API → extract (raw JSON + manifest) → DuckDB load + dedup → quality checks → Parquet (monthly)
        → SQL staging → star schema → analytical queries         orchestrated by Airflow, tested by GitHub Actions
```

> **Status (2026-12-06):** all ten requirements are demonstrated. Daily ingestion was reactivated on
> 2026-12-06 (first run: 239,888 records extracted, 5,076 new complaints loaded). Earlier: Verified on the real data
> (234,917 complaints): extraction, idempotent loading, quality gate, Parquet, star schema, three
> queries with EXPLAIN, and the Airflow DAG (successful and deliberately failing runs). The
> GitHub Actions workflow runs on every push and passes on GitHub. Raw-data retention has compressed
> three real runs, verified as restorable. The 14-day redaction of `zip_code` and `tags` was withdrawn
> (decision D31). Details and evidence: [`docs/PROJECT_STATUS.md`](docs/PROJECT_STATUS.md).

## 1. Prerequisites
* Python **3.12** (`py -3.12` on Windows)
* Git
* For orchestration only: Docker Desktop (Compose v2), ~3 GB free disk for the Airflow image
* Internet access only for extraction (the CFPB API needs **no key or account**)

## 2. Python setup (clean clone)
```bash
git clone <this repository> && cd aie335/project
python -m venv .venv                         # Windows: py -3.12 -m venv .venv
source .venv/bin/activate                    # Windows Git Bash: source .venv/Scripts/activate
pip install -r requirements/ci.txt           # exact, tested versions (runtime + pytest)
pip install --no-deps -e .                   # installs the `cfpb-pipeline` command
python -m pytest                             # 151 offline tests, ~60 s
```

## 3. Environment (optional)
Every setting has a safe default; nothing is secret. To change one: `cp .env.example .env`
(`.env` is git-ignored).

| Variable | Default | Purpose |
|---|---|---|
| `CFPB_DATA_DIR` | `project/data` | raw zone, Parquet, logs |
| `CFPB_RAW_DIR` | `<CFPB_DATA_DIR>/raw/cfpb` | e.g. `data/samples/cfpb` to run on the committed sample |
| `CFPB_DB_PATH` | `project/warehouse/cfpb.duckdb` | DuckDB file (also `--db`) |
| `CFPB_PAGE_SIZE` / `CFPB_MIN_REQUEST_INTERVAL_S` | 1000 / 1.0 | politeness |
| `CFPB_CONNECT_TIMEOUT_S` / `CFPB_READ_TIMEOUT_S` / `CFPB_MAX_RETRIES` | 10 / 60 / 5 | resilience |

Scope (products, start date): `configs/scope.toml`. Accepted categorical values: `configs/accepted_values.toml`.
Global options go **before** the command: `cfpb-pipeline --db other.duckdb --scope-file s.toml load`.

Relative paths (in `.env` or exported) are resolved against `project/`, wherever the command is
started. `.env` lines are `KEY=value` only (no inline comments).

**Try everything without the API:** run steps 5–8 on the committed 205-complaint sample. On a fresh
clone `export CFPB_RAW_DIR=data/samples/cfpb` is enough. On a machine that already holds the real
database, also give the sample its own (git-ignored) database and data directory, so the two never mix:
```bash
export CFPB_RAW_DIR=data/samples/cfpb CFPB_DB_PATH=warehouse/sample.duckdb CFPB_DATA_DIR=warehouse/sample-data
```
(Loading the sample into the real database is refused anyway: its run is older than the loaded one.)
Never run `retention --execute` with `CFPB_RAW_DIR` pointing at the committed sample.

## 4. Extraction
```bash
cfpb-pipeline extract                         # full snapshot of the scope (~235 requests, ~6 min, ~148 MB)
cfpb-pipeline extract --since 2026-11-01      # backfill: only complaints received since a date
cfpb-pipeline extract --max-pages 2           # smoke run, marked "partial", never loaded
cfpb-pipeline validate-manifest               # verify the newest run (counts, sizes, SHA-256)
```
Output: `data/raw/cfpb/extract_date=…/run_id=…/page_NNNNN.json` (exact API bytes) + `manifest.json`.

## 5. DuckDB loading and data quality
```bash
cfpb-pipeline db-init
cfpb-pipeline load                            # newest successful run; one transaction; quality gate inside
cfpb-pipeline load --reprocess                # same run again → inserted=0 updated=0
cfpb-pipeline load --since 2026-11-01         # reload a date range from the raw snapshot
cfpb-pipeline quality                         # 10 checks on core.complaints; exit 1 on any failure
cfpb-pipeline stats
```

## 6. Parquet export
```bash
cfpb-pipeline export                          # data/parquet/complaints/versions/<id>/received_month=YYYY-MM/
```
Validated against DuckDB before the `CURRENT` pointer switches; unchanged data → `skipped`.

## 7. Model build (staging → star schema)
```bash
cfpb-pipeline build-models                    # or --layer staging, then --layer marts
```
SQL in `sql/staging`, `sql/marts`; 18 SQL model tests in `sql/tests` run in the same transaction.

## 8. Analytical queries
```bash
cfpb-pipeline query 01                        # monthly fraud-related complaint trends by product
cfpb-pipeline query 02                        # company and state hotspots
cfpb-pipeline query 03                        # company response and timely-response rates
cfpb-pipeline query 03 --explain --analyze    # DuckDB execution plan
cfpb-pipeline validate-analytics              # reconciles query totals with the fact table
```
Results and plan interpretation: [`docs/QUERY_RESULTS.md`](docs/QUERY_RESULTS.md).

## 9. Airflow (Docker)
```bash
cd orchestration
docker compose up -d --build                  # one container: airflow standalone, LocalExecutor, SQLite
# UI: http://localhost:8080 — user admin, password:
docker compose exec airflow cat /opt/airflow/simple_auth_manager_passwords.json.generated
```
DAG `cfpb_complaint_pipeline` (`orchestration/dags/cfpb_pipeline_dag.py`): extract_snapshot →
validate_manifest → load_duckdb → run_quality_checks → export_parquet → build_staging →
build_marts → validate_analytics → retention_dry_run; daily 18:00 UTC, `catchup=False`,
`max_active_runs=1`, retries with exponential delay.

* The DAG is created **paused**. Unpausing it schedules the latest daily interval at once, which
  runs a **full API extraction** (~6 min). For a quick run use *Trigger DAG w/ config*:
  `{"extract_mode": "reuse"}` (uses the newest successful raw snapshot; ~20 s).
* CLI alternative: `docker compose exec airflow airflow dags trigger cfpb_complaint_pipeline --conf '{"extract_mode": "reuse"}'`
* DAG tests in the container: `docker compose exec airflow python -m pytest /opt/project/orchestration/tests -q`
  (needs `pip install pytest` in the container once). They must also pass without an Airflow
  metadata database, as in CI: add `-e AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=sqlite:////tmp/empty.db`.
* Stop: `docker compose down` (add `-v` to also delete Airflow's metadata and logs).

## 10. Testing and CI
* `python -m pytest` — 151 tests, offline (network access is blocked in the test suite).
* `bash project/scripts/ci_local.sh <empty dir>` (from the repo root; needs `actionlint`, e.g.
  `pip install actionlint-py`) — validates every workflow file, then rehearses the GitHub Actions job in
  a clean copy with a fresh venv.
* `.github/workflows/ci.yml` (repository root) — on every push / pull request: pinned install,
  pytest, the pipeline on the committed sample (load, quality, export, models, queries,
  idempotency, a deliberate quality failure that must exit 1, retention dry run), and a separate
  job that installs Airflow 3.4.0 with the official constraints and tests the DAG.

## 11. Raw-data retention
A full snapshot is ~148 MB, so older runs can be compressed (~11× smaller, lossless). Raw data is kept
for the duration of the project and its evaluation: the 14-day redaction of `zip_code` and `tags` (D30)
was withdrawn on 2026-12-06 (decision D31). No command removes a field or deletes a run.
```bash
cfpb-pipeline retention                                 # DRY RUN (default): what would be compressed
cfpb-pipeline retention --estimate                      # dry run with the exact space saving
cfpb-pipeline retention --execute --run-id <RUN_ID>     # compress one run
cfpb-pipeline retention --restore <RUN_ID>              # decompress a run to its exact bytes
cfpb-pipeline check-raw                                 # READ ONLY: SHA-256 of every page, copies, freshness, disk
cfpb-pipeline check-raw --require-copies                # ... and fail if a copy in CFPB_RAW_COPIES is unreachable
```
**Compression** (run by a person, never by a DAG): successful runs older than one day. Each page is verified against the manifest SHA-256
before the original is removed. The latest loaded run, the newest full snapshot and runs marked
`running` stay uncompressed. No command deletes a run.

**Integrity check (`check-raw`):** every page of every run must reproduce its manifest SHA-256; each copy
listed in `CFPB_RAW_COPIES` (`.env`, `;`-separated) is checked the same way and compared with the raw
zone (a restore test without manifests is checked page by page). It fails (exit 1) on a damaged or
missing page, a run stuck in `running`, a newest successful extraction older than 26 h, or less than
5 GB free. It never changes a file.

**Monitoring:** the Airflow DAG `cfpb_raw_maintenance` runs `check-raw` and a retention dry run every hour
and has no parameter that changes data; a red `check_raw` task means a problem. The container sees only
the project folder, so the Windows task "AIE335 raw copies report" runs `check-raw --require-copies` daily
at 12:00 for the backup and restore copies and appends to `data/logs/raw_copies_report.log`
(Last Result 1 = problem).

Every compression is logged to `data/raw/cfpb/_retention_log.jsonl`. The Airflow task `retention_dry_run`
only reports. **Status:** compression and restoration are verified on real data.

## 12. What is verified vs. future work
| Verified (with evidence in `docs/`) | Not yet / future |
|---|---|
| Live extraction of the full scope, manifests, retries (tests); GitHub Actions | Decision on the raw zone after the evaluation (D31, open) |
| Idempotent loads, rollback, backfill, 10 quality checks | Kafka (optional extra, not started) |
| Versioned Parquet, partition pruning, star schema, 18 model tests | Dashboard (optional) |
| Q1–Q3 on real data, EXPLAIN, 11 reconciliation checks | Alerting beyond task logs and exit codes |
| Airflow DAG: success on real data, failure + retry scenarios | |
| Raw-zone integrity monitoring (`check-raw`, hourly DAG, daily Windows task) | |

## 13. Privacy (KVKK awareness) and security
The CFPB publishes no names, account numbers or contact details, masks ZIP codes and no longer
publishes narratives. DuckDB, Parquet and the marts never receive `zip_code`, `tags` or
`company_public_response`; the committed CI sample has `zip_code` and `tags` removed. The raw zone keeps
the exact API responses, including those two fields, for the project's duration (D31). No secrets
exist (no API key); `.env`, data, the database and Parquet are git-ignored; the Airflow UI listens
on 127.0.0.1 only and its admin password is generated inside the container.

## 14. Documentation
`docs/API_RESEARCH.md` (R1 evidence) · `docs/ARCHITECTURE.md` · `docs/TECHNICAL_DECISIONS.md` ·
`docs/DATA_DICTIONARY.md` · `docs/QUERY_RESULTS.md` · `docs/DEMO_PLAN.md` · `docs/PROJECT_STATUS.md`
(requirement matrix, test results, execution evidence).

## 15. AI usage disclosure
Claude Code (Anthropic) was used as a coding assistant throughout: inspecting the live API, writing
and testing the extraction, loading, quality, Parquet, SQL model, query, retention, Airflow and CI
code, and drafting documentation. Every API claim comes from a request that was actually executed,
and every reported result was produced by running the code. The student reviewed the work and is
responsible for everything submitted.
