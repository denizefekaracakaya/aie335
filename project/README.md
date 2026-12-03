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

> **Status (2026-12-03):** nine of the ten requirements are demonstrated. Verified on the real data
> (234,917 complaints): extraction, idempotent loading, quality gate, Parquet, star schema, three
> queries with EXPLAIN, and the Airflow DAG (successful and deliberately failing runs). The
> GitHub Actions workflow runs on every push and passes on GitHub. Raw-data retention has compressed
> three real runs, verified as restorable. Requirement R10 is still in progress: `zip_code` and `tags`
> are not yet removed after 14 days. Details and evidence: [`docs/PROJECT_STATUS.md`](docs/PROJECT_STATUS.md).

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
python -m pytest                             # 144 offline tests, ~40 s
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
* `python -m pytest` — 144 tests, offline (network access is blocked in the test suite).
* `bash project/scripts/ci_local.sh <empty dir>` (from the repo root; needs `actionlint`, e.g.
  `pip install actionlint-py`) — validates every workflow file, then rehearses the GitHub Actions job in
  a clean copy with a fresh venv.
* `.github/workflows/ci.yml` (repository root) — on every push / pull request: pinned install,
  pytest, the pipeline on the committed sample (load, quality, export, models, queries,
  idempotency, a deliberate quality failure that must exit 1, retention dry run), and a separate
  job that installs Airflow 3.4.0 with the official constraints and tests the DAG.

## 11. Raw-data retention
A full snapshot is ~148 MB; keeping one per day would cost ~4.5 GB per month, and it would keep
ZIP codes and tags (not used by the pipeline) longer than necessary (KVKK minimisation).
```bash
cfpb-pipeline retention                       # DRY RUN (default): what would be compressed / deleted
cfpb-pipeline retention --as-of 2026-12-20    # simulate a future date (dry run only)
cfpb-pipeline retention --json                # also a one-line JSON summary (used by Airflow)
cfpb-pipeline retention --estimate            # dry run with the exact space saving
cfpb-pipeline retention --execute --run-id <RUN_ID>             # compress one run (never deletes expired runs)
cfpb-pipeline retention --execute --delete --backup-dir <DIR>   # delete only; every page must be in the backup
cfpb-pipeline retention --restore <RUN_ID>    # recovery: decompress a run to its exact original bytes
```
Policy: successful runs older than 1 day → gzip (verified against the manifest SHA-256 before the
original is removed, ~11× smaller); older than 14 days → page files deleted, manifest kept;
failed/partial runs → pages deleted after 14 days. Never touched: the latest loaded run, the newest
full snapshot, runs marked `running`. Runs referenced by `core.complaints` or a retained Parquet export
may be compressed but are never deleted (decision D30). Every action is logged to `data/raw/cfpb/_retention_log.jsonl`.
The Airflow task `retention_dry_run` only plans and reports; it cannot execute. **Status:**
compression and restoration are verified on real data; deletion is tested on fixtures only. The 14-day
limit on `zip_code` / `tags` is not met yet: the decision is to redact both fields (D30).

**Recovery:** a compressed run is restored with `--restore`; deleted pages must be copied
back from the backup. Without one, `core.complaints` keeps every complaint ever loaded and the source can be re-extracted
(`cfpb-pipeline extract`).

## 12. What is verified vs. future work
| Verified (with evidence in `docs/`) | Not yet / future |
|---|---|
| Live extraction of the full scope, manifests, retries (tests); GitHub Actions | Redacting `zip_code` / `tags` after 14 days (R10) |
| Idempotent loads, rollback, backfill, 10 quality checks | Running the deletion phase on real data |
| Versioned Parquet, partition pruning, star schema, 18 model tests | Kafka (optional extra, not started) |
| Q1–Q3 on real data, EXPLAIN, 11 reconciliation checks | Dashboard (optional) |
| Airflow DAG: success on real data, failure + retry scenarios | Alerting beyond task logs |

## 13. Privacy (KVKK awareness) and security
The CFPB publishes no names, account numbers or contact details, masks ZIP codes and no longer
publishes narratives. DuckDB, Parquet and the marts never receive `zip_code`, `tags` or
`company_public_response`; the committed CI sample has `zip_code` and `tags` removed. No secrets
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
