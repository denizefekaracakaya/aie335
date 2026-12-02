# Architecture

Kafka-free core architecture (decision D10 in `TECHNICAL_DECISIONS.md`). Every arrow is a
batch step; the raw zone on disk is the source of truth that every later step can be rebuilt from.

```
CFPB public REST API  (search/api/v1, JSON, CC0, no key)
        │  GET, search_after cursor, 1,000 records/request, ≤ 1 request/s
        ▼
Python 3.12 extractor  (src/cfpb_pipeline: api_client.py, extraction.py)        [Sprint 1 ✔]
        │  timeouts, retries (429/5xx/network), Retry-After, count verification
        ▼
Raw zone  data/raw/cfpb/extract_date=…/run_id=…/page_NNNNN.json + manifest.json   [Sprint 1 ✔]
        │  exact API bytes, .tmp + atomic rename, sha256 per page
        ▼
DuckDB load + dedup  (complaint_id key, content hash, snapshot control table)      [Sprint 2 ✔]
        ▼
Data quality checks  (11 checks; failure = rollback + non-zero exit)               [Sprint 2 ✔]
        ▼
Clean Parquet  data/parquet/complaints/versions/<id>/received_month=YYYY-MM/ + CURRENT [Sprint 3 ✔]
        ▼
SQL staging  →  star schema marts (fact_complaint, dim_date, dim_company,          [Sprint 3 ✔]
                dim_product_issue, dim_geography) + 18 SQL model tests
        ▼
Analytical SQL (Q1 trend, Q2 hotspots, Q3 resolution) + EXPLAIN                    [Sprint 4 ✔]
        ▼
Stakeholder reporting (Fraud Operations Analyst): docs/QUERY_RESULTS.md            [Sprint 4 ✔]

Supporting systems
  Apache Airflow 3.4.0 (Docker Compose, standalone, LocalExecutor) – 9-task DAG      [Sprint 4 ✔]
  GitHub Actions + pytest – tests + sample pipeline on every push (rehearsed locally) [Sprint 4]
```

## Components implemented so far

| Module | Responsibility |
|---|---|
| `config.py` | `Settings` from env / `.env` (no secrets exist), `Scope` from `configs/scope.toml`, run window validation |
| `api_client.py` | `CfpbClient.get_page()`: (connect, read) timeouts, ≥ 1 s between requests, exponential backoff with jitter on 429/500/502/503/504, timeouts and connection errors; honours `Retry-After` (seconds or HTTP date, capped at 300 s); fails fast on other 4xx; validates the search-result shape; returns the body bytes unchanged |
| `extraction.py` | `extract_snapshot()`: cursor pagination over the scope window, writes each page to the raw zone, maintains the manifest, verifies `records saved == hits.total` (first and last page) and unique `complaint_id` |
| `raw_storage.py` | atomic write (`.tmp` → `fsync` → `os.replace`), immutability guard, sha256 |
| `manifest.py` | manifest dataclass; statuses `running`, `success`, `partial`, `failed` |
| `database.py` | DuckDB connection, schema DDL (`core`, `ops`), staging SQL that reads the raw pages with `read_text` and computes the content hash, Python reference `content_hash()` |
| `snapshot.py` | `validate_manifest()` (status, counts, scope, file sizes, SHA-256), `load_snapshot()` (one transaction: stage → gate → update/insert → core checks → control row → commit), `check_core()`, `stats()` |
| `quality.py` | 10 SQL checks run on staging and on core, plus the in-load `snapshot_reconciled` check; results logged and stored in `ops.quality_results` |
| `parquet.py` | `export_parquet()`: month-partitioned, versioned export of `core.complaints`, validation against DuckDB, manifest, CURRENT pointer, pruning (D22) |
| `models.py` | `build_models()`: runs `sql/staging`, `sql/marts` in a fixed order and `sql/tests` in one transaction (D23) |
| `retention.py` | raw-zone retention plan / execute / restore, file-integrity inspection, JSON summary (D21) |
| `serving.py` | runs `queries/*.sql`, EXPLAIN, reconciliation checks (`validate-analytics`) (D27) |
| `cli.py` | `cfpb-pipeline [--scope-file] [--db] extract / db-init / load / quality / export / build-models / retention / stats`; exit 0 success, 1 pipeline or quality failure, 2 config error |

## DuckDB layout (`warehouse/cfpb.duckdb`)

```
core.complaints      PK complaint_id   12 kept source fields + content_hash
                                       + first_loaded_run_id, last_changed_run_id, first_loaded_at, last_changed_at
ops.snapshot_runs    PK load_id        one row per load attempt (success | failed) with all counts
ops.quality_results                    one row per check per load / quality run
```

Load transaction (D16):

```
validate_manifest (outside the transaction; nothing written if it fails)
BEGIN
  TEMP stg_complaints  <- read_text(page files listed in manifest), unnest hits, sha256 hash
  [--since: drop staged rows received before the date]
  staging checks (10)                     -> any FAIL: ROLLBACK
  count new / changed / unchanged / absent
  UPDATE core.complaints  (only rows whose hash differs)
  INSERT core.complaints  (only ids not yet present)
  core checks (10) + snapshot_reconciled  -> any FAIL: ROLLBACK
  INSERT ops.snapshot_runs (success) + ops.quality_results
COMMIT
after ROLLBACK: separate transaction inserts ops.snapshot_runs (failed) + the check results
```

## Parquet layout (R7)

```
data/parquet/complaints/
    CURRENT                                     one line: published export_id
    versions/<UTC time>-<fingerprint12>/
        _export_manifest.json                   source db/run, counts, schema, files, sizes, sha256
        received_month=2025-12/part-000.parquet ... received_month=2026-11/part-000.parquet
```
Publication protocol and Windows caveats: decision D22.

## Star schema (R8)

```
                       dim_date (date_key YYYYMMDD)
                         ▲ received_date_key   ▲ sent_date_key
                         │                     │
 dim_company ◄── company_key ── fact_complaint ── product_issue_key ──► dim_product_issue
 (company_name)            (1 row per complaint_id)                      (product, sub_product,
                                   │                                      issue, sub_issue,
                                   └── geography_key ──► dim_geography    fraud indicator)
                                                         (state, region; 0 = not provided)
```
SQL: `sql/staging/stg_complaints.sql`, `sql/marts/*.sql`; tests `sql/tests/*.sql`; runner
`cfpb-pipeline build-models` (one transaction; rollback on any failed test).

## Orchestration (R6)

```
Airflow container (apache/airflow:3.4.0-python3.12, `airflow standalone`, LocalExecutor, SQLite)
  /opt/airflow/dags      <- project/orchestration/dags (bind mount)
  /opt/project           <- project/ (bind mount: code, sql, configs, data/, warehouse/)
  /opt/airflow/cfpb-venv  pipeline venv (requirements/pipeline.txt)

DAG cfpb_complaint_pipeline (daily 18:00 UTC, catchup=False, max_active_runs=1)
 extract_snapshot -> validate_manifest -> load_duckdb -> run_quality_checks -> export_parquet
 -> build_staging -> build_marts -> validate_analytics -> retention_dry_run
 each task = `python -m cfpb_pipeline <command>`; non-zero exit = task failure (retries, then
 downstream upstream_failed); XCom = small summary dict only
```

## CI (R5)

```
.github/workflows/ci.yml (repo root)
  job pipeline:    checkout -> Python 3.12 -> requirements/ci.txt -> pytest (offline)
                   -> sample: validate-manifest, db-init, load, quality, export, build-models (2 layers),
                      validate-analytics, queries + EXPLAIN, idempotency, forced quality failure (exit 1),
                      retention dry run
  job airflow-dag: Airflow 3.4.0 + official constraints -> orchestration/tests (DagBag, graph, settings)
```

## Run semantics

* **Full snapshot** (default): `date_received` from the scope start (2025-12-01) to yesterday
  (UTC). Manifest `snapshot_type = "full"`.
* **Backfill** (`extract --since D`): only `date_received ≥ D`. Manifest `snapshot_type = "backfill"`.
  The loader upserts it; complaints missing from it are counted as absent, never deleted.
* **Load backfill** (`load --since D`): reprocess only the part of an existing raw snapshot
  received on/after D, without calling the API.
* **Idempotency**: loading the same content again inserts 0 and updates 0 rows; reloading the
  same run needs `--reprocess`; an older run cannot overwrite a newer one (`--allow-older`).
* **Smoke run** (`--max-pages N`): manifest `status = "partial"`, never loadable.
* A run whose source total changes mid-extraction (the CFPB index refreshes about daily around
  12:00 US Eastern) is marked `failed` and must be rerun; it is never partially loaded.

## Why no Kafka, Spark or extra services

The source is a once-a-day REST API of about 235k in-scope records (~150 MB raw per snapshot).
A single Python process and an embedded DuckDB handle this on a laptop (load 4 s, export 1.5 s, model build 1.6 s on the real data). Kafka was removed on the
instructor's instruction (D10) and can be added later only as an optional extension.
