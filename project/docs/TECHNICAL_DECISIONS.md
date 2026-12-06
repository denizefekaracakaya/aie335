# Technical Decisions

Each decision states what was chosen, why, and what was rejected. Decisions D1–D9 were first
recorded in `PROJECT_STATUS.md` during the proposal phase (2026-11-10); this file is now the
authoritative list. Superseded decisions are kept and marked, not deleted.

| # | Status | Decision |
|---|---|---|
| D1 | Active | Source = CFPB Consumer Complaint Database search API |
| D2 | Active | Unit of analysis = consumer complaint; fraud flag is a rule-based indicator, not a label |
| D3 | Active | Daily batch ELT |
| D4 | **Superseded by D10** | Kafka as internal transport |
| D5 | **Superseded by D11** | 90-day rolling window + monthly reconciliation |
| D6 | **Superseded by D10** | At-least-once Kafka delivery + idempotent upsert |
| D7 | Active (refined by D25) | Apache Airflow in Docker Compose (LocalExecutor) |
| D8 | Active (re-verified 2026-12-02) | Parquet partitioned by received month |
| D9 | Active | Drop zip_code, tags, company_public_response, search envelope from modelled data |
| D10 | Active | **Kafka removed from the mandatory architecture** |
| D11 | Active | **R3 = full snapshot of a bounded scope + hash-based deduplicating upsert** |
| D12 | Active | Scope = four payment products, `date_received` ≥ 2025-12-01 |
| D13 | Active | Cursor (`search_after`) pagination, 1,000 records per request |
| D14 | Active | User-Agent keeps the standard `python-requests/x.y` token |
| D15 | Active | Raw zone stores exact response bytes, atomic writes, per-run manifest |
| D16 | Active | DuckDB schema `core` / `ops`; one transaction per load |
| D17 | Active | Content hash = SHA-256 of the canonical JSON array of the 12 kept source fields |
| D18 | Active | Absent complaints are counted, never deleted |
| D19 | Active | Strict data quality gate (no tolerances); accepted values from the profiled snapshot |
| D20 | Active | An older snapshot may not overwrite a newer one |
| D21 | Deletion superseded by D30 | Raw-zone retention: verified gzip, protected runs, dry-run default |
| D22 | Active | Versioned Parquet export published through a CURRENT pointer |
| D23 | Active | Star schema: fact grain one row per complaint, four dimensions, Type 1 |
| D24 | Active | Rule-based fraud indicator, never a fraud label |
| D25 | Active | Airflow 3.4.0 standalone in one container, pipeline in an isolated venv |
| D26 | Active | CI: root workflow, two jobs, offline tests, committed sample |
| D27 | Active | Serving: SQL query files + runner + reconciliation checks |
| D28 | Active | Filesystem errors are clean pipeline failures (exit 1) |
| D29 | Active | Relative path settings resolve against `project/`, not the working directory |
| D30 | **Redaction withdrawn by D31**; no-deletion still active | Raw runs are compressed and never deleted; `zip_code` and `tags` are redacted after 14 days |
| D31 | Active | 14-day redaction withdrawn; raw data kept for the project's evaluation; read-only integrity monitoring |

---

## D10 — Kafka removed from the mandatory architecture (2026-12-01)

**Instructor feedback on the proposal (authoritative):**

> "1. Ingestion: Kafka is not required. Your project must work from start to finish without it.
> You can add it later as an extra."

**Decision.** The mandatory pipeline is raw zone → DuckDB directly. No Kafka broker, topics,
producer, consumer, dead-letter topic or Kafka Docker service is part of R1–R10. D4 and D6 are
superseded. The Kafka design notes are kept in `PROJECT_STATUS.md` history only as a possible
optional extension *after* R1–R10 are implemented and tested.

**Why this is also the better design for this source.** The CFPB API is polled once a day and
refreshes about once a day (`_meta.last_updated`). An internal event bus adds a broker, offsets
and a second delivery-semantics problem without changing data freshness. The raw zone already
gives replay (reload any run from disk) and decoupling (extraction and loading are separate
tasks).

## D11 — R3: full snapshot + deduplicating upsert (supersedes D5)

**Problem.** The source has `date_received` (when the CFPB received the complaint) but no
`updated_at`. Existing complaints do change after publication: `company_response` moves from
"In progress" to a closed value (12,186 complaints in scope were "In progress" on 2026-12-01),
and complaints are published with a lag of up to 15 days after receipt, so "new" rows can appear
with an *old* `date_received`. A `date_received` watermark would therefore miss both kinds of
change.

**Decision.** Follow the course exception: *when a source cannot reliably tell what changed, use
a full snapshot with deduplication.*

1. Every scheduled run extracts the **whole** project scope (D12), not the newest days.
2. Records are loaded into DuckDB keyed by `complaint_id`.
3. A deterministic content hash of the kept source fields decides: new id → insert; same id,
   different hash → update; same hash → no change. A rerun of an unchanged snapshot writes 0 rows.
4. A control table records each snapshot (run id, window, counts inserted/updated/unchanged,
   status). The latest successful snapshot time is recorded as *our* execution state, and is
   never presented as a source modification watermark.
5. `--since YYYY-MM-DD` reloads only a historical `date_received` period (a "backfill"
   snapshot). Because it does not cover the whole scope, it is never used to infer deletions.

**Why the proposal's 90-day window was dropped.** The R3 exception requires a full
snapshot to cover the entire scope, and the measurement below shows that this is affordable:
235 requests and about 5 minutes per run (measured), versus the 58 requests of the 90-day
window. The window design also needed a second, monthly job to catch old changes; a full
snapshot needs only one code path.

**Status.** Implemented and tested (Sprint 1 extraction, Sprint 2 loading; see D16–D20).

## D12 — Dataset scope

Defined in `configs/scope.toml`: products *Credit card*, *Checking or savings account*,
*Money transfer, virtual currency, or money service*, *Prepaid card*; `date_received` from
2025-12-01 to the last complete UTC day.

Measured on 2026-12-01 (live API, aggregations):

| Scope candidate (2025-12-01 … 2026-11-30) | Complaints | Requests @1,000 | Verdict |
|---|---|---|---|
| All products | 7,386,388 | 7,387 | Infeasible as a daily full snapshot |
| Credit reporting alone | 6,733,965 | 6,734 | Not payment fraud; dominates volume |
| **Four payment products (chosen)** | **234,917** | **235** | Feasible, contains all fraud issues |

The chosen scope contains the issues the stakeholder questions depend on, e.g. "Fraud or scam"
(11,479), "Unauthorized transactions or other transaction problem" (7,292) and "Problem with a
purchase shown on your statement" (33,060). It is not a convenience sample: it is the complete
population of published complaints for these products in this period.

Growth: about 20,000 complaints per month, so the snapshot reaches roughly 260k–280k rows by the
end of the course; still around 5–6 minutes per run.

## D13 — Pagination and page size

* `frm` (offset) cannot reach beyond 10,000 records (live API: HTTP 400 *"Ensure this value is
  less than or equal to 10000"*). A full snapshot therefore uses the `search_after` cursor with
  `sort=created_date_asc`; the cursor is `<epoch_ms>_<complaint_id>` from the last hit.
* The OpenAPI spec lists `size` max 100, but the live API serves `size=1000` (measured, also
  in November). 1,000 cuts the request count tenfold (235 instead of 2,350 requests), which is
  the gentler choice for the server. `size=10001` returns HTTP 424 (OpenSearch error).
  `page_size` is configurable (`CFPB_PAGE_SIZE`) and validated to 1–1000, so falling back to 100
  needs no code change.

## D14 — User-Agent

The consumerfinance.gov CDN answers **HTTP 403 "Access Denied"** to an unfamiliar User-Agent
such as `aie335-cfpb-pipeline/0.1` (measured 2026-12-01), but accepts
`python-requests/2.34.2 aie335-cfpb-pipeline/0.1`. The client keeps the honest library token and
appends the project name. It does not impersonate a browser. A 403 error message points at this
setting.

## D15 — Raw zone format

* Each page is stored exactly as the API sent it (`response.content`: the body after HTTP
  transport decoding such as gzip, never parsed and re-serialised). A unit test asserts byte
  equality, and a mutation that re-serialises the body makes two tests fail.
* Write to `<file>.tmp`, `fsync`, then `os.replace()` (atomic rename). Raw pages refuse to
  overwrite an existing file.
* `manifest.json` per run, rewritten after every page so an interrupted run is still traceable.
  Only `status = "success"` runs are loadable; `partial` (`--max-pages`) and `failed` runs never
  are.
* Raw responses contain `zip_code` and `tags`. They stay only in the raw zone (D9); the modelled
  layers drop them. A raw-zone retention policy will be implemented with the loader (Sprint 2).

## D16 — DuckDB schema and transaction boundary (Sprint 2)

DuckDB 1.5.5 (pinned). Three persistent tables in `warehouse/cfpb.duckdb`:

| Table | Grain | Purpose |
|---|---|---|
| `core.complaints` | one row per `complaint_id` (PRIMARY KEY) | latest known version of each complaint: the 12 kept source fields + `content_hash` + operational columns `first_loaded_run_id`, `last_changed_run_id`, `first_loaded_at`, `last_changed_at` |
| `ops.snapshot_runs` | one row per load attempt | control table: run id, window, mode, staged / inserted / updated / unchanged / absent counts, status (`success` / `failed`), error |
| `ops.quality_results` | one row per check per load or quality run | every check result, pass or fail, with failing-row count and examples |

A load is **one** DuckDB transaction: stage raw pages into a TEMP table → staging quality gate →
classify → `UPDATE` changed rows → `INSERT` new rows → core checks + reconciliation → insert the
`success` row into `ops.snapshot_runs` → `COMMIT`. Any exception (including a failed check)
issues `ROLLBACK`, so `core.complaints` and the success state are untouched; afterwards a separate
small transaction records a `failed` row for diagnosis. The success row is written inside the
same transaction as the data, so it can never exist without the data (or vice versa).

Why plain `UPDATE … FROM` + `INSERT … WHERE NOT EXISTS` instead of `MERGE`: DuckDB 1.5.5 does
support `MERGE INTO`, but the two-statement form makes the counts explicit, updates only rows
whose hash differs, and behaves the same on older DuckDB versions. Both run inside the same
transaction, so the result is atomic.

Before any SQL runs, `validate_manifest()` refuses a run that is not `success`, whose counts do
not add up, whose scope differs from `configs/scope.toml`, or whose page files are missing or
do not match the manifest size and SHA-256.

## D17 — Content hash

`content_hash = sha256(json_array([complaint_id, date_received, date_sent_to_company, product,
sub_product, issue, sub_issue, company, state, company_response, timely, submitted_via]))`,
compact JSON, UTF-8, values exactly as the API published them (strings, `null` for null).

* Fields are taken **by name** in a fixed order, so raw key order and whitespace cannot change
  the hash (tested with a pretty-printed, reordered, ASCII-escaped page).
* Operational metadata (run ids, load times, the search envelope, `_meta`) is excluded.
* Dropped fields (`zip_code`, `tags`, `company_public_response`) are excluded: a change only
  there does not touch the modelled row (tested).
* Computed in SQL during staging (`sha256(to_json([...]::VARCHAR[]))`); a Python reference
  implementation (`database.content_hash`) produces identical hashes for all 234,917 real
  records (0 mismatches, measured 2026-12-02).

## D18 — Absent complaints are counted, not deleted

If a complaint exists in `core` within the load window but is missing from the snapshot, it is
counted in `ops.snapshot_runs.absent_from_snapshot` and kept. The CFPB documents no deletion
semantics, and one missing record in one response is not evidence of withdrawal. A non-zero
count is a signal to investigate (e.g. with a second snapshot), not an automatic delete.

## D19 — Strict quality gate

Every check has zero tolerance. Accepted categorical values (`configs/accepted_values.toml`)
were taken from the complete 234,917-record snapshot plus the CFPB field reference, so a new
value means the source changed and the load stops until a person reviews it. This is
deliberate: silently admitting a new `company_response` category would distort Q3.

## D20 — No older-over-newer loads

Loading a run whose `run_id` is older than an already successfully loaded run is refused,
because it would overwrite newer complaint versions with older ones. `--allow-older` exists
only for a deliberate rollback. Reloading the same run requires `--reprocess` (otherwise the
command reports `skipped`).

## D21 — Raw-zone retention (implemented in Sprint 3: `cfpb-pipeline retention`)

_Superseded by D30 where it describes deleting runs. Compression and protection still apply._

Measured: one full snapshot = 148.4 MB (235 pages, ≈ 632 B per complaint); the scope grows by
≈ 20k complaints per month, i.e. ≈ +12.6 MB per snapshot per month. Keeping every daily
snapshot would cost ≈ 4.5 GB per month and ≈ 55 GB per year — not defensible on a laptop, and
it would keep `zip_code` / `tags` far longer than needed (KVKK minimisation; the proposal
promised a 14-day raw retention).

Strategy:

1. Keep successful **full** snapshots for **14 days** (≈ 2.1 GB uncompressed).
2. **Never** delete the run referenced by the newest successful load, nor the newest successful
   full snapshot, whatever their age.
3. Compress pages older than 1 day with gzip: measured ratio **11.3×** on 20 real pages
   (12.66 MB → 1.13 MB), bringing 14 days to ≈ 190 MB. The manifest SHA-256 stays defined over
   the original bytes, so `gunzip` restores and verifies them exactly.
4. `failed` / `partial` runs: delete their pages after 14 days, keep their manifests (a few KB)
   as diagnostics.
5. Deletion is a CLI command that is a dry run unless `--execute` is given, logs every action to
   `data/raw/cfpb/_retention_log.jsonl`, and never runs implicitly from `load`.

Implementation details (Sprint 3):
* Protected runs, never changed whatever their age: the run of the latest successful DuckDB load
  (read from `ops.snapshot_runs`; if the database cannot be opened read-only because a load holds
  it, the command aborts), the newest successful full snapshot, and any run whose manifest says
  `running`.
* Compression is verified before the original is removed: `.gz.tmp` → fsync → decompress and
  compare with the manifest SHA-256 → `os.replace` → delete `.json`. Reruns clean stray `.tmp`
  files, finish half-done pages and recreate corrupt `.gz` files. Manifests are never touched.
* `--restore RUN_ID` decompresses a run back to the exact original bytes (verified); the loader
  refuses a compressed run with a message pointing to `--restore`.
* `--as-of DATE` simulates the policy at a future date (dry run only).
* Real raw zone, 2026-12-02: dry run = 0 changes (all runs < 1 day old); simulated as of
  2026-12-05: gzip the 3-page demo run; as of 2026-12-20: delete its 3 pages. The full snapshot
  and the latest-loaded backfill run are protected. No destructive action was executed.

Reproducibility does not depend on keeping old raw snapshots: `core.complaints` keeps every
complaint ever loaded, and the source itself can be re-extracted.

## D8 (re-verified 2026-12-02) — Parquet partitioned by received month

Measured on the real export: 12 partitions of 14,580–23,425 complaints, 0.76–1.21 MB each
(zstd), 12.2 MB in total. Why month:

* Every stakeholder question is time-based (Q1 trend by month; Q2/Q3 over a period), so a month
  filter prunes whole directories (`received_month=YYYY-MM`, hive partitioning).
* ≈ 20k rows per month gives ~1 MB files: big enough to avoid the small-file problem, small
  enough that a one-month query reads one file. Daily partitions would be 365 files of ≈ 33 KB;
  company partitions would be 916 directories, most with a handful of rows; complaint_id would
  be one file per row.
* Months are immutable once a complaint is received (a complaint never moves month), and
  re-snapshots change rows only inside existing months, so the layout is stable.

## D22 — Versioned Parquet publication with a CURRENT pointer (Sprint 3)

`cfpb-pipeline export` writes `data/parquet/complaints/versions/_tmp-<id>/`, validates it
against `core.complaints` (row count, unique ids, partition month of every row, column types,
required fields, and a content fingerprint = sha256 over the ordered `complaint_id:content_hash`
pairs), writes `_export_manifest.json`, renames the folder to `versions/<id>`, and only then
replaces the one-line `CURRENT` file (temp file + `os.replace`). Older versions are pruned after
that (default: keep 2).

* **No directory is ever replaced.** On Windows, `os.replace` of a *file* maps to
  `MoveFileEx(MOVEFILE_REPLACE_EXISTING)`; NTFS performs it as one metadata operation on the
  same volume, but Windows does not formally document it as atomic, so the design does not rely
  on it: every version CURRENT can point to is complete and validated, and the previous version
  still exists when CURRENT changes.
* **Idempotent:** `export_id = <UTC time>-<fingerprint[:12]>`. If the fingerprint equals the
  published one the export is skipped; nothing is appended or duplicated. Rows are written in a
  fixed order, so a forced re-export is byte-identical (12/12 files had equal SHA-256 on the
  real data).
* **Interrupted export:** leaves only an unpublished `_tmp-*` folder, which the next export
  removes. Verified on the real data (crash after 5 of 12 partitions: CURRENT and the published
  files unchanged, readers still saw 234,917 rows).
* Single-writer assumption: exports are run by one process at a time (as Airflow will do with
  `max_active_runs=1`).

## D23 — Star schema design (Sprint 3)

`staging.stg_complaints` (from the published Parquet) → `marts.dim_date`, `marts.dim_company`,
`marts.dim_product_issue`, `marts.dim_geography`, `marts.fact_complaint`.

* **Fact grain: one row per CFPB complaint**; `complaint_id` is the primary key (degenerate
  dimension). Low-cardinality response attributes (`company_response`, `submitted_via`) stay on
  the fact as degenerate dimensions instead of tiny extra dimensions.
* **Measures** only where the source supports them: `complaint_count` (= 1), `days_to_company`
  (CFPB received → sent to company), and boolean flags taken 1:1 from source values
  (`is_timely_response`, `is_in_progress`, `has_monetary_relief`, `has_any_relief`). The source
  has **no company-response date and no money amounts**, so company response time and amounts
  are not modelled.
* **Keys:** `dim_date.date_key` = `YYYYMMDD` (smart, stable). Other surrogate keys are
  `row_number()` over the sorted business key: deterministic for a dataset (rebuilds are
  byte-identical) and always consistent because dimensions and fact are rebuilt together in one
  transaction. They are not meant to be stable identifiers across different datasets.
* **Unknown member:** `dim_geography.geography_key = 0` ("Not provided") for the 3,078
  complaints without a state, so no fact foreign key is NULL. `sub_issue` NULL is a real level of
  the CFPB taxonomy (the issue has no sub-issues), so it is kept as NULL in the business key and
  matched with `IS NOT DISTINCT FROM`.
* **dim_product_issue combines the four taxonomy levels** because issues depend on products
  (384 combinations); four separate dimensions would allow impossible combinations.
* **SCD:** Type 1 for company and product/issue (rebuilt from the current snapshot; the source
  publishes only the current company name and provides no change history, so Type 2 would have
  nothing reliable to track). Type 0 for geography (static reference data).
* **Execution:** `cfpb-pipeline build-models` runs the SQL files in a fixed order and the 18 SQL
  tests in `sql/tests/` inside ONE transaction; any failure rolls back, the previous marts
  stay. Every model is `CREATE OR REPLACE TABLE`, so rebuilding never appends.

## D24 — Fraud indicator, not a fraud label (Sprint 3)

`marts.ref_fraud_indicator_rules` maps exact CFPB issue / sub-issue values to
`fraud_indicator_category` (Fraud or scam; Unauthorized transaction; Identity theft or account
security; Purchase dispute; Other) and `is_fraud_related`. It describes **what the consumer
complained about**; the CFPB does not verify complaints, so it is never presented as confirmed
fraud. A purchase dispute is kept separate and `is_fraud_related = false`. Real data: Fraud or
scam 11,479; Unauthorized transaction 24,056; Identity theft or account security 416; Purchase
dispute 26,018; Other 172,948. Model test 17 fails if a rule stops matching any source value
(taxonomy drift).

## D25 — Airflow 3.4.0 in ONE container (`airflow standalone`) (Sprint 4)

`orchestration/docker-compose.yml` runs the official `apache/airflow:3.4.0-python3.12` image with
`airflow standalone` (api-server, scheduler, dag-processor, triggerer; LocalExecutor; SQLite
metadata in a named volume). Verified: `airflow config get-value core executor` = `LocalExecutor`.

* **Why one container:** one user, one DAG, `max_active_runs=1`, `max_active_tasks=1`; the official
  multi-service compose file (Postgres, Redis, Celery workers) would add infrastructure without any
  benefit here. Limitation: standalone/SQLite is not a production deployment.
* **Isolated pipeline venv:** the image adds `/opt/airflow/cfpb-venv` with `requirements/pipeline.txt`
  (duckdb 1.5.5, requests 2.34.2, …). The DAG calls `python -m cfpb_pipeline …` there, so Airflow's
  constraint set and the pipeline's pins never conflict, and the DAG contains no pipeline logic.
* **Bind mount** `project/ → /opt/project`: the same raw zone, DuckDB file and Parquet as the CLI on
  the host; code changes need no rebuild. Verified on Windows/Docker Desktop with the 148 MB snapshot
  and the 61 MB DuckDB file.
* **XCom** carries only the parsed CLI summary line (run id, counts, export id, retention summary),
  never data.
* **Schedule** `0 18 * * *` UTC (after the CFPB's ~12:00 US Eastern refresh), `catchup=False`
  (a full snapshot always covers the whole scope, so past intervals add nothing), `max_active_runs=1`
  (one DuckDB writer, no overlapping snapshots), task retries with exponential delay (extract: 2
  retries / 45 min timeout; others: 1 retry / 20 min; retention: 0), `dagrun_timeout` 2 h.
* `extract_mode = "reuse"` (DAG param) skips the API and reuses the newest successful raw snapshot;
  used for demos and reruns so the API is not called unnecessarily.
* The DAG is created paused; unpausing schedules the most recent interval immediately (Airflow
  behaviour), which performs one full API extraction. This happened once during Sprint 4 testing
  (run `scheduled__2026-12-01T18:00:00+00:00`, see PROJECT_STATUS).

## D26 — CI design (Sprint 4)

* Workflow at the **repository root** (`.github/workflows/ci.yml`): GitHub only reads workflows from
  there; all steps use `working-directory: project`.
* Two jobs: `pipeline` (Python 3.12, `requirements/ci.txt` exact lock, pytest, then the CLI pipeline
  on the committed sample) and `airflow-dag` (Airflow 3.4.0 with the official constraints file,
  DAG import/graph tests). Ordinary unit tests never install Airflow.
* Offline by construction: an autouse pytest fixture blocks `socket.connect`/`create_connection`;
  another clears `CFPB_*` variables and disables `.env` loading so tests are hermetic.
* Sample data: `data/samples/cfpb/…` (205 real CC0 complaints, 140 KB, selected deterministically by
  `scripts/make_sample.py`: 4 per month × product plus coverage of every fraud rule, every response,
  channel, untimely, NULL state / sub-issue, territory, military code; `zip_code` and `tags` nulled).

## D27 — Serving: SQL files + a thin runner (Sprint 4)

Queries live in `queries/NN_*.sql` against the marts; `cfpb-pipeline query NN` runs one,
`--explain [--analyze]` shows the DuckDB plan, `validate-analytics` reconciles every query with
independent counts (fact = core; Q1 sums to all non-"Other" complaints; Q2 company/state rows each
sum to the fact table without inflation; Q3 grand total and response categories add up) and exits 1
on a mismatch. Business rules in the queries: CFPB publication-lag rule (a month is complete
15 days after it ends), small-sample guards (MoM rates only when the base ≥ 20; ranking only for
entities with ≥ 100 complaints), relief rates over closed complaints only.

## D28 — Clean filesystem errors (Sprint 4)

`OSError` (disk full, permissions, a file where a directory is expected) is reported by the CLI as
`pipeline failed (filesystem): …` with exit code 1, so Airflow shows a readable error instead of a
traceback. Found by the DAG export-failure scenario.

## D29 — Relative paths resolve against `project/` (pre-release audit)

`CFPB_DATA_DIR`, `CFPB_DB_PATH` and `CFPB_RAW_DIR` may be relative (as in `.env.example`); they are
resolved against the project directory, not the current working directory. Before this, running
`cfpb-pipeline` from the repository root with such a `.env` would create `data/` and a database
outside `project/` (not covered by `project/.gitignore`). Absolute paths are unchanged; the CLI
`--db` option keeps normal shell semantics (relative to the current directory). Tests:
`tests/test_config.py`.

## D30 — Compress raw runs, redact `zip_code` / `tags` after 14 days, never delete (R10)

_The 14-day redaction, the redaction-before-compression order and the maintenance automation below were
withdrawn by D31 (2026-12-06). "No deletion" and verified compression still apply._

Proposal requirement N4 allows `zip_code` and `tags` in the raw zone for 14 days only. D21 planned to delete
whole runs after 14 days. That would lose raw records that `core.complaints` and the Parquet exports refer
to, and it would leave the two fields in the backups. Now:

* **Compression** (`retention --execute`): each page is checked against the manifest SHA-256 and size before
  compression, and again by decompressing the archive, before the `.json` original is removed. A run with
  invalid files stops everything before anything changes.
* **Redaction** (`redact --execute`): 14 days after a run's own creation time, `zip_code` and `tags` are removed
  from its pages. All other fields and all records stay, and the manifest hashes are regenerated. Protected
  runs are included.
* **Order:** a run is compressed only after its redaction, so it stays uncompressed for its first 14 days.
* **Automation:** the separate Airflow DAG `cfpb_raw_maintenance` (hourly, paused, report only by default), so a
  failed or paused extraction does not delay the 14-day limit. A lock file allows one maintenance run at a time.
* **Copies:** the same command handles backups and other copies (`CFPB_RAW_COPIES`, `--copy`). A redacted copy gets the same
  manifest as the redacted original. If any run in any copy has a problem, nothing is changed.
* **No deletion:** the deletion phase was removed on 2026-12-03. It was never run on real data.

Cost: about 13 MB per compressed full snapshot, i.e. ≈ 5 GB per year with a daily snapshot.

Limits: the DAG cannot reach copies outside the project folder; they are redacted from the host. Replaced files are not securely
erased from the disk.

Tests: `tests/test_retention.py`, `tests/test_retention_safety.py`, `tests/test_redaction.py`.

## D31 — Withdraw the 14-day redaction; keep raw data for the evaluation; monitor read-only (R10, 2026-12-06)

**Decision of the project owner (2026-12-06).** The project-defined 14-day field-level redaction of
`zip_code` and `tags` (D30) is withdrawn, so that daily ingestion can resume without a deadline-driven
operation on the raw data in the last two weeks before submission. This changes a rule this project set
for itself; no external legal or contractual requirement for it was found in the repository. It does
depart from the proposal's requirement N4 (14 days for these two fields in the raw zone), which is stated
here openly rather than hidden.

What changed:

* **Code:** `cfpb-pipeline redact` and `redaction.py` are removed; no command, DAG or scheduled task can
  remove `zip_code` or `tags` any more. The manifest field `redaction` stays readable only so that
  manifests written in the D30 rehearsals can still be read; nothing sets it.
* **Compression** no longer waits for a redaction: as before D30, a successful, unprotected run older than
  one day may be compressed by `retention --execute`, which is run by a person, never by a DAG. It is
  lossless and verified (`retention --restore` gives back the exact bytes).
* **`cfpb_raw_maintenance`** has no `execute` parameter and no redaction task. It runs two read-only tasks
  every hour: `check_raw` (`cfpb-pipeline check-raw`) and `retention_report` (dry run).
* **`check-raw`** (new, `integrity.py`): hashes every page of every run against its manifest, compares the
  copies listed in `CFPB_RAW_COPIES` with the raw zone, and fails (exit 1) on a damaged or missing page, a
  stuck run, an ingestion older than 26 h, or less than 5 GB of free disk space. A copy without manifests
  (a restore test) is checked page by page against the raw zone's manifest.
* **Windows task "AIE335 raw copies report"** runs `check-raw --require-copies` daily for the copies the
  container cannot see (D: backup, restore copies), without a console window, so that its exit code
  ("Last Result") is the real result.

What was preserved: every raw run, the D: backup, the restore copies, the retention log, DuckDB and the
Parquet exports. Redaction was never executed on real data (only on isolated rehearsal copies), so no
field had been removed and nothing needs to be restored.

What still protects the data: `zip_code`, `tags` and `company_public_response` never reach DuckDB, Parquet
or the marts (D9); the committed CI sample has them removed; the raw zone, backups, `.env` and logs are
git-ignored; there are no secrets (the API has none); no run is ever deleted automatically.

Lifecycle now: raw data is kept for the duration of the project and its evaluation. No automatic deletion
or field removal happens. **Open decision:** what happens to the raw zone and its copies after the
evaluation (delete, redact or keep) must be decided explicitly by the project owner; until then nothing
is removed.

Tests: `tests/test_integrity.py`, `tests/test_retention.py`, `tests/test_retention_safety.py`,
`tests/test_dag_static.py`, `orchestration/tests/test_dag_airflow.py`.
