"""DuckDB schema, staging of raw pages, and the canonical content hash.

Schemas
  core.complaints      one row per complaint_id: the latest known version of each complaint
                       (only the fields kept by the data dictionary, plus operational columns)
  ops.snapshot_runs    control table: one row per load attempt (success or failed)
  ops.quality_results  one row per data quality check per load / quality run

Timestamps are stored as TIMESTAMP holding UTC wall time (the API sends "...Z" values).
"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any, Mapping, Sequence

import duckdb

# Source fields kept in the modelled layers (docs/DATA_DICTIONARY.md). Their ORDER defines the
# canonical form of the content hash: never reorder, only append (and accept that appending
# changes every hash once).
HASH_FIELDS: tuple[str, ...] = (
    "complaint_id",
    "date_received",
    "date_sent_to_company",
    "product",
    "sub_product",
    "issue",
    "sub_issue",
    "company",
    "state",
    "company_response",
    "timely",
    "submitted_via",
)

TS_FORMAT = "%Y-%m-%dT%H:%M:%S.%gZ"  # e.g. 2026-11-30T22:07:30.000Z (measured format)

SCHEMA_SQL = """
CREATE SCHEMA IF NOT EXISTS core;
CREATE SCHEMA IF NOT EXISTS ops;

CREATE TABLE IF NOT EXISTS core.complaints (
    complaint_id          VARCHAR PRIMARY KEY,   -- source business key
    date_received         TIMESTAMP NOT NULL,    -- source, UTC; NOT a modification time
    date_sent_to_company  TIMESTAMP,             -- source, UTC
    product               VARCHAR NOT NULL,      -- source
    sub_product           VARCHAR,               -- source
    issue                 VARCHAR,               -- source
    sub_issue             VARCHAR,               -- source
    company               VARCHAR,               -- source
    state                 VARCHAR,               -- source
    company_response      VARCHAR,               -- source
    timely                VARCHAR,               -- source ("Yes"/"No", kept as published)
    submitted_via         VARCHAR,               -- source
    content_hash          VARCHAR NOT NULL,      -- derived: sha256 of the canonical kept fields
    first_loaded_run_id   VARCHAR NOT NULL,      -- operational: extraction run that inserted it
    last_changed_run_id   VARCHAR NOT NULL,      -- operational: run that last changed its content
    first_loaded_at       TIMESTAMP NOT NULL,    -- operational (UTC)
    last_changed_at       TIMESTAMP NOT NULL     -- operational (UTC)
);

CREATE TABLE IF NOT EXISTS ops.snapshot_runs (
    load_id               VARCHAR PRIMARY KEY,   -- <run_id>@<load start>
    run_id                VARCHAR NOT NULL,      -- extraction run (raw zone folder)
    status                VARCHAR NOT NULL,      -- success | failed
    snapshot_type         VARCHAR,               -- full | backfill (from the manifest)
    load_mode             VARCHAR,               -- full | since (--since on load)
    scope_name            VARCHAR,
    window_start          DATE,                  -- effective date_received window of this load
    window_end            DATE,
    manifest_path         VARCHAR,
    manifest_record_count BIGINT,
    staged_rows           BIGINT,
    inserted              BIGINT,
    updated               BIGINT,
    unchanged             BIGINT,
    absent_from_snapshot  BIGINT,                -- in core and in the window, but not in this snapshot
    core_rows_after       BIGINT,
    source_last_updated   VARCHAR,               -- _meta.last_updated reported by the API
    started_at            TIMESTAMP NOT NULL,
    finished_at           TIMESTAMP,
    error                 VARCHAR
);

CREATE TABLE IF NOT EXISTS ops.quality_results (
    check_run_id   VARCHAR NOT NULL,             -- load_id, or quality@<time> for standalone runs
    stage          VARCHAR NOT NULL,             -- staging | core
    check_name     VARCHAR NOT NULL,
    passed         BOOLEAN NOT NULL,
    failing_rows   BIGINT NOT NULL,
    detail         VARCHAR,
    checked_at     TIMESTAMP NOT NULL
);
"""


def connect(db_path: Path) -> duckdb.DuckDBPyConnection:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    return duckdb.connect(str(db_path))


def init_schema(con: duckdb.DuckDBPyConnection) -> None:
    con.execute(SCHEMA_SQL)


def canonical_values(source: Mapping[str, Any]) -> list[str | None]:
    """Kept fields in fixed order, as the strings the API published (None for null/missing)."""
    return [None if source.get(f) is None else str(source.get(f)) for f in HASH_FIELDS]


def content_hash(source: Mapping[str, Any]) -> str:
    """Reference implementation of the content hash (the SQL in STAGE_SQL must match it).

    Canonical form = compact JSON array of the kept field values in HASH_FIELDS order. Because
    values are looked up by name, the key order and whitespace of the raw JSON do not matter;
    operational metadata (run ids, load times, the search envelope) is never part of it.
    """
    canonical = json.dumps(canonical_values(source), separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _hash_sql() -> str:
    fields = ", ".join(f"src->>'{f}'" for f in HASH_FIELDS)
    return f"sha256(to_json([{fields}]::VARCHAR[]))"


# Staging: read the raw page files (exactly the ones listed in the manifest), unnest the hits
# and keep the raw strings next to their parsed values so quality checks can see bad input.
STAGE_SQL = f"""
CREATE OR REPLACE TEMP TABLE stg_complaints AS
WITH pages AS (
    SELECT filename, content FROM read_text($files)
), hits AS (
    SELECT filename, unnest(json_extract(content, '$.hits.hits[*]._source')) AS src FROM pages
)
SELECT
    src->>'complaint_id'                                   AS complaint_id,
    src->>'date_received'                                  AS date_received_raw,
    src->>'date_sent_to_company'                           AS date_sent_to_company_raw,
    try_strptime(src->>'date_received', '{TS_FORMAT}')        AS date_received,
    try_strptime(src->>'date_sent_to_company', '{TS_FORMAT}') AS date_sent_to_company,
    src->>'product'                                        AS product,
    src->>'sub_product'                                    AS sub_product,
    src->>'issue'                                          AS issue,
    src->>'sub_issue'                                      AS sub_issue,
    src->>'company'                                        AS company,
    src->>'state'                                          AS state,
    src->>'company_response'                               AS company_response,
    src->>'timely'                                         AS timely,
    src->>'submitted_via'                                  AS submitted_via,
    {_hash_sql()}                                          AS content_hash,
    filename                                               AS raw_file
FROM hits
"""


def stage_pages(con: duckdb.DuckDBPyConnection, files: Sequence[Path]) -> int:
    """(Re)create TEMP table stg_complaints from raw page files; return its row count."""
    con.execute(STAGE_SQL, {"files": [str(f) for f in files]})
    return con.execute("SELECT count(*) FROM stg_complaints").fetchone()[0]
