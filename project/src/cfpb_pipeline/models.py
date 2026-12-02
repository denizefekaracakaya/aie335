"""Build the SQL models (R8): staging -> marts, then run the model tests, in ONE transaction.

The SQL lives in project/sql/ (staging/, marts/, tests/); this module only runs it in a fixed,
deterministic order. Every model uses CREATE OR REPLACE TABLE, so a rebuild never appends.
If any model or test fails, the transaction is rolled back and the previous marts stay as
they were. Test results are stored in ops.quality_results (stage = 'models').
"""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

import duckdb

from .config import PROJECT_ROOT
from .database import init_schema
from .parquet import FINGERPRINT_SQL, MANIFEST_NAME, current_export, dataset_root, parquet_glob
from .quality import CheckResult, save_results

log = logging.getLogger(__name__)

SQL_DIR = PROJECT_ROOT / "sql"

# Build order (dependencies flow top to bottom).
STAGING_FILES: tuple[str, ...] = ("staging/stg_complaints.sql",)
MART_FILES: tuple[str, ...] = (
    "marts/ref_fraud_indicator_rules.sql",
    "marts/dim_date.sql",
    "marts/dim_company.sql",
    "marts/dim_product_issue.sql",
    "marts/dim_geography.sql",
    "marts/fact_complaint.sql",
)
MODEL_FILES: tuple[str, ...] = STAGING_FILES + MART_FILES
# Model tests that only need the staging layer; every other test in sql/tests/ checks the marts.
STAGING_TESTS = frozenset({"03_staging_reconciles_with_core"})
LAYERS = ("all", "staging", "marts")


class ModelError(RuntimeError):
    """A model failed to build or a model test failed; the build was rolled back."""


@dataclass(frozen=True)
class BuildResult:
    build_id: str
    export_dir: Path
    row_counts: dict[str, int]
    tests: list[CheckResult]


def _check_export_is_current(con: duckdb.DuckDBPyConnection, export_dir: Path) -> None:
    """The published export must contain exactly the current core.complaints (fingerprint match)."""
    manifest = json.loads((export_dir / MANIFEST_NAME).read_text(encoding="utf-8"))
    core_fp = con.execute(FINGERPRINT_SQL.format(rel="core.complaints")).fetchone()[0]
    if manifest.get("content_fingerprint") != core_fp:
        raise ModelError(
            f"published export {export_dir.name} does not match the current core.complaints "
            "(stale export); run `cfpb-pipeline export` after every load"
        )


def build_models(
    con: duckdb.DuckDBPyConnection, data_dir: Path, sql_dir: Path = SQL_DIR, layer: str = "all"
) -> BuildResult:
    """Build `layer` (all | staging | marts) and run the tests that belong to it."""
    if layer not in LAYERS:
        raise ModelError(f"unknown layer {layer!r}; expected one of {LAYERS}")
    init_schema(con)
    export_dir = current_export(dataset_root(data_dir))
    if export_dir is None:
        raise ModelError("no published Parquet export; run `cfpb-pipeline export` first")
    if layer in ("all", "staging"):
        _check_export_is_current(con, export_dir)
    files = {"all": MODEL_FILES, "staging": STAGING_FILES, "marts": MART_FILES}[layer]
    started = datetime.now(timezone.utc).replace(tzinfo=None)
    build_id = f"models[{layer}]@{started:%Y%m%dT%H%M%S%fZ}"
    tests: list[CheckResult] = []

    con.execute("SET VARIABLE parquet_glob = ?", [parquet_glob(export_dir)])
    con.execute("BEGIN TRANSACTION")
    try:
        con.execute("CREATE SCHEMA IF NOT EXISTS staging; CREATE SCHEMA IF NOT EXISTS marts;")
        counts: dict[str, int] = {}
        if layer == "marts" and con.execute(
                "SELECT count(*) FROM duckdb_tables() WHERE schema_name = 'staging' AND table_name = 'stg_complaints'"
        ).fetchone()[0] == 0:
            raise ModelError("staging.stg_complaints does not exist; build the staging layer first")
        for rel in files:
            path = sql_dir / rel
            con.execute(path.read_text(encoding="utf-8"))
            table = f"{path.parent.name}.{path.stem}"
            counts[table] = con.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
            log.info("model %-36s built: %d rows", table, counts[table])

        test_paths = sorted((sql_dir / "tests").glob("*.sql"))
        if layer == "staging":
            test_paths = [t for t in test_paths if t.stem in STAGING_TESTS]
        elif layer == "marts":
            test_paths = [t for t in test_paths if t.stem not in STAGING_TESTS]
        for path in test_paths:
            failing, detail = con.execute(path.read_text(encoding="utf-8")).fetchone()
            ok = failing == 0
            tests.append(CheckResult(name=path.stem, stage="models", passed=ok, failing_rows=int(failing),
                                     detail=f"ok - no {detail}" if ok else f"{failing}: {detail}"))
            (log.info if ok else log.error)("model test %s %s (%d failing rows)", "PASS" if ok else "FAIL",
                                            path.stem, failing)
        failed = [t for t in tests if not t.passed]
        if failed:
            raise ModelError("model tests failed: " + "; ".join(f"{t.name}: {t.detail}" for t in failed))
        save_results(con, build_id, tests, datetime.now(timezone.utc).replace(tzinfo=None))
        con.execute("COMMIT")
    except Exception as exc:
        con.execute("ROLLBACK")
        log.error("model build %s FAILED and was rolled back: %s", build_id, exc)
        if tests:
            con.execute("BEGIN TRANSACTION")
            save_results(con, build_id + " (failed)", tests, datetime.now(timezone.utc).replace(tzinfo=None))
            con.execute("COMMIT")
        if isinstance(exc, ModelError):
            raise
        raise ModelError(f"{type(exc).__name__}: {exc}") from exc

    log.info("model build %s: SUCCESS - %d models, %d/%d tests passed, source export %s",
             build_id, len(counts), len(tests), len(tests), export_dir.name)
    return BuildResult(build_id, export_dir, counts, tests)
