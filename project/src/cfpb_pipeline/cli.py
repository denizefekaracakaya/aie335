"""Command-line entry point: `cfpb-pipeline <command>` or `python -m cfpb_pipeline <command>`.

Commands: extract, validate-manifest, db-init, load, quality, export, build-models, query,
validate-analytics, retention, redact, stats. Summary lines are printed as `status: key=value ...` so an
orchestrator can read small metadata from the last line of stdout.
Exit codes: 0 success, 1 pipeline failure (extraction, load or a data quality check), 2 invalid
arguments or configuration.
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
from dataclasses import replace
from datetime import date
from pathlib import Path

import duckdb

from .api_client import ApiError
from .config import DEFAULT_ACCEPTED_VALUES_FILE, DEFAULT_SCOPE_FILE, ConfigError, Scope, Settings, resolve_window
from .database import connect, init_schema
from .extraction import ExtractionError, extract_snapshot
from .quality import AcceptedValues, QualityError
from .models import ModelError, build_models
from .parquet import ExportError, export_parquet
from .redaction import execute_redaction, format_redaction, plan_redaction
from .retention import (RetentionError, cutoffs, downstream_dependencies, execute_plan, format_plan, parse_as_of,
                        plan_retention, protected_from_db, restore_run, summarize, utc_now)
from .serving import AnalyticsError, explain, format_table, resolve_query, run_query, run_validation
from .snapshot import LoadError, check_core, find_run, load_snapshot, stats, validate_manifest


def _date(value: str) -> date:
    try:
        return date.fromisoformat(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"expected YYYY-MM-DD, got {value!r}") from exc


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="cfpb-pipeline", description="CFPB complaint pipeline")
    parser.add_argument("--log-level", default="INFO", choices=["DEBUG", "INFO", "WARNING", "ERROR"])
    parser.add_argument("--scope-file", type=Path, default=DEFAULT_SCOPE_FILE)
    parser.add_argument("--accepted-values-file", type=Path, default=DEFAULT_ACCEPTED_VALUES_FILE)
    parser.add_argument("--db", type=Path, help="DuckDB file (default warehouse/cfpb.duckdb or CFPB_DB_PATH)")
    sub = parser.add_subparsers(dest="command", required=True)

    ex = sub.add_parser("extract", help="extract a snapshot of the scope into the raw zone")
    ex.add_argument("--since", type=_date, help="reload only complaints received on/after this date (backfill)")
    ex.add_argument("--until", type=_date, help="last received date to include (default: yesterday, UTC)")
    ex.add_argument("--page-size", type=int, help="records per request (default 1000)")
    ex.add_argument("--max-pages", type=int, help="stop after N pages; the run is marked PARTIAL (smoke tests)")

    sub.add_parser("db-init", help="create the DuckDB schemas and tables (idempotent)")

    ld = sub.add_parser("load", help="load a successful raw snapshot into DuckDB (upsert by complaint_id)")
    ld.add_argument("--run-id", help="extraction run to load (default: newest successful run)")
    ld.add_argument("--since", type=_date,
                    help="load only complaints received on/after this date from the snapshot (backfill)")
    ld.add_argument("--reprocess", action="store_true", help="load again even if this run was already loaded")
    ld.add_argument("--allow-older", action="store_true",
                    help="allow loading a run older than the newest loaded run (deliberate rollback)")

    sub.add_parser("quality", help="run the data quality checks on core.complaints; exit 1 on any failure")

    exp = sub.add_parser("export", help="export core.complaints to month-partitioned Parquet and publish it")
    exp.add_argument("--force", action="store_true", help="export even if the data did not change")
    exp.add_argument("--keep-versions", type=int, default=2, help="published versions to keep (default 2)")

    vm = sub.add_parser("validate-manifest", help="verify a raw run is complete and untampered (no database access)")
    vm.add_argument("--run-id", help="extraction run (default: newest successful run)")

    bm = sub.add_parser("build-models", help="build staging + star schema from the published Parquet export and test it")
    bm.add_argument("--layer", choices=["all", "staging", "marts"], default="all")
    bm.add_argument("--sql-dir", type=Path, help="alternative SQL model directory (default: project/sql)")

    qy = sub.add_parser("query", help="run an analytical query from queries/ (e.g. 01) and print the result")
    qy.add_argument("name", help="query number or file stem, e.g. 01 or 01_monthly_fraud_complaint_trends")
    qy.add_argument("--limit", type=int, default=40, help="rows to print (default 40)")
    qy.add_argument("--explain", action="store_true", help="print the DuckDB EXPLAIN plan instead")
    qy.add_argument("--analyze", action="store_true", help="with --explain: EXPLAIN ANALYZE (executes the query)")

    sub.add_parser("validate-analytics", help="run all queries and reconcile their totals with the fact table")

    ret = sub.add_parser("retention", help="raw-zone retention: DRY RUN unless --execute is given")
    ret.add_argument("--execute", action="store_true",
                     help="apply ONE phase: verified gzip of eligible runs (default: dry run); never deletes")
    ret.add_argument("--delete", action="store_true",
                     help="with --execute: the deletion phase only (never compresses); needs --backup-dir")
    ret.add_argument("--backup-dir", type=Path,
                     help="independent copy of the raw zone (same layout) that every deleted page is verified in")
    ret.add_argument("--run-id", action="append", dest="only_runs", metavar="RUN_ID",
                     help="act only on this run (repeatable); every other run is kept as it is")
    ret.add_argument("--estimate", action="store_true",
                     help="dry run: compute the exact gzip size of every page to report the space saving")
    ret.add_argument("--keep-days", type=int, default=14)
    ret.add_argument("--compress-after-days", type=int, default=1)
    ret.add_argument("--as-of", help="evaluate the policy as of this UTC date/time (dry-run simulation)")
    ret.add_argument("--restore", metavar="RUN_ID", help="decompress a compressed run back to its original bytes")
    ret.add_argument("--json", action="store_true", help="also print a one-line JSON summary (for Airflow)")

    red = sub.add_parser("redact", help="remove zip_code and tags from runs older than 14 days: DRY RUN unless --execute")
    red.add_argument("--execute", action="store_true", help="rewrite the expired pages (cannot be undone)")
    red.add_argument("--copy", action="append", type=Path, default=[], metavar="DIR",
                     help="also handle this copy of the raw zone, e.g. a backup (repeatable)")
    red.add_argument("--as-of", help="evaluate the expiry as of this UTC date/time (dry run only)")

    st = sub.add_parser("stats", help="show table counts and recent load attempts")
    st.add_argument("--limit", type=int, default=10)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    for stream in (sys.stdout, sys.stderr):  # EXPLAIN plans and company names are not cp1252-safe
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8", errors="replace")
    logging.basicConfig(
        level=args.log_level,
        format="%(asctime)s %(levelname)-7s %(name)s: %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S",
    )
    log = logging.getLogger("cfpb_pipeline")
    try:
        settings = Settings.from_env()
        if args.db:
            settings = replace(settings, db_path=args.db)
        scope = Scope.load(args.scope_file)

        if args.command == "extract":
            if args.page_size:
                settings = replace(settings, page_size=args.page_size)
                settings.validate()
            if args.max_pages is not None and args.max_pages < 1:
                raise ConfigError("--max-pages must be >= 1")
            since, until = resolve_window(scope, args.since, args.until)
            result = extract_snapshot(settings, scope, since, until, max_pages=args.max_pages)
            print(result.manifest_path)
            return 0

        if args.command == "retention":
            if args.restore:
                path = find_run(settings.raw_dir, args.restore)
                n = restore_run(path)
                print(f"restored {n} pages of {args.restore}")
                return 0
            if args.execute and args.as_of:
                raise ConfigError("--as-of is only allowed for dry runs")
            if (args.delete or args.backup_dir) and not args.execute:
                raise ConfigError("--delete / --backup-dir only make sense with --execute")
            if args.delete and not args.backup_dir:
                raise ConfigError("--delete needs --backup-dir (a verified independent copy of the raw zone)")
            if args.delete and not settings.db_path.exists():
                raise ConfigError(f"--delete needs the DuckDB file {settings.db_path} to check downstream dependencies")
            now = parse_as_of(args.as_of) if args.as_of else utc_now()
            protected = protected_from_db(settings.db_path)
            deps = downstream_dependencies(settings.db_path, settings.data_dir)
            plans = plan_retention(settings.raw_dir, protected, now, args.keep_days, args.compress_after_days,
                                   dependencies=deps, estimate=args.estimate and not args.execute)
            if args.only_runs:
                unknown = set(args.only_runs) - {p.run_id for p in plans}
                if unknown:
                    raise ConfigError(f"--run-id: no such run(s) {sorted(unknown)}")
                for p in plans:
                    if p.run_id not in args.only_runs and p.decision != "keep":
                        p.decision, p.reason, p.files, p.bytes, p.bytes_after = \
                            "keep", f"not selected by --run-id (policy: {p.decision})", [], 0, None
            summary = summarize(plans, protected)
            action = "delete" if args.delete else "compress"
            # All protected runs (latest DuckDB load + newest full snapshot), not only the DB one.
            print((f"EXECUTING phase {action!r}" if args.execute else "DRY RUN (nothing changed; add --execute to apply)")
                  + f" - policy as of {now:%Y-%m-%dT%H:%M:%SZ}, keep {args.keep_days} days, "
                  f"compress after {args.compress_after_days} day(s), "
                  f"protected: {summary['protected_runs'] or 'none'}")
            print(f"cutoffs: {cutoffs(now, args.keep_days, args.compress_after_days)}")
            print(format_plan(plans))
            if summary["bytes_saved_estimate"] is not None:
                print(f"estimated space saving: {summary['bytes_saved_estimate']} bytes")
            if args.execute:
                execute_plan(settings.raw_dir, plans, now, action=action, backup_dir=args.backup_dir)
            if args.json:
                print(json.dumps({"mode": f"execute_{action}" if args.execute else "dry_run", **summary},
                                 sort_keys=True))
            return 0

        if args.command == "redact":
            if args.execute and args.as_of:
                raise ConfigError("--as-of is only allowed for dry runs")
            now = parse_as_of(args.as_of) if args.as_of else utc_now()
            roots = [settings.raw_dir, *args.copy]
            if args.execute:
                plans = execute_redaction(roots, now, log_dir=settings.raw_dir)
            else:
                plans = [p for root in roots for p in plan_redaction(root, now)]
            print(("EXECUTED" if args.execute else "DRY RUN (nothing changed)") + f" - as of {now:%Y-%m-%dT%H:%M:%SZ}")
            print(format_redaction(plans))
            return 1 if any(p.state == "blocked" for p in plans) else 0

        if args.command == "validate-manifest":
            run_path = find_run(settings.raw_dir, args.run_id)
            m = validate_manifest(run_path, scope)
            print(f"valid: run_id={m.run_id} snapshot_type={m.snapshot_type} records={m.record_count} "
                  f"pages={len(m.pages)} window={m.window_start}..{m.window_end} manifest={run_path / 'manifest.json'}")
            return 0

        accepted = AcceptedValues.load(scope.products, args.accepted_values_file)
        con = connect(settings.db_path)
        try:
            if args.command == "db-init":
                init_schema(con)
                log.info("db-init: schemas core and ops ready in %s", settings.db_path)
                return 0
            if args.command == "load":
                run_path = find_run(settings.raw_dir, args.run_id)
                result = load_snapshot(con, run_path, scope, accepted, since=args.since,
                                       reprocess=args.reprocess, allow_older=args.allow_older)
                print(f"{result.status}: load_id={result.load_id} staged={result.staged_rows} "
                      f"inserted={result.inserted} updated={result.updated} unchanged={result.unchanged} "
                      f"absent={result.absent_from_snapshot} core_rows={result.core_rows_after}")
                return 0
            if args.command == "quality":
                results = check_core(con, scope, accepted)
                failed = [r for r in results if not r.passed]
                print(f"quality: {len(results) - len(failed)}/{len(results)} checks passed")
                return 1 if failed else 0
            if args.command == "export":
                result = export_parquet(con, settings.data_dir, source_db=settings.db_path,
                                        force=args.force, keep_versions=args.keep_versions)
                print(f"{result.status}: export_id={result.export_id} records={result.records} "
                      f"partitions={result.partitions} manifest={result.manifest_path}")
                return 0
            if args.command == "build-models":
                kwargs = {"sql_dir": args.sql_dir} if args.sql_dir else {}
                built = build_models(con, settings.data_dir, layer=args.layer, **kwargs)
                for table, n in built.row_counts.items():
                    print(f"{table}: {n} rows")
                passed = sum(t.passed for t in built.tests)
                print(f"built: layer={args.layer} export_id={built.export_dir.name} "
                      f"tests_passed={passed}/{len(built.tests)} "
                      + " ".join(f"{t}={n}" for t, n in built.row_counts.items()))
                return 0
            if args.command == "query":
                path = resolve_query(args.name)
                if args.explain:
                    print(explain(con, path, analyze=args.analyze))
                else:
                    columns, rows = run_query(con, path)
                    print(format_table(columns, rows, args.limit))
                    print(f"query: name={path.stem} rows={len(rows)}")
                return 0
            if args.command == "validate-analytics":
                results = run_validation(con)
                print(f"analytics: checks_passed={len(results)}/{len(results)}")
                return 0
            if args.command == "stats":
                print(stats(con, args.limit))
                return 0
        finally:
            con.close()
    except ConfigError as exc:
        log.error("configuration error: %s", exc)
        return 2
    except QualityError as exc:
        log.error("data quality checks failed, pipeline stopped: %s", exc)
        return 1
    except (ExtractionError, ApiError, LoadError, ExportError, ModelError, RetentionError, AnalyticsError,
            duckdb.Error) as exc:
        log.error("pipeline failed: %s", exc)
        return 1
    except OSError as exc:  # disk full, permissions, a file where a directory is expected, ...
        log.error("pipeline failed (filesystem): %s: %s", type(exc).__name__, exc)
        return 1
    return 2


if __name__ == "__main__":
    sys.exit(main())
