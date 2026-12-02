"""Airflow DAG for the CFPB complaint pipeline (R6).

The DAG contains NO pipeline logic: every task runs the tested `cfpb-pipeline` CLI
(`python -m cfpb_pipeline ...`) in its own virtual environment (CFPB_PIPELINE_PYTHON), so
Airflow's dependency constraints and the pipeline's pinned versions never conflict. Tasks share
data through the mounted project directory (raw zone, DuckDB file, Parquet); XCom carries only
small metadata parsed from the CLI summary line (run id, counts, export id, retention summary).

Order (each task runs only if every upstream task succeeded, trigger rule all_success):
extract_snapshot -> validate_manifest -> load_duckdb -> run_quality_checks -> export_parquet
-> build_staging -> build_marts -> validate_analytics -> retention_dry_run

Run-time parameters (Trigger DAG w/ config):
  extract_mode  "api"  : extract a new snapshot from the CFPB API (scheduled default)
                "reuse": skip the API and use the newest successful raw snapshot (demos, reruns)
  since         optional YYYY-MM-DD: extract / reload only complaints received since that date
  data_dir, db_path, sql_dir, api_url, max_retries: optional overrides for sandboxed
                failure tests; empty = the defaults from the container environment
"""

from __future__ import annotations

import json
import logging
import os
import re
import subprocess
import threading
from datetime import timedelta

import pendulum
from airflow.sdk import DAG, Param, get_current_context, task
from airflow.sdk.exceptions import AirflowException

log = logging.getLogger("cfpb_pipeline.airflow")

PIPELINE_PYTHON = os.environ.get("CFPB_PIPELINE_PYTHON", "python")
PROJECT_DIR = os.environ.get("CFPB_PROJECT_DIR", "/opt/project")
# Small, fixed keys allowed into XCom (never datasets).
SUMMARY_RE = re.compile(r"^(?P<status>[a-z_]+): (?P<rest>.*)$")


def _overrides() -> dict[str, str]:
    """Environment overrides from DAG-run params (empty string = keep the container default)."""
    params = get_current_context()["params"]
    env = {}
    for param, var in (("data_dir", "CFPB_DATA_DIR"), ("db_path", "CFPB_DB_PATH"),
                       ("api_url", "CFPB_API_URL"), ("max_retries", "CFPB_MAX_RETRIES")):
        value = params.get(param)
        if value not in (None, ""):
            env[var] = str(value)
    return env


def run_cli(*args: str) -> dict:
    """Run `python -m cfpb_pipeline <args>`; log its output; return the parsed summary line.

    Raises AirflowException on a non-zero exit code, which fails the task (and lets Airflow
    retry it). The returned dict is small metadata only.
    """
    env = {**os.environ, "PYTHONPATH": os.path.join(PROJECT_DIR, "src"), **_overrides()}
    cmd = [PIPELINE_PYTHON, "-m", "cfpb_pipeline", *args]
    log.info("running: %s", " ".join(cmd))
    proc = subprocess.Popen(cmd, cwd=PROJECT_DIR, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                            text=True, bufsize=1)
    stdout_lines: list[str] = []
    reader = threading.Thread(target=lambda: stdout_lines.extend(proc.stdout), daemon=True)
    reader.start()
    err_tail: list[str] = []
    for line in proc.stderr:  # the CLI logs to stderr: stream it into the task log as it happens
        log.info("[cli] %s", line.rstrip())
        err_tail = (err_tail + [line.strip()])[-3:]
    returncode = proc.wait()
    reader.join()
    out_lines = [line.rstrip() for line in stdout_lines if line.strip()]
    for line in out_lines:
        log.info("[out] %s", line)
    if returncode != 0:
        raise AirflowException(f"`cfpb-pipeline {' '.join(args)}` exited with {returncode}: {' | '.join(err_tail)}")
    last = out_lines[-1] if out_lines else ""
    if last.startswith("{"):
        return json.loads(last)
    match = SUMMARY_RE.match(last)
    if not match:
        return {"output": last[-500:]}
    summary = {"status": match["status"]}
    for item in match["rest"].split():
        if "=" in item:
            key, value = item.split("=", 1)
            summary[key] = value
    return summary


def _notify_failure(context) -> None:
    ti = context["task_instance"]
    log.error("TASK FAILED dag=%s task=%s run=%s try=%s error=%s", ti.dag_id, ti.task_id, ti.run_id,
              ti.try_number, context.get("exception"))


default_args = {
    "owner": "aie335",
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=10),
    "execution_timeout": timedelta(minutes=20),
    "on_failure_callback": _notify_failure,
}

with DAG(
    dag_id="cfpb_complaint_pipeline",
    description="CFPB payment-product complaints: snapshot -> DuckDB -> quality -> Parquet -> star schema",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    schedule="0 18 * * *",  # 18:00 UTC daily, after the CFPB's ~12:00 US Eastern refresh
    catchup=False,  # a full snapshot always covers the whole scope; past runs add nothing
    max_active_runs=1,  # one writer: snapshots and DuckDB loads must never overlap
    max_active_tasks=1,
    dagrun_timeout=timedelta(hours=2),
    default_args=default_args,
    tags=["aie335", "cfpb"],
    params={
        "extract_mode": Param("api", enum=["api", "reuse"]),
        "since": Param("", type="string", description="optional YYYY-MM-DD"),
        "data_dir": Param("", type="string"),
        "db_path": Param("", type="string"),
        "sql_dir": Param("", type="string"),
        "api_url": Param("", type="string"),
        "max_retries": Param("", type="string"),
    },
    doc_md=__doc__,
) as dag:

    @task(retries=2, execution_timeout=timedelta(minutes=45))
    def extract_snapshot() -> dict:
        params = get_current_context()["params"]
        if params["extract_mode"] == "reuse":
            info = run_cli("validate-manifest")
            return {"mode": "reuse", "run_id": info["run_id"]}
        args = ["extract"] + (["--since", params["since"]] if params["since"] else [])
        info = run_cli(*args)
        manifest_path = info.get("output", "")
        match = re.search(r"run_id=(\d{8}T\d{6}Z)", manifest_path)
        if not match:
            raise AirflowException(f"extract did not report a manifest path: {manifest_path!r}")
        return {"mode": "api", "run_id": match.group(1), "manifest": manifest_path}

    @task
    def validate_manifest(snapshot: dict) -> dict:
        return run_cli("validate-manifest", "--run-id", snapshot["run_id"])

    @task(execution_timeout=timedelta(minutes=30))
    def load_duckdb(manifest: dict) -> dict:
        args = ["load", "--run-id", manifest["run_id"]]
        since = get_current_context()["params"]["since"]
        if since and manifest.get("snapshot_type") == "full":
            args += ["--since", since]
        return run_cli(*args)

    @task
    def run_quality_checks(load: dict) -> dict:
        return run_cli("quality")

    @task
    def export_parquet(quality: dict) -> dict:
        return run_cli("export")

    @task
    def build_staging(export: dict) -> dict:
        return run_cli("build-models", "--layer", "staging")

    @task
    def build_marts(staging: dict) -> dict:
        sql_dir = get_current_context()["params"]["sql_dir"]
        return run_cli("build-models", "--layer", "marts", *(["--sql-dir", sql_dir] if sql_dir else []))

    @task
    def validate_analytics(marts: dict) -> dict:
        return run_cli("validate-analytics")

    @task(retries=0)
    def retention_dry_run(analytics: dict) -> dict:
        # DRY RUN ONLY. Destructive retention (--execute) is a manually authorised operation and is
        # deliberately not reachable from this DAG.
        summary = run_cli("retention", "--json")
        if summary.get("mode") != "dry_run":
            raise AirflowException("retention did not run in dry-run mode")
        log.info("retention dry run: %d runs inspected, %d files would be compressed, %d deleted, "
                 "protected=%s, invalid=%s", summary["runs_inspected"], summary["files_to_compress"],
                 summary["files_to_delete"], summary["protected_runs"], summary["invalid_files"])
        if summary["invalid_files"]:
            raise AirflowException(f"raw zone has invalid files: {summary['invalid_files']}")
        return summary

    snapshot = extract_snapshot()
    manifest = validate_manifest(snapshot)
    loaded = load_duckdb(manifest)
    quality = run_quality_checks(loaded)
    exported = export_parquet(quality)
    staging = build_staging(exported)
    marts = build_marts(staging)
    analytics = validate_analytics(marts)
    retention_dry_run(analytics)
