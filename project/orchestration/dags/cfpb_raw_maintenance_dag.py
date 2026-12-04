"""Airflow DAG for raw-data maintenance (R10, decision D30): redact expired runs, then compress them.

Separate from `cfpb_complaint_pipeline`, so a failed or paused extraction never delays the 14-day limit.

REPORT ONLY: scheduled runs never change anything, and the default of `execute` stays False. A real
redaction cannot be undone, so it needs its own explicit approval each time. The DAG is created paused.

redact_expired -> compress_raw: compression starts only if the redaction and its checks succeeded.

The container only sees the project folder. Copies elsewhere (backups, restore tests) are reported in
the log of `redact_expired` as NOT REACHABLE and must be handled by `cfpb-pipeline redact` on the host.
"""

from __future__ import annotations

import os
from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Param

PROJECT_DIR = os.environ.get("CFPB_PROJECT_DIR", "/opt/project")
CLI = f"{os.environ.get('CFPB_PIPELINE_PYTHON', 'python')} -m cfpb_pipeline"
EXECUTE = "{{ ' --execute' if params.execute else '' }}"

with DAG(
    dag_id="cfpb_raw_maintenance",
    description="Remove zip_code and tags from raw runs after 14 days, then compress them",
    start_date=pendulum.datetime(2026, 12, 4, tz="UTC"),
    schedule="30 * * * *",  # hourly, so a run is redacted at most about an hour after it expires
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    dagrun_timeout=timedelta(hours=2),
    default_args={
        "owner": "aie335",
        "retries": 0,  # a failure needs a person; the next scheduled run continues an interrupted redaction
        "execution_timeout": timedelta(minutes=55),
        "cwd": PROJECT_DIR,
        "env": {"PYTHONPATH": f"{PROJECT_DIR}/src", "PYTHONDONTWRITEBYTECODE": "1"},
        "append_env": True,
    },
    tags=["aie335", "cfpb"],
    params={"execute": Param(False, type="boolean", description="false: report only; true: really change the raw data")},
    doc_md=__doc__,
) as dag:
    redact_expired = BashOperator(task_id="redact_expired", bash_command=f"{CLI} redact{EXECUTE}")
    compress_raw = BashOperator(task_id="compress_raw", bash_command=f"{CLI} retention --json{EXECUTE}")
    redact_expired >> compress_raw
