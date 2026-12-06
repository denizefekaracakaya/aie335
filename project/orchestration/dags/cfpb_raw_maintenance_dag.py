"""Airflow DAG for raw-data observability (R10, decision D31). READ ONLY: it never changes a file.

D31 withdrew the 14-day redaction of `zip_code` and `tags` (D30). This DAG used to prepare it; it now
only reports, every hour, and fails visibly when something is wrong:

  check_raw         every page of every run against its manifest SHA-256, freshness of the newest
                    successful extraction (fails if older than 26 h: computer, Docker or scheduler
                    was off, or the extraction failed), stuck "running" runs, free disk space.
  retention_report  dry run of the compression policy: what `cfpb-pipeline retention --execute`
                    would compress if a person ran it. Nothing is compressed from here.

The two tasks are independent, so a stale ingestion does not hide the retention report. The
container sees only the project folder; copies elsewhere (backups, restore tests) are checked by
the Windows task "AIE335 raw copies report" on the host (`cfpb-pipeline check-raw --require-copies`).
"""

from __future__ import annotations

import os
from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

PROJECT_DIR = os.environ.get("CFPB_PROJECT_DIR", "/opt/project")
CLI = f"{os.environ.get('CFPB_PIPELINE_PYTHON', 'python')} -m cfpb_pipeline"

with DAG(
    dag_id="cfpb_raw_maintenance",
    description="Read-only: verify raw-zone integrity, ingestion freshness and disk space; report retention",
    start_date=pendulum.datetime(2026, 12, 4, tz="UTC"),
    schedule="30 * * * *",  # hourly: a stale ingestion or a damaged page shows up within the hour
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    dagrun_timeout=timedelta(minutes=50),
    default_args={
        "owner": "aie335",
        "retries": 0,  # a report that fails must stay red; the next hour checks again
        "execution_timeout": timedelta(minutes=30),
        "cwd": PROJECT_DIR,
        "env": {"PYTHONPATH": f"{PROJECT_DIR}/src", "PYTHONDONTWRITEBYTECODE": "1"},
        "append_env": True,
    },
    tags=["aie335", "cfpb"],
    doc_md=__doc__,
) as dag:
    check_raw = BashOperator(task_id="check_raw", bash_command=f"{CLI} check-raw --json")
    retention_report = BashOperator(task_id="retention_report", bash_command=f"{CLI} retention --json")
