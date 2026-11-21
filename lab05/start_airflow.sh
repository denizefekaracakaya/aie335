#!/usr/bin/env bash
# Lab 05 - start Airflow for this lab. Leave this terminal open; Ctrl + C stops Airflow.
set -euo pipefail
cd "$(dirname "$0")"                                        # lab05/, wherever you start it from

set -a; source .env; set +a                                 # the AWS settings (simulated S3) for every task
export AIRFLOW_HOME="$HOME/airflow"                         # Airflow's own files: database, logs, settings
export AIRFLOW__CORE__DAGS_FOLDER="$PWD/dags"               # our DAGs - in git, in lab05/dags/
export AIRFLOW__CORE__LOAD_EXAMPLES=False                   # no example DAGs
export AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_ALL_ADMINS=True   # on your laptop only: no login page
export AIRFLOW__DAG_PROCESSOR__REFRESH_INTERVAL=20           # look for new DAG files every 20 s

source ../.venv/bin/activate                                # the repository's Python environment
airflow standalone                                          # database, scheduler, UI: all in one
