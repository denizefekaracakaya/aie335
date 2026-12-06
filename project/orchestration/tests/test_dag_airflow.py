"""DAG tests that need Apache Airflow (run in the Airflow container and in the CI `airflow-dag` job).

    docker compose exec airflow python -m pytest /opt/project/orchestration/tests -q

These tests must NOT depend on Airflow's metadata database: the CI runner has none (no
`airflow db migrate`). The DAG is therefore taken from the parsed DagBag (`bag.dags`), never
via `DagBag.get_dag()`, which in Airflow 3.4 queries the metadata DB (`no such table: dag`).
Check with an empty database:

    AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=sqlite:////tmp/empty.db python -m pytest orchestration/tests -q
"""

from __future__ import annotations

import os
import sys
from datetime import timedelta
from pathlib import Path

import pytest

pytest.importorskip("airflow")

from airflow.dag_processing.dagbag import DagBag  # noqa: E402

DAG_DIR = Path(__file__).resolve().parents[1] / "dags"
DAG_ID = "cfpb_complaint_pipeline"
ORDER = ["extract_snapshot", "validate_manifest", "load_duckdb", "run_quality_checks", "export_parquet",
         "build_staging", "build_marts", "validate_analytics", "retention_dry_run"]


@pytest.fixture(scope="module")
def dag():
    bag = DagBag(dag_folder=str(DAG_DIR))
    assert bag.import_errors == {}, bag.import_errors
    # Parsed DAGs only - no metadata DB access (see the module docstring).
    if DAG_ID not in bag.dags:
        pytest.fail(f"DAG {DAG_ID!r} not found in {DAG_DIR}; parsed DAGs: {sorted(bag.dags)}")
    return bag.dags[DAG_ID]


def test_dag_imports_without_errors(dag):
    assert dag is not None and dag.dag_id == DAG_ID


def test_schedule_and_concurrency(dag):
    assert dag.max_active_runs == 1
    assert dag.catchup is False
    assert dag.start_date.tzinfo is not None
    assert dag.dagrun_timeout == timedelta(hours=2)


def test_linear_dependencies(dag):
    assert sorted(dag.task_ids) == sorted(ORDER)
    for upstream, downstream in zip(ORDER, ORDER[1:]):
        task = dag.get_task(downstream)
        assert task.upstream_task_ids == {upstream}, downstream
        assert task.trigger_rule == "all_success"
    assert dag.get_task("extract_snapshot").upstream_task_ids == set()
    assert dag.get_task("retention_dry_run").downstream_task_ids == set()


def test_retries_and_timeouts(dag):
    assert dag.get_task("extract_snapshot").retries == 2
    assert dag.get_task("load_duckdb").retries == 1
    assert dag.get_task("retention_dry_run").retries == 0
    for task_id in ORDER:
        task = dag.get_task(task_id)
        assert task.execution_timeout is not None and task.execution_timeout <= timedelta(minutes=45)
        assert task.retry_delay == timedelta(minutes=1)


def test_run_cli_returns_only_small_metadata(monkeypatch, tmp_path):
    """run_cli parses the CLI summary line; the XCom value is a small dict, never data."""
    sys.path.insert(0, str(DAG_DIR))
    import cfpb_pipeline_dag as module

    script = tmp_path / "src" / "cfpb_pipeline"  # run_cli sets PYTHONPATH=<PROJECT_DIR>/src
    script.mkdir(parents=True)
    (script / "__main__.py").write_text(
        "import sys\nprint('log line', file=sys.stderr)\nprint('valid: run_id=20261201T205722Z records=205 pages=3')\n"
        "sys.exit(0 if 'ok' in sys.argv else 1)\n")
    monkeypatch.setattr(module, "PIPELINE_PYTHON", sys.executable)
    monkeypatch.setattr(module, "PROJECT_DIR", str(tmp_path))
    monkeypatch.setattr(module, "_overrides", lambda: {})
    result = module.run_cli("ok")
    assert result == {"status": "valid", "run_id": "20261201T205722Z", "records": "205", "pages": "3"}
    assert len(repr(result)) < 1000
    from airflow.sdk.exceptions import AirflowException
    with pytest.raises(AirflowException, match="exited with 1"):
        module.run_cli("fail")


def test_raw_maintenance_dag_only_reports():
    """D31: the maintenance DAG has no redaction and no way to change data, not even by a parameter."""
    dag = DagBag(dag_folder=str(DAG_DIR)).dags["cfpb_raw_maintenance"]
    assert dag.is_paused_upon_creation is True and dag.catchup is False and dag.max_active_runs == 1
    assert dict(dag.params) == {}
    assert sorted(dag.task_ids) == ["check_raw", "retention_report"]
    for task in dag.tasks:
        assert not task.upstream_task_ids  # independent: a stale ingestion does not hide the report
        assert "--execute" not in task.bash_command and "redact" not in task.bash_command
    assert dag.get_task("check_raw").bash_command.endswith("check-raw --json")
    assert dag.get_task("retention_report").bash_command.endswith("retention --json")
