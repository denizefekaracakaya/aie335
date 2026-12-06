"""Static checks of the Airflow DAG file that run WITHOUT Airflow installed (main CI job).

The full DAG import / graph test needs Airflow and lives in orchestration/tests/ (separate CI job
and the Docker container). These checks guard the safety properties that matter most.
"""

from __future__ import annotations

import ast
from pathlib import Path

from cfpb_pipeline.config import PROJECT_ROOT

DAG_FILE = PROJECT_ROOT / "orchestration" / "dags" / "cfpb_pipeline_dag.py"
EXPECTED_ORDER = [
    "extract_snapshot", "validate_manifest", "load_duckdb", "run_quality_checks", "export_parquet",
    "build_staging", "build_marts", "validate_analytics", "retention_dry_run",
]


def tree() -> ast.Module:
    return ast.parse(DAG_FILE.read_text(encoding="utf-8"))


def test_dag_file_parses_and_defines_the_nine_tasks():
    funcs = [n.name for n in ast.walk(tree()) if isinstance(n, ast.FunctionDef)
             and any(isinstance(d, (ast.Name, ast.Call)) and "task" in ast.unparse(d) for d in n.decorator_list)]
    assert funcs == EXPECTED_ORDER


def test_tasks_are_chained_in_the_required_order():
    """The wiring block passes each task's output to the next one: a strict linear chain."""
    calls = {}
    for node in ast.walk(tree()):
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id in EXPECTED_ORDER:
            calls[node.func.id] = [ast.unparse(a) for a in node.args]
    variables = {}
    for node in ast.walk(tree()):
        if isinstance(node, ast.Assign) and isinstance(node.value, ast.Call) \
                and isinstance(node.value.func, ast.Name) and node.value.func.id in EXPECTED_ORDER:
            variables[node.targets[0].id] = node.value.func.id
    assert calls["extract_snapshot"] == []
    for prev, cur in zip(EXPECTED_ORDER, EXPECTED_ORDER[1:]):
        (arg,) = calls[cur]
        assert variables[arg] == prev, f"{cur} must consume the output of {prev}"


def test_dag_settings():
    src = DAG_FILE.read_text(encoding="utf-8")
    assert "max_active_runs=1" in src
    assert "catchup=False" in src
    assert 'schedule="0 18 * * *"' in src
    assert 'tz="UTC"' in src  # timezone-aware start date
    assert '"retries":' in src and '"retry_delay":' in src and '"execution_timeout":' in src


def test_retention_is_dry_run_only():
    src = DAG_FILE.read_text(encoding="utf-8")
    assert "--execute" not in src.replace("(--execute)", "")  # only mentioned in a comment
    fn = next(n for n in ast.walk(tree()) if isinstance(n, ast.FunctionDef) and n.name == "retention_dry_run")
    body = ast.unparse(fn)
    assert "'retention', '--json'" in body and "--execute" not in body
    assert "dry_run" in body


def test_maintenance_dag_cannot_change_data():
    """D31 withdrew the 14-day redaction; the maintenance DAG only reports (no --execute, no redact)."""
    src = (DAG_FILE.parent / "cfpb_raw_maintenance_dag.py").read_text(encoding="utf-8")
    code = ast.unparse(ast.parse(src))  # without the docstring's prose
    code = code[code.index("import"):]
    assert "--execute" not in code and "redact" not in code and "Param" not in code
    assert "check-raw --json" in code and "retention --json" in code


def test_dag_does_not_import_pipeline_code():
    """Pipeline logic runs through the CLI in its own venv; the DAG must not duplicate or import it."""
    imports = [ast.unparse(n) for n in ast.walk(tree()) if isinstance(n, (ast.Import, ast.ImportFrom))]
    assert not any("cfpb_pipeline" in i for i in imports)
    assert "duckdb" not in " ".join(imports)
