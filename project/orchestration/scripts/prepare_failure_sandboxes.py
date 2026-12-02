"""Create throw-away sandboxes (inside the Airflow container, under /tmp) for DAG failure tests.

Each sandbox is a separate CFPB_DATA_DIR + DuckDB file built from the committed CI sample, so the
real raw zone, database and Parquet export are never touched. Run inside the container:

    docker compose exec airflow /opt/airflow/cfpb-venv/bin/python \
        /opt/project/orchestration/scripts/prepare_failure_sandboxes.py

Then trigger the DAG with the printed `--conf` JSON for each scenario.
"""

from __future__ import annotations

import hashlib
import json
import shutil
from pathlib import Path

PROJECT = Path("/opt/project")
SAMPLE = PROJECT / "data" / "samples" / "cfpb"
ROOT = Path("/tmp/cfpb_sandboxes")


def copy_sample(name: str) -> Path:
    data_dir = ROOT / name
    if data_dir.exists():
        shutil.rmtree(data_dir)
    shutil.copytree(SAMPLE, data_dir / "raw" / "cfpb")
    return data_dir


def corrupt_one_value(data_dir: Path) -> None:
    """Valid manifest + checksums, but one complaint has timely='Maybe' (quality gate must fail)."""
    run = next((data_dir / "raw" / "cfpb").glob("extract_date=*/run_id=*"))
    manifest = json.loads((run / "manifest.json").read_text())
    page = run / manifest["pages"][0]["file"]
    data = json.loads(page.read_bytes())
    data["hits"]["hits"][0]["_source"]["timely"] = "Maybe"
    body = json.dumps(data, separators=(",", ":"), ensure_ascii=False).encode()
    page.write_bytes(body)
    manifest["pages"][0]["sha256"] = hashlib.sha256(body).hexdigest()
    manifest["pages"][0]["bytes"] = len(body)
    (run / "manifest.json").write_text(json.dumps(manifest, indent=2))


def main() -> None:
    ROOT.mkdir(parents=True, exist_ok=True)
    scenarios = {}

    d = ROOT / "extract_fail"
    shutil.rmtree(d, ignore_errors=True)
    d.mkdir()
    scenarios["extract_fail"] = {"extract_mode": "api", "since": "2026-11-28", "data_dir": str(d),
                                 "db_path": str(d / "w.duckdb"), "api_url": "http://127.0.0.1:9/",
                                 "max_retries": "0"}

    d = copy_sample("quality_fail")
    corrupt_one_value(d)
    scenarios["quality_fail"] = {"extract_mode": "reuse", "data_dir": str(d), "db_path": str(d / "w.duckdb")}

    d = copy_sample("export_fail")
    (d / "parquet" / "complaints").mkdir(parents=True)
    (d / "parquet" / "complaints" / "versions").write_text("a FILE where the export expects a directory\n")
    scenarios["export_fail"] = {"extract_mode": "reuse", "data_dir": str(d), "db_path": str(d / "w.duckdb")}

    d = copy_sample("models_fail")
    sql = ROOT / "models_fail_sql"
    shutil.rmtree(sql, ignore_errors=True)
    shutil.copytree(PROJECT / "sql", sql)
    fact = sql / "marts" / "fact_complaint.sql"
    fact.write_text(fact.read_text().replace("ON c.company_name = s.company_name", "ON FALSE"))
    scenarios["models_fail"] = {"extract_mode": "reuse", "data_dir": str(d), "db_path": str(d / "w.duckdb"),
                                "sql_dir": str(sql)}

    d = copy_sample("sample_ok")
    scenarios["sample_ok"] = {"extract_mode": "reuse", "data_dir": str(d), "db_path": str(d / "w.duckdb")}

    for name, conf in scenarios.items():
        print(f"{name}: {json.dumps(conf)}")


if __name__ == "__main__":
    main()
