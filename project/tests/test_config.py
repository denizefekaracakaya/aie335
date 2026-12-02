"""Settings from the environment: paths must not depend on the directory a command starts in.

Regression tests for a defect found in the pre-release audit: relative CFPB_DATA_DIR /
CFPB_DB_PATH / CFPB_RAW_DIR values (as written in `.env.example`) were resolved against the
current working directory, so running the CLI from the repository root put the database and
Parquet output outside `project/` (where they are not git-ignored).
"""

from __future__ import annotations

from pathlib import Path

from cfpb_pipeline import config
from cfpb_pipeline.config import PROJECT_ROOT, Settings
from cfpb_pipeline.config import load_dotenv as real_load_dotenv  # conftest replaces config.load_dotenv

ENV_EXAMPLE = PROJECT_ROOT / ".env.example"


def test_relative_env_paths_resolve_against_project_root(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)  # anywhere but project/
    monkeypatch.setenv("CFPB_DATA_DIR", "./data")
    monkeypatch.setenv("CFPB_DB_PATH", "warehouse/cfpb.duckdb")
    monkeypatch.setenv("CFPB_RAW_DIR", "data/samples/cfpb")
    settings = Settings.from_env()
    assert settings.data_dir == PROJECT_ROOT / "data"
    assert settings.db_path == PROJECT_ROOT / "warehouse" / "cfpb.duckdb"
    assert settings.raw_dir == PROJECT_ROOT / "data" / "samples" / "cfpb"
    assert settings.raw_dir.is_dir()


def test_absolute_env_paths_are_kept(monkeypatch, tmp_path):
    monkeypatch.setenv("CFPB_DATA_DIR", str(tmp_path / "d"))
    monkeypatch.setenv("CFPB_DB_PATH", str(tmp_path / "x.duckdb"))
    monkeypatch.delenv("CFPB_RAW_DIR", raising=False)
    settings = Settings.from_env()
    assert settings.data_dir == tmp_path / "d"
    assert settings.db_path == tmp_path / "x.duckdb"
    assert settings.raw_dir == tmp_path / "d" / "raw" / "cfpb"


def test_blank_env_paths_fall_back_to_defaults(monkeypatch):
    for name in ("CFPB_DATA_DIR", "CFPB_DB_PATH", "CFPB_RAW_DIR"):
        monkeypatch.setenv(name, "  ")
    settings = Settings.from_env()
    assert settings.data_dir == PROJECT_ROOT / "data"
    assert settings.db_path == PROJECT_ROOT / "warehouse" / "cfpb.duckdb"
    assert settings.raw_dir_override is None


def test_env_example_uncommented_is_valid(monkeypatch, tmp_path):
    """Every example line, uncommented, must parse to a clean value and a working configuration."""
    lines = [line[2:] for line in ENV_EXAMPLE.read_text(encoding="utf-8").splitlines()
             if line.startswith("# CFPB_")]
    assert lines, ".env.example lists no CFPB_ settings"
    env_file = tmp_path / ".env"
    env_file.write_text("\n".join(lines) + "\n", encoding="utf-8")
    for line in lines:  # register each key with monkeypatch so it is removed after the test
        key = line.split("=", 1)[0]
        monkeypatch.setenv(key, "placeholder")
        monkeypatch.delenv(key)
    monkeypatch.chdir(tmp_path)
    real_load_dotenv(env_file)
    for line in lines:
        key = line.split("=", 1)[0]
        value = config.os.environ[key]
        assert value == value.strip() and " " not in value and "(" not in value, (key, value)
    settings = Settings.from_env()
    assert settings.raw_dir == PROJECT_ROOT / "data" / "samples" / "cfpb"
    assert settings.raw_dir.is_dir()
    assert settings.db_path == PROJECT_ROOT / "warehouse" / "cfpb.duckdb"
    assert isinstance(settings.data_dir, Path)
