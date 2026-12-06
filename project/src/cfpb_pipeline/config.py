"""Configuration: runtime settings from environment variables and the dataset scope file.

No setting is secret: the CFPB API needs no key. `.env` support exists so that paths and
politeness limits can be changed per machine without editing code.
"""

from __future__ import annotations

import os
import tomllib
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import requests

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_SCOPE_FILE = PROJECT_ROOT / "configs" / "scope.toml"
DEFAULT_ACCEPTED_VALUES_FILE = PROJECT_ROOT / "configs" / "accepted_values.toml"
DEFAULT_API_URL = "https://www.consumerfinance.gov/data-research/consumer-complaints/search/api/v1/"


class ConfigError(ValueError):
    """Raised when configuration or command-line values are invalid."""


def load_dotenv(path: Path) -> None:
    """Load KEY=VALUE lines into os.environ without overriding variables that are already set."""
    if not path.is_file():
        return
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip().strip('"').strip("'"))


def _env_path(name: str) -> Path | None:
    """A path from the environment; a relative path is resolved against the project root.

    `.env.example` and the README write paths relative to `project/` (e.g. `./data`), so the
    result must not depend on the directory the command happens to be started from.
    """
    raw = os.environ.get(name)
    if raw is None or raw.strip() == "":
        return None
    path = Path(raw.strip()).expanduser()
    return path if path.is_absolute() else PROJECT_ROOT / path


def _env_float(name: str, default: float) -> float:
    raw = os.environ.get(name)
    if raw is None or raw == "":
        return default
    try:
        return float(raw)
    except ValueError as exc:
        raise ConfigError(f"{name} must be a number, got {raw!r}") from exc


def _env_int(name: str, default: int) -> int:
    raw = os.environ.get(name)
    if raw is None or raw == "":
        return default
    try:
        return int(raw)
    except ValueError as exc:
        raise ConfigError(f"{name} must be an integer, got {raw!r}") from exc


@dataclass(frozen=True)
class Settings:
    """Runtime settings. Defaults are the conservative values documented in the README."""

    api_url: str = DEFAULT_API_URL
    data_dir: Path = PROJECT_ROOT / "data"
    page_size: int = 1000
    min_request_interval_s: float = 1.0  # at most 1 request per second
    connect_timeout_s: float = 10.0
    read_timeout_s: float = 60.0
    max_retries: int = 5
    backoff_base_s: float = 2.0
    backoff_max_s: float = 60.0
    retry_after_max_s: float = 300.0
    # The consumerfinance.gov CDN answers 403 "Access Denied" to unfamiliar User-Agents
    # (measured 2026-12-01: "aie335-cfpb-pipeline/0.1" -> 403). Keeping the standard
    # python-requests token first and appending our project name is accepted and stays honest.
    user_agent: str = f"python-requests/{requests.__version__} aie335-cfpb-pipeline/0.1"
    db_path: Path = PROJECT_ROOT / "warehouse" / "cfpb.duckdb"
    raw_dir_override: Path | None = None  # CFPB_RAW_DIR, e.g. the committed CI sample
    raw_copies: tuple[Path, ...] = ()  # CFPB_RAW_COPIES: copies of the raw zone checked by check-raw (';'-separated)


    @property
    def raw_dir(self) -> Path:
        return self.raw_dir_override or self.data_dir / "raw" / "cfpb"

    @classmethod
    def from_env(cls) -> "Settings":
        load_dotenv(PROJECT_ROOT / ".env")
        data_dir = _env_path("CFPB_DATA_DIR")
        db_path = _env_path("CFPB_DB_PATH")
        raw_dir = _env_path("CFPB_RAW_DIR")
        settings = cls(
            api_url=os.environ.get("CFPB_API_URL") or DEFAULT_API_URL,
            data_dir=data_dir or PROJECT_ROOT / "data",
            page_size=_env_int("CFPB_PAGE_SIZE", 1000),
            min_request_interval_s=_env_float("CFPB_MIN_REQUEST_INTERVAL_S", 1.0),
            connect_timeout_s=_env_float("CFPB_CONNECT_TIMEOUT_S", 10.0),
            read_timeout_s=_env_float("CFPB_READ_TIMEOUT_S", 60.0),
            max_retries=_env_int("CFPB_MAX_RETRIES", 5),
            db_path=db_path or PROJECT_ROOT / "warehouse" / "cfpb.duckdb",
            raw_dir_override=raw_dir,
            raw_copies=tuple(Path(p.strip()) for p in os.environ.get("CFPB_RAW_COPIES", "").split(";") if p.strip()),
        )
        settings.validate()
        return settings

    def validate(self) -> None:
        if not 1 <= self.page_size <= 1000:
            raise ConfigError("page_size must be between 1 and 1000 (larger pages were not verified)")
        if self.min_request_interval_s < 0.5:
            raise ConfigError("min_request_interval_s below 0.5 s is not allowed (politeness limit)")
        if self.max_retries < 0:
            raise ConfigError("max_retries must be >= 0")


@dataclass(frozen=True)
class Scope:
    """The bounded, reproducible project dataset (R3)."""

    name: str
    start_date: date
    products: tuple[str, ...] = field(default_factory=tuple)

    @classmethod
    def load(cls, path: Path = DEFAULT_SCOPE_FILE) -> "Scope":
        try:
            data = tomllib.loads(path.read_text(encoding="utf-8"))
        except FileNotFoundError as exc:
            raise ConfigError(f"scope file not found: {path}") from exc
        try:
            scope = cls(
                name=str(data["name"]),
                start_date=date.fromisoformat(str(data["start_date"])),
                products=tuple(str(p) for p in data["products"]),
            )
        except (KeyError, ValueError) as exc:
            raise ConfigError(f"invalid scope file {path}: {exc}") from exc
        if not scope.products:
            raise ConfigError("scope must list at least one product")
        return scope


def default_until(now: datetime | None = None) -> date:
    """Last complete UTC day: the snapshot never includes a day that is still being received."""
    now = now or datetime.now(timezone.utc)
    return now.astimezone(timezone.utc).date() - timedelta(days=1)


def resolve_window(
    scope: Scope, since: date | None, until: date | None, now: datetime | None = None
) -> tuple[date, date]:
    """Return the inclusive [since, until] received-date window for a run, validated against the scope."""
    lower = since or scope.start_date
    upper = until or default_until(now)
    if lower < scope.start_date:
        raise ConfigError(
            f"--since {lower} is before the scope start {scope.start_date}; "
            "widen configs/scope.toml instead of loading data outside the documented scope"
        )
    if upper < lower:
        raise ConfigError(f"--until {upper} is before --since {lower}")
    return lower, upper
