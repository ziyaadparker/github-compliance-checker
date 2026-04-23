"""
Runtime configuration for the compliance monitoring pipeline.

All values can be overridden via environment variables, which makes the
module work identically on a developer laptop and inside the Airflow
containers (where env vars are injected via docker-compose).
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional


def _env_int(key: str, default: int) -> int:
    raw = os.getenv(key)
    if raw is None or raw == "":
        return default
    try:
        return int(raw)
    except ValueError:
        return default


def _env_bool(key: str, default: bool) -> bool:
    raw = os.getenv(key)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "y", "on"}


# Resolve the project root. Inside Airflow we bind-mount the project at
# /opt/airflow, so use that when it exists, otherwise fall back to the
# repository checkout relative to this file.
def _default_project_root() -> Path:
    airflow_home = Path("/opt/airflow")
    if airflow_home.exists() and (airflow_home / "dags").exists():
        return airflow_home
    return Path(__file__).resolve().parents[1]


PROJECT_ROOT: Path = Path(os.getenv("SCYTALE_PROJECT_ROOT", str(_default_project_root())))


@dataclass(frozen=True)
class Settings:
    """Immutable pipeline settings."""

    # --- GitHub API ---
    github_org: str = os.getenv("GITHUB_ORG", "Scytale-exercise")
    github_api_base: str = os.getenv("GITHUB_API_BASE", "https://api.github.com")
    github_token: Optional[str] = os.getenv("GITHUB_TOKEN") or None
    per_page: int = _env_int("GITHUB_PER_PAGE", 100)
    request_timeout: int = _env_int("GITHUB_REQUEST_TIMEOUT", 30)

    # --- Concurrency / retries ---
    max_workers: int = _env_int("GITHUB_MAX_WORKERS", 8)
    max_retries: int = _env_int("GITHUB_MAX_RETRIES", 5)
    backoff_base: float = float(os.getenv("GITHUB_BACKOFF_BASE", "1.0"))
    backoff_cap: float = float(os.getenv("GITHUB_BACKOFF_CAP", "30.0"))
    rate_limit_buffer: int = _env_int("GITHUB_RATE_LIMIT_BUFFER", 5)

    # --- Filesystem layout ---
    project_root: Path = field(default_factory=lambda: PROJECT_ROOT)
    raw_dir: Path = field(default_factory=lambda: PROJECT_ROOT / "data" / "raw")
    processed_dir: Path = field(default_factory=lambda: PROJECT_ROOT / "data" / "processed")

    # --- Behavior ---
    only_closed_prs: bool = _env_bool("ONLY_CLOSED_PRS", True)
    require_merged: bool = _env_bool("REQUIRE_MERGED", False)


SETTINGS = Settings()


def resolve_repo_path(path: str | Path, settings: Settings = SETTINGS) -> Path:
    """Resolve *path* for file I/O.

    Absolute paths are returned resolved as-is. Relative paths (e.g.
    ``data/raw/foo.json``) are joined to ``settings.project_root``.
    """
    p = Path(path).expanduser()
    if p.is_absolute():
        return p.resolve()
    return (settings.project_root / p).resolve()


def as_repo_relative(path: str | Path, settings: Settings = SETTINGS) -> str:
    """Return a POSIX path string relative to ``project_root``.

    Used in logs, XComs, and JSON summaries so outputs never embed a host
    home directory or container prefix like ``/opt/airflow``.
    """
    abs_path = Path(path).expanduser().resolve()
    root = settings.project_root.resolve()
    return abs_path.relative_to(root).as_posix()


def ensure_directories() -> None:
    """Create the raw/processed output directories if they do not exist."""
    SETTINGS.raw_dir.mkdir(parents=True, exist_ok=True)
    SETTINGS.processed_dir.mkdir(parents=True, exist_ok=True)
