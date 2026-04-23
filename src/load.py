"""
Load task.

Persists the transformed DataFrame as Parquet under
``data/processed/compliance_<timestamp>.parquet`` and writes a
human-readable JSON summary alongside it.
"""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Optional

import pandas as pd

from src.config import SETTINGS, Settings, as_repo_relative, ensure_directories
from src.logger import get_logger

log = get_logger(__name__)


@dataclass
class LoadResult:
    """Paths and stats returned by :func:`run_load`."""

    parquet_path: str
    summary_path: str
    rows_written: int


def run_load(
    df: pd.DataFrame,
    summary: Dict[str, Any],
    settings: Settings = SETTINGS,
    run_id: Optional[str] = None,
) -> LoadResult:
    """Write the compliance DataFrame and summary to disk.

    The filenames embed a UTC timestamp so successive runs never
    overwrite one another — this is the simplest possible audit log.
    """
    ensure_directories()
    if run_id is None:
        run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")

    parquet_path = Path(settings.processed_dir) / f"compliance_{run_id}.parquet"
    summary_path = Path(settings.processed_dir) / f"compliance_{run_id}.summary.json"

    # pyarrow gives us the most interoperable Parquet files, and we
    # depend on it explicitly in requirements.txt.
    df.to_parquet(parquet_path, engine="pyarrow", index=False)
    rel_parquet = as_repo_relative(parquet_path, settings)
    rel_summary = as_repo_relative(summary_path, settings)
    log.info("Wrote %d rows -> %s", len(df), rel_parquet)

    summary_with_meta = {
        "run_id": run_id,
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "parquet_path": rel_parquet,
        **summary,
    }
    with open(summary_path, "w", encoding="utf-8") as fh:
        json.dump(summary_with_meta, fh, indent=2)
    log.info("Wrote summary -> %s", rel_summary)

    return LoadResult(
        parquet_path=rel_parquet,
        summary_path=rel_summary,
        rows_written=len(df),
    )


__all__ = ["run_load", "LoadResult"]
