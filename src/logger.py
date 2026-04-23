"""
Unified logging setup.

All modules call :func:`get_logger(__name__)` to obtain a logger that
writes to stdout in a consistent, structured format. When the pipeline
runs inside Airflow, the task logger already captures stdout/stderr so
the log lines appear both in the task log viewer and in container
stdout.
"""

from __future__ import annotations

import logging
import os
import sys
from typing import Optional

_LOG_FORMAT = (
    "%(asctime)s | %(levelname)-8s | %(name)s | "
    "pid=%(process)d | %(message)s"
)
_DATE_FORMAT = "%Y-%m-%dT%H:%M:%S%z"

_CONFIGURED = False


def _configure_root_once(level: int) -> None:
    global _CONFIGURED
    if _CONFIGURED:
        return
    handler = logging.StreamHandler(stream=sys.stdout)
    handler.setFormatter(logging.Formatter(fmt=_LOG_FORMAT, datefmt=_DATE_FORMAT))

    root = logging.getLogger()
    # Remove any pre-existing default handlers so we don't double-emit.
    for existing in list(root.handlers):
        root.removeHandler(existing)
    root.addHandler(handler)
    root.setLevel(level)

    # Silence noisy third-party libraries.
    logging.getLogger("urllib3").setLevel(logging.WARNING)
    logging.getLogger("requests").setLevel(logging.WARNING)
    _CONFIGURED = True


def get_logger(name: Optional[str] = None) -> logging.Logger:
    """Return a configured logger.

    The log level is controlled by the ``LOG_LEVEL`` environment variable
    (defaults to ``INFO``).
    """
    level_name = os.getenv("LOG_LEVEL", "INFO").upper()
    level = getattr(logging, level_name, logging.INFO)
    _configure_root_once(level)
    return logging.getLogger(name if name else "scytale")
