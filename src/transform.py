"""
Transform task.

Reads the raw JSON written by :mod:`src.extract`, validates each record
against the JSON schema, then produces a tidy :class:`pandas.DataFrame`
with the compliance columns requested in the assignment plus
aggregated summary statistics written next to the DataFrame.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Tuple

import pandas as pd

from src.config import SETTINGS, Settings, resolve_repo_path
from src.logger import get_logger
from src.schemas import validate_records

log = get_logger(__name__)


# Business rules ---------------------------------------------------------------
# A status check is "passing" if its conclusion is in this set. GitHub
# also uses ``neutral`` and ``skipped`` which most teams treat as
# non-blocking, so we count them as passing by default. ``success`` is
# of course a pass. Adjust here if a stricter policy is needed.
PASSING_CHECK_CONCLUSIONS = {"success", "neutral", "skipped"}
# A check run is considered "required input" only once it has completed.
# Checks still ``in_progress`` / ``queued`` mean CI hasn't finished, so
# we fail closed.
TERMINAL_CHECK_STATUSES = {"completed"}

APPROVED_REVIEW_STATE = "APPROVED"


@dataclass
class TransformResult:
    """Summary of a transform run, returned to Airflow."""

    dataframe_rows: int
    compliant: int
    non_compliant: int
    compliance_rate: float
    violations_by_repository: Dict[str, int]


# -----------------------------------------------------------------------------
# IO helpers
# -----------------------------------------------------------------------------
def _load_raw(path: Path) -> List[Dict[str, Any]]:
    log.info("Loading raw JSON: %s", path)
    with open(path, "r", encoding="utf-8") as fh:
        payload = json.load(fh)
    records = payload.get("records", [])
    if not isinstance(records, list):
        raise ValueError(f"Raw payload at {path} is missing a 'records' list.")
    log.info("Loaded %d raw records", len(records))
    return records


# -----------------------------------------------------------------------------
# Compliance logic
# -----------------------------------------------------------------------------
def _approved_review_count(reviews: Iterable[Dict[str, Any]]) -> int:
    """Count **distinct reviewers** whose *latest* review is APPROVED.

    GitHub history may show multiple reviews from the same user (e.g.
    they requested changes, then approved). We want to consider their
    final verdict, otherwise a stale CHANGES_REQUESTED would still count
    as an approval.
    """
    latest: Dict[str, Tuple[str, str]] = {}
    for review in reviews:
        user = (review.get("user") or {}).get("login") or "<unknown>"
        state = review.get("state") or ""
        submitted = review.get("submitted_at") or ""
        prev = latest.get(user)
        if prev is None or submitted >= prev[0]:
            latest[user] = (submitted, state)
    return sum(1 for _, state in latest.values() if state == APPROVED_REVIEW_STATE)


def _status_checks_passed(status_checks: Dict[str, Any]) -> Tuple[bool, int, int]:
    """Return (all_passed, total_checks, failed_checks).

    Covers both legacy combined status and the modern checks API so we
    don't silently miss a failing Travis job.
    """
    combined = status_checks.get("combined_status") or {}
    check_runs = status_checks.get("check_runs") or []

    # Legacy statuses
    legacy_state = (combined.get("state") or "").lower()
    legacy_statuses = combined.get("statuses") or []
    legacy_total = len(legacy_statuses)
    legacy_failed = sum(
        1
        for s in legacy_statuses
        if (s.get("state") or "").lower() not in {"success"}
    )

    # Modern check runs
    runs_total = len(check_runs)
    runs_failed = 0
    runs_incomplete = 0
    for run in check_runs:
        status = (run.get("status") or "").lower()
        conclusion = (run.get("conclusion") or "").lower()
        if status not in TERMINAL_CHECK_STATUSES:
            runs_incomplete += 1
            continue
        if conclusion not in PASSING_CHECK_CONCLUSIONS:
            runs_failed += 1

    total = legacy_total + runs_total
    failed = legacy_failed + runs_failed + runs_incomplete

    if total == 0:
        # No CI configured -> nothing to pass. Treat as "no checks
        # required" => passed. If stricter policy is desired, flip this
        # to False.
        return True, 0, 0

    # If legacy combined state is explicitly "failure" we fail.
    if legacy_total and legacy_state == "failure":
        return False, total, failed

    return failed == 0, total, failed


def _record_to_row(record: Dict[str, Any]) -> Dict[str, Any]:
    pr = record.get("pr") or {}
    user = pr.get("user") or {}
    reviews = record.get("reviews") or []
    commits = record.get("commits") or []
    status_checks = record.get("status_checks") or {}

    approved = _approved_review_count(reviews)
    code_review_passed = approved >= 1

    checks_passed, total_checks, failed_checks = _status_checks_passed(status_checks)

    is_compliant = bool(code_review_passed and checks_passed)

    return {
        "pr_number": pr.get("number"),
        "pr_title": pr.get("title"),
        "author": user.get("login"),
        "author_id": user.get("id"),
        "repository": record.get("repository"),
        "owner": record.get("owner"),
        "base_branch": (pr.get("base") or {}).get("ref"),
        "head_branch": (pr.get("head") or {}).get("ref"),
        "merged_at": pr.get("merged_at"),
        "state": pr.get("state"),
        "merged": bool(pr.get("merged")) if pr.get("merged") is not None else bool(pr.get("merged_at")),
        "approved_review_count": approved,
        "review_count": len(reviews),
        "code_review_passed": code_review_passed,
        "total_checks": total_checks,
        "failed_checks": failed_checks,
        "status_checks_passed": checks_passed,
        "commit_count": len(commits),
        "is_compliant": is_compliant,
    }


def _ensure_dtypes(df: pd.DataFrame) -> pd.DataFrame:
    """Apply explicit dtypes so the resulting Parquet file has a stable
    schema even when a column happens to be empty for one run."""
    if df.empty:
        return df

    typed = df.copy()
    typed["pr_number"] = pd.to_numeric(typed["pr_number"], errors="coerce").astype("Int64")
    typed["author_id"] = pd.to_numeric(typed["author_id"], errors="coerce").astype("Int64")
    typed["approved_review_count"] = pd.to_numeric(
        typed["approved_review_count"], errors="coerce"
    ).astype("Int64")
    typed["review_count"] = pd.to_numeric(typed["review_count"], errors="coerce").astype("Int64")
    typed["total_checks"] = pd.to_numeric(typed["total_checks"], errors="coerce").astype("Int64")
    typed["failed_checks"] = pd.to_numeric(typed["failed_checks"], errors="coerce").astype("Int64")
    typed["commit_count"] = pd.to_numeric(typed["commit_count"], errors="coerce").astype("Int64")

    for col in ("code_review_passed", "status_checks_passed", "is_compliant", "merged"):
        typed[col] = typed[col].astype("boolean")

    typed["merged_at"] = pd.to_datetime(typed["merged_at"], errors="coerce", utc=True)

    for col in ("pr_title", "author", "repository", "owner", "base_branch", "head_branch", "state"):
        typed[col] = typed[col].astype("string")
    return typed


# -----------------------------------------------------------------------------
# Public API
# -----------------------------------------------------------------------------
def build_dataframe(records: List[Dict[str, Any]]) -> pd.DataFrame:
    """Return the compliance DataFrame from already-validated records."""
    rows = [_record_to_row(r) for r in records]
    df = pd.DataFrame(rows)
    df = _ensure_dtypes(df)
    if not df.empty:
        df.sort_values(["repository", "pr_number"], inplace=True, ignore_index=True)
    return df


def summarize(df: pd.DataFrame) -> Dict[str, Any]:
    """Produce summary stats: totals, compliance rate, violations by repo."""
    total = int(len(df))
    if total == 0:
        return {
            "total_prs": 0,
            "compliant_prs": 0,
            "non_compliant_prs": 0,
            "compliance_rate": 0.0,
            "violations_by_repository": {},
        }
    compliant = int(df["is_compliant"].fillna(False).sum())
    non_compliant = total - compliant
    rate = compliant / total if total else 0.0
    per_repo = (
        df[~df["is_compliant"].fillna(False)]
        .groupby("repository")
        .size()
        .sort_values(ascending=False)
        .astype(int)
        .to_dict()
    )
    return {
        "total_prs": total,
        "compliant_prs": compliant,
        "non_compliant_prs": non_compliant,
        "compliance_rate": round(rate, 4),
        "violations_by_repository": {str(k): int(v) for k, v in per_repo.items()},
    }


def run_transform(
    raw_path: str,
    settings: Settings = SETTINGS,
) -> Tuple[pd.DataFrame, Dict[str, Any]]:
    """Run the transform step end-to-end.

    Returns ``(dataframe, summary_dict)``. The dataframe is not written
    to disk here — that is the Load task's job.
    """
    raw = _load_raw(resolve_repo_path(raw_path, settings))
    valid = validate_records(raw)
    df = build_dataframe(valid)
    summary = summarize(df)
    log.info(
        "Transform complete: total=%d compliant=%d rate=%.2f%%",
        summary["total_prs"],
        summary["compliant_prs"],
        summary["compliance_rate"] * 100,
    )
    if summary["violations_by_repository"]:
        log.info("Violations by repository: %s", summary["violations_by_repository"])
    return df, summary


__all__ = [
    "build_dataframe",
    "summarize",
    "run_transform",
    "TransformResult",
]
