"""Tests for the compliance transform logic."""

from __future__ import annotations

import pandas as pd

from src.transform import (
    _approved_review_count,
    _status_checks_passed,
    build_dataframe,
    summarize,
)


def _pr_record(
    *,
    repo: str = "demo",
    number: int = 1,
    reviews=None,
    check_runs=None,
    combined_status=None,
) -> dict:
    return {
        "repository": repo,
        "owner": "Scytale-exercise",
        "pr": {
            "number": number,
            "title": f"PR #{number}",
            "state": "closed",
            "merged": True,
            "merged_at": "2026-03-01T12:00:00Z",
            "user": {"login": "alice", "id": 1},
            "base": {"ref": "main"},
            "head": {"ref": "feature/x", "sha": "abc"},
        },
        "reviews": reviews or [],
        "status_checks": {
            "combined_status": combined_status,
            "check_runs": check_runs or [],
        },
        "commits": [{"sha": "abc", "author": {"login": "alice"}}],
    }


def test_approved_review_count_uses_latest_review_per_user() -> None:
    reviews = [
        {"user": {"login": "bob"}, "state": "CHANGES_REQUESTED", "submitted_at": "2026-01-01T00:00:00Z"},
        {"user": {"login": "bob"}, "state": "APPROVED", "submitted_at": "2026-01-02T00:00:00Z"},
        {"user": {"login": "carol"}, "state": "COMMENTED", "submitted_at": "2026-01-03T00:00:00Z"},
    ]
    assert _approved_review_count(reviews) == 1


def test_approved_review_count_ignores_stale_approval() -> None:
    reviews = [
        {"user": {"login": "bob"}, "state": "APPROVED", "submitted_at": "2026-01-01T00:00:00Z"},
        {"user": {"login": "bob"}, "state": "CHANGES_REQUESTED", "submitted_at": "2026-01-02T00:00:00Z"},
    ]
    assert _approved_review_count(reviews) == 0


def test_status_checks_passed_all_success() -> None:
    checks = {
        "combined_status": {"state": "success", "statuses": [{"state": "success"}]},
        "check_runs": [
            {"name": "ci", "status": "completed", "conclusion": "success"},
            {"name": "lint", "status": "completed", "conclusion": "neutral"},
        ],
    }
    passed, total, failed = _status_checks_passed(checks)
    assert passed and total == 3 and failed == 0


def test_status_checks_fail_if_any_failure() -> None:
    checks = {
        "combined_status": {"state": "success", "statuses": []},
        "check_runs": [
            {"name": "ci", "status": "completed", "conclusion": "success"},
            {"name": "lint", "status": "completed", "conclusion": "failure"},
        ],
    }
    passed, _, failed = _status_checks_passed(checks)
    assert not passed and failed == 1


def test_status_checks_fail_when_incomplete() -> None:
    checks = {
        "combined_status": None,
        "check_runs": [
            {"name": "ci", "status": "in_progress", "conclusion": None},
        ],
    }
    passed, _, failed = _status_checks_passed(checks)
    assert not passed and failed == 1


def test_status_checks_no_ci_configured_is_pass() -> None:
    checks = {"combined_status": None, "check_runs": []}
    passed, total, failed = _status_checks_passed(checks)
    assert passed and total == 0 and failed == 0


def test_build_dataframe_and_summary() -> None:
    records = [
        _pr_record(
            repo="alpha",
            number=1,
            reviews=[{"user": {"login": "b"}, "state": "APPROVED", "submitted_at": "t"}],
            check_runs=[{"name": "x", "status": "completed", "conclusion": "success"}],
        ),
        _pr_record(
            repo="alpha",
            number=2,
            reviews=[],
            check_runs=[{"name": "x", "status": "completed", "conclusion": "success"}],
        ),
        _pr_record(
            repo="beta",
            number=3,
            reviews=[{"user": {"login": "b"}, "state": "APPROVED", "submitted_at": "t"}],
            check_runs=[{"name": "x", "status": "completed", "conclusion": "failure"}],
        ),
    ]
    df = build_dataframe(records)
    assert len(df) == 3
    assert set(df.columns) >= {
        "pr_number",
        "pr_title",
        "author",
        "repository",
        "merged_at",
        "code_review_passed",
        "status_checks_passed",
        "is_compliant",
    }
    # PR 1 is compliant; 2 fails review; 3 fails checks.
    by_number = {int(r.pr_number): r for r in df.itertuples()}
    assert by_number[1].is_compliant
    assert not by_number[2].is_compliant and not by_number[2].code_review_passed
    assert not by_number[3].is_compliant and not by_number[3].status_checks_passed

    summary = summarize(df)
    assert summary["total_prs"] == 3
    assert summary["compliant_prs"] == 1
    assert summary["non_compliant_prs"] == 2
    assert summary["compliance_rate"] == round(1 / 3, 4)
    assert summary["violations_by_repository"] == {"alpha": 1, "beta": 1}


def test_summarize_empty() -> None:
    df = pd.DataFrame(
        columns=["is_compliant", "repository"]
    )
    result = summarize(df)
    assert result["total_prs"] == 0
    assert result["compliance_rate"] == 0.0
    assert result["violations_by_repository"] == {}
