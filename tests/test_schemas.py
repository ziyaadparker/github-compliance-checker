"""Tests for JSON-schema validation."""

from __future__ import annotations

from src.schemas import validate_records


def _valid_record() -> dict:
    return {
        "repository": "repo",
        "owner": "org",
        "pr": {
            "number": 1,
            "title": "t",
            "state": "closed",
            "merged_at": "2026-01-01T00:00:00Z",
            "user": {"login": "u", "id": 1},
            "base": {"ref": "main"},
            "head": {"ref": "x", "sha": "a"},
        },
        "reviews": [],
        "status_checks": {"combined_status": None, "check_runs": []},
        "commits": [],
    }


def test_validate_records_accepts_valid() -> None:
    out = validate_records([_valid_record()])
    assert len(out) == 1


def test_validate_records_drops_invalid() -> None:
    bad = _valid_record()
    bad["pr"]["number"] = "not-an-int"
    out = validate_records([bad, _valid_record()])
    assert len(out) == 1


def test_validate_records_allows_extra_fields() -> None:
    record = _valid_record()
    record["extra"] = "ok"
    record["pr"]["some_new_field"] = 123
    out = validate_records([record])
    assert len(out) == 1
