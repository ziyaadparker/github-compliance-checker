"""
JSON-Schema definitions used to validate the extracted payload before
the transform step.

We use Draft-07 (widely supported) and keep the schema intentionally
permissive: GitHub may add fields we don't care about, and we don't
want the pipeline to fail on schema drift of unrelated attributes.
We only validate that the fields we *consume* exist and have the
expected types.
"""

from __future__ import annotations

from typing import Any, Dict, Iterable, List

from jsonschema import Draft7Validator

from src.logger import get_logger

log = get_logger(__name__)


PR_RECORD_SCHEMA: Dict[str, Any] = {
    "$schema": "http://json-schema.org/draft-07/schema#",
    "title": "PRComplianceRecord",
    "type": "object",
    "required": [
        "repository",
        "owner",
        "pr",
        "reviews",
        "status_checks",
        "commits",
    ],
    "properties": {
        "repository": {"type": "string"},
        "owner": {"type": "string"},
        "pr": {
            "type": "object",
            "required": [
                "number",
                "title",
                "state",
                "merged_at",
                "user",
                "base",
                "head",
            ],
            "properties": {
                "number": {"type": "integer"},
                "title": {"type": ["string", "null"]},
                "state": {"type": "string"},
                "merged_at": {"type": ["string", "null"]},
                "user": {
                    "type": ["object", "null"],
                    "properties": {
                        "login": {"type": ["string", "null"]},
                        "id": {"type": ["integer", "null"]},
                    },
                },
                "base": {
                    "type": "object",
                    "properties": {"ref": {"type": ["string", "null"]}},
                },
                "head": {
                    "type": "object",
                    "properties": {
                        "ref": {"type": ["string", "null"]},
                        "sha": {"type": ["string", "null"]},
                    },
                },
                "merged": {"type": ["boolean", "null"]},
            },
        },
        "reviews": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {
                    "id": {"type": ["integer", "null"]},
                    "state": {"type": ["string", "null"]},
                    "user": {
                        "type": ["object", "null"],
                        "properties": {
                            "login": {"type": ["string", "null"]},
                        },
                    },
                    "submitted_at": {"type": ["string", "null"]},
                },
            },
        },
        "status_checks": {
            "type": "object",
            "required": ["combined_status", "check_runs"],
            "properties": {
                "combined_status": {
                    "type": ["object", "null"],
                    "properties": {
                        "state": {"type": ["string", "null"]},
                        "statuses": {"type": "array"},
                    },
                },
                "check_runs": {
                    "type": "array",
                    "items": {
                        "type": "object",
                        "properties": {
                            "name": {"type": ["string", "null"]},
                            "conclusion": {"type": ["string", "null"]},
                            "status": {"type": ["string", "null"]},
                            "completed_at": {"type": ["string", "null"]},
                        },
                    },
                },
            },
        },
        "commits": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {
                    "sha": {"type": ["string", "null"]},
                    "author": {
                        "type": ["object", "null"],
                        "properties": {
                            "login": {"type": ["string", "null"]},
                            "id": {"type": ["integer", "null"]},
                        },
                    },
                    "commit_author": {
                        "type": ["object", "null"],
                        "properties": {
                            "name": {"type": ["string", "null"]},
                            "email": {"type": ["string", "null"]},
                        },
                    },
                },
            },
        },
    },
}


_PR_VALIDATOR = Draft7Validator(PR_RECORD_SCHEMA)


def validate_records(records: Iterable[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Validate and return the records that conform to the schema.

    Invalid records are logged and dropped rather than aborting the
    whole pipeline — a single malformed PR response should not nuke an
    entire run. The number of dropped records is reported.
    """
    valid: List[Dict[str, Any]] = []
    dropped = 0
    for record in records:
        errors = sorted(_PR_VALIDATOR.iter_errors(record), key=lambda e: e.path)
        if errors:
            dropped += 1
            first = errors[0]
            log.error(
                "Dropping invalid record repo=%s pr=%s: %s at %s",
                record.get("repository"),
                (record.get("pr") or {}).get("number"),
                first.message,
                list(first.path),
            )
            continue
        valid.append(record)
    log.info(
        "Schema validation complete: %d valid / %d invalid",
        len(valid),
        dropped,
    )
    return valid


__all__ = ["PR_RECORD_SCHEMA", "validate_records"]
