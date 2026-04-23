"""Tests for the resilient GitHub client (pagination + retry logic)."""

from __future__ import annotations

import responses
from responses.matchers import query_param_matcher

from src.config import Settings
from src.github_client import GitHubClient, _next_link


def _fast_settings() -> Settings:
    """Settings tuned for tests: no real sleeps."""
    return Settings(
        github_token=None,
        max_retries=3,
        backoff_base=0.0,
        backoff_cap=0.0,
        rate_limit_buffer=0,
        request_timeout=1,
    )


def test_next_link_parses_rfc5988_header() -> None:
    header = (
        "<https://api.github.com/x?page=2>; rel=\"next\", "
        "<https://api.github.com/x?page=5>; rel=\"last\""
    )
    assert _next_link(header) == "https://api.github.com/x?page=2"
    assert _next_link(None) is None
    assert _next_link("<https://a>; rel=\"last\"") is None


@responses.activate
def test_paginate_follows_link_header() -> None:
    responses.add(
        responses.GET,
        "https://api.github.com/orgs/x/repos",
        json=[{"name": "a"}],
        status=200,
        headers={
            "Link": '<https://api.github.com/orgs/x/repos?page=2>; rel="next"'
        },
    )
    responses.add(
        responses.GET,
        "https://api.github.com/orgs/x/repos",
        json=[{"name": "b"}],
        status=200,
        match=[query_param_matcher({"page": "2"})],
    )
    client = GitHubClient(settings=_fast_settings())
    items = list(client.paginate("/orgs/x/repos"))
    assert [i["name"] for i in items] == ["a", "b"]


@responses.activate
def test_retries_on_server_error_then_succeeds() -> None:
    responses.add(
        responses.GET,
        "https://api.github.com/orgs/x/repos",
        json={"message": "boom"},
        status=503,
    )
    responses.add(
        responses.GET,
        "https://api.github.com/orgs/x/repos",
        json=[{"name": "a"}],
        status=200,
    )
    client = GitHubClient(settings=_fast_settings())
    items = list(client.paginate("/orgs/x/repos"))
    assert [i["name"] for i in items] == ["a"]


@responses.activate
def test_retries_on_secondary_rate_limit_403() -> None:
    responses.add(
        responses.GET,
        "https://api.github.com/orgs/x/repos",
        json={"message": "You have exceeded a secondary rate limit"},
        status=403,
        headers={"x-ratelimit-remaining": "0", "x-ratelimit-reset": "0"},
    )
    responses.add(
        responses.GET,
        "https://api.github.com/orgs/x/repos",
        json=[],
        status=200,
    )
    client = GitHubClient(settings=_fast_settings())
    items = list(client.paginate("/orgs/x/repos"))
    assert items == []
