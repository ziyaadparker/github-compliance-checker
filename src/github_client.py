"""
Thin, resilient GitHub REST API client.

Features
--------
* Handles Link-header pagination.
* Retries with exponential backoff + jitter for transient errors
  (connection errors, 5xx, secondary rate limits, 403s flagged with
  ``x-ratelimit-remaining: 0``).
* Proactively sleeps when ``x-ratelimit-remaining`` drops near zero.
* Thread-safe: a single :class:`GitHubClient` instance is designed to be
  shared across a thread pool.

The client deliberately stays minimal; higher-level orchestration
(fetching all PRs + related resources) lives in :mod:`src.extract`.
"""

from __future__ import annotations

import random
import threading
import time
from typing import Any, Dict, Iterable, Iterator, List, Optional, Tuple
from urllib.parse import parse_qs, urlparse

import requests
from requests import Response

from src.config import SETTINGS, Settings
from src.logger import get_logger

log = get_logger(__name__)

JsonDict = Dict[str, Any]


class GitHubAPIError(RuntimeError):
    """Raised when the GitHub API returns a non-recoverable error."""

    def __init__(self, message: str, status_code: Optional[int] = None) -> None:
        super().__init__(message)
        self.status_code = status_code


class GitHubClient:
    """Resilient GitHub REST v3 client."""

    def __init__(self, settings: Settings = SETTINGS) -> None:
        self._settings = settings
        self._session = requests.Session()
        headers: Dict[str, str] = {
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2022-11-28",
            "User-Agent": "scytale-compliance-monitor/1.0",
        }
        if settings.github_token:
            headers["Authorization"] = f"Bearer {settings.github_token}"
        self._session.headers.update(headers)
        self._rate_lock = threading.Lock()

    # ------------------------------------------------------------------
    # Rate-limit handling
    # ------------------------------------------------------------------
    def _respect_rate_limit(self, response: Response) -> None:
        """Sleep if we are too close to the hourly rate limit.

        GitHub exposes ``x-ratelimit-remaining`` and ``x-ratelimit-reset``
        (unix timestamp). We leave a small buffer so other consumers can
        still make calls without tripping the limit.
        """
        remaining_raw = response.headers.get("x-ratelimit-remaining")
        reset_raw = response.headers.get("x-ratelimit-reset")
        if remaining_raw is None or reset_raw is None:
            return
        try:
            remaining = int(remaining_raw)
            reset_at = int(reset_raw)
        except ValueError:
            return
        if remaining > self._settings.rate_limit_buffer:
            return
        now = int(time.time())
        sleep_for = max(0, reset_at - now) + 1
        with self._rate_lock:
            log.warning(
                "Approaching GitHub rate limit (remaining=%s). "
                "Sleeping %ss until reset.",
                remaining,
                sleep_for,
            )
            time.sleep(sleep_for)

    # ------------------------------------------------------------------
    # Low-level request with retries
    # ------------------------------------------------------------------
    def _request(
        self,
        method: str,
        url: str,
        params: Optional[Dict[str, Any]] = None,
    ) -> Response:
        """Issue a request with retry + backoff.

        Retries on: connection errors, read timeouts, HTTP 5xx, HTTP 429
        ("too many requests"), and HTTP 403 that is caused by rate
        limiting (``x-ratelimit-remaining: 0`` or "secondary rate limit"
        in the body).
        """
        attempt = 0
        last_exc: Optional[BaseException] = None
        while attempt < self._settings.max_retries:
            attempt += 1
            try:
                response = self._session.request(
                    method=method,
                    url=url,
                    params=params,
                    timeout=self._settings.request_timeout,
                )
            except (requests.ConnectionError, requests.Timeout) as exc:
                last_exc = exc
                delay = self._compute_backoff(attempt)
                log.warning(
                    "Network error on %s %s (attempt %d/%d): %s. Retrying in %.1fs.",
                    method,
                    url,
                    attempt,
                    self._settings.max_retries,
                    exc,
                    delay,
                )
                time.sleep(delay)
                continue

            # Always peek at rate-limit headers, even on success.
            self._respect_rate_limit(response)

            if response.status_code < 400:
                return response

            if self._should_retry(response):
                delay = self._retry_delay(response, attempt)
                log.warning(
                    "Retryable HTTP %d on %s %s (attempt %d/%d). Retrying in %.1fs. body=%s",
                    response.status_code,
                    method,
                    url,
                    attempt,
                    self._settings.max_retries,
                    delay,
                    _truncate(response.text, 200),
                )
                time.sleep(delay)
                continue

            raise GitHubAPIError(
                f"GitHub API error {response.status_code} for {method} {url}: "
                f"{_truncate(response.text, 500)}",
                status_code=response.status_code,
            )

        raise GitHubAPIError(
            f"Exceeded max retries ({self._settings.max_retries}) for {method} {url}: "
            f"{last_exc!r}"
        )

    @staticmethod
    def _should_retry(response: Response) -> bool:
        if response.status_code >= 500:
            return True
        if response.status_code == 429:
            return True
        if response.status_code == 403:
            remaining = response.headers.get("x-ratelimit-remaining")
            if remaining == "0":
                return True
            # Secondary (abuse) rate limits.
            body = (response.text or "").lower()
            if "secondary rate limit" in body or "abuse detection" in body:
                return True
        return False

    def _retry_delay(self, response: Response, attempt: int) -> float:
        retry_after = response.headers.get("retry-after")
        if retry_after is not None:
            try:
                return float(retry_after)
            except ValueError:
                pass
        if response.status_code in (403, 429):
            reset_raw = response.headers.get("x-ratelimit-reset")
            if reset_raw:
                try:
                    delay = int(reset_raw) - int(time.time())
                    if delay > 0:
                        return float(delay + 1)
                except ValueError:
                    pass
        return self._compute_backoff(attempt)

    def _compute_backoff(self, attempt: int) -> float:
        # Exponential backoff with full jitter, capped.
        base = self._settings.backoff_base
        cap = self._settings.backoff_cap
        expo = min(cap, base * (2 ** (attempt - 1)))
        return random.uniform(0, expo)

    # ------------------------------------------------------------------
    # Public helpers
    # ------------------------------------------------------------------
    def get_json(
        self,
        path: str,
        params: Optional[Dict[str, Any]] = None,
    ) -> Any:
        """GET a single JSON document from the API."""
        url = self._absolute(path)
        response = self._request("GET", url, params=params)
        return response.json()

    def paginate(
        self,
        path: str,
        params: Optional[Dict[str, Any]] = None,
    ) -> Iterator[JsonDict]:
        """Yield every item from a paginated list endpoint.

        GitHub signals "next page" via an RFC 5988 ``Link`` header. We
        prefer that over computing page numbers ourselves because it
        works for both classic and search APIs.
        """
        params = dict(params or {})
        params.setdefault("per_page", self._settings.per_page)
        url: Optional[str] = self._absolute(path)
        first = True
        while url:
            response = self._request("GET", url, params=params if first else None)
            first = False
            payload = response.json()
            if not isinstance(payload, list):
                raise GitHubAPIError(
                    f"Expected list payload from {url}, got {type(payload).__name__}"
                )
            for item in payload:
                yield item
            url = _next_link(response.headers.get("Link"))

    def _absolute(self, path: str) -> str:
        if path.startswith("http://") or path.startswith("https://"):
            return path
        return f"{self._settings.github_api_base.rstrip('/')}/{path.lstrip('/')}"


def _next_link(link_header: Optional[str]) -> Optional[str]:
    """Parse the ``Link`` header and return the URL tagged ``rel="next"``."""
    if not link_header:
        return None
    for part in link_header.split(","):
        segments = [s.strip() for s in part.split(";")]
        if len(segments) < 2:
            continue
        url_part = segments[0]
        if not (url_part.startswith("<") and url_part.endswith(">")):
            continue
        url = url_part[1:-1]
        for seg in segments[1:]:
            if seg == 'rel="next"':
                return url
    return None


def _truncate(text: str, limit: int) -> str:
    if text is None:
        return ""
    if len(text) <= limit:
        return text
    return text[:limit] + "...<truncated>"


# ------------------------------------------------------------------
# Utility: parse org/repo from various URL forms
# ------------------------------------------------------------------
def parse_owner_repo(url_or_full_name: str) -> Tuple[str, str]:
    """Parse an ``owner/repo`` tuple from an HTML URL or ``owner/repo``
    string."""
    text = url_or_full_name.strip()
    if text.startswith("http://") or text.startswith("https://"):
        path = urlparse(text).path.strip("/")
    else:
        path = text
    parts = path.split("/")
    if len(parts) < 2:
        raise ValueError(f"Cannot parse owner/repo from {url_or_full_name!r}")
    return parts[0], parts[1]


__all__ = [
    "GitHubClient",
    "GitHubAPIError",
    "parse_owner_repo",
]
