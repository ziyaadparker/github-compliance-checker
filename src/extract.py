"""
Extract task.

For every repository belonging to the target GitHub organization we
collect:

* Closed pull requests (metadata).
* Reviews for each PR.
* Combined commit status + check runs for each PR's head SHA.
* The list of commits inside each PR.

The result is a single JSON file saved to ``data/raw/<run_id>.json`` and
the path is returned (so the Airflow ``extract`` task can push it to
XCom for downstream tasks).
"""

from __future__ import annotations

import json
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

from src.config import SETTINGS, Settings, as_repo_relative, ensure_directories
from src.github_client import GitHubAPIError, GitHubClient
from src.logger import get_logger

log = get_logger(__name__)


@dataclass
class ExtractResult:
    """Small value object returned to the Airflow task."""

    output_path: str
    run_id: str
    repositories: int
    pull_requests: int


def _list_repositories(client: GitHubClient, org: str) -> List[Dict[str, Any]]:
    log.info("Listing repositories for org %s", org)
    repos = list(client.paginate(f"/orgs/{org}/repos", params={"type": "all"}))
    # Deterministic ordering makes logs easier to read.
    repos.sort(key=lambda r: r.get("name", ""))
    log.info("Found %d repositories in org %s", len(repos), org)
    return repos


def _list_closed_prs(
    client: GitHubClient,
    owner: str,
    repo: str,
    only_closed: bool,
) -> List[Dict[str, Any]]:
    state = "closed" if only_closed else "all"
    path = f"/repos/{owner}/{repo}/pulls"
    prs = list(
        client.paginate(
            path,
            params={"state": state, "sort": "updated", "direction": "desc"},
        )
    )
    log.info("repo=%s/%s pulls=%d state=%s", owner, repo, len(prs), state)
    return prs


def _fetch_reviews(client: GitHubClient, owner: str, repo: str, number: int) -> List[Dict[str, Any]]:
    return list(client.paginate(f"/repos/{owner}/{repo}/pulls/{number}/reviews"))


def _fetch_commits(client: GitHubClient, owner: str, repo: str, number: int) -> List[Dict[str, Any]]:
    return list(client.paginate(f"/repos/{owner}/{repo}/pulls/{number}/commits"))


def _fetch_status_checks(
    client: GitHubClient,
    owner: str,
    repo: str,
    ref: str,
) -> Dict[str, Any]:
    """Fetch both the legacy combined status and the modern check runs.

    GitHub splits CI signal across two APIs:

    * ``/commits/{ref}/status`` — the classic "Statuses API" (e.g. Travis,
      old CircleCI integrations).
    * ``/commits/{ref}/check-runs`` — the "Checks API" (GitHub Actions,
      modern integrations).

    For a faithful compliance signal we must consider both.
    """
    combined: Optional[Dict[str, Any]] = None
    try:
        combined = client.get_json(f"/repos/{owner}/{repo}/commits/{ref}/status")
    except GitHubAPIError as exc:
        log.warning(
            "Combined status unavailable for %s/%s@%s: %s",
            owner,
            repo,
            ref,
            exc,
        )

    check_runs: List[Dict[str, Any]] = []
    try:
        # The check-runs endpoint nests the list under "check_runs" and
        # still paginates via Link headers when results are large.
        path = f"/repos/{owner}/{repo}/commits/{ref}/check-runs"
        payload = client.get_json(path, params={"per_page": 100})
        if isinstance(payload, dict):
            check_runs = payload.get("check_runs") or []
    except GitHubAPIError as exc:
        log.warning(
            "Check-runs unavailable for %s/%s@%s: %s",
            owner,
            repo,
            ref,
            exc,
        )

    return {"combined_status": combined, "check_runs": check_runs}


def _slim_pr(pr: Dict[str, Any]) -> Dict[str, Any]:
    """Keep only the PR fields we actually need downstream."""
    user = pr.get("user") or {}
    base = pr.get("base") or {}
    head = pr.get("head") or {}
    return {
        "number": pr.get("number"),
        "title": pr.get("title"),
        "state": pr.get("state"),
        "merged": pr.get("merged"),
        "merged_at": pr.get("merged_at"),
        "user": {"login": user.get("login"), "id": user.get("id")},
        "base": {"ref": base.get("ref")},
        "head": {"ref": head.get("ref"), "sha": head.get("sha")},
        "html_url": pr.get("html_url"),
    }


def _slim_review(review: Dict[str, Any]) -> Dict[str, Any]:
    user = review.get("user") or {}
    return {
        "id": review.get("id"),
        "state": review.get("state"),
        "user": {"login": user.get("login"), "id": user.get("id")},
        "submitted_at": review.get("submitted_at"),
    }


def _slim_commit(commit: Dict[str, Any]) -> Dict[str, Any]:
    author = commit.get("author") or {}
    raw_commit = commit.get("commit") or {}
    commit_author = raw_commit.get("author") or {}
    return {
        "sha": commit.get("sha"),
        "author": {"login": author.get("login"), "id": author.get("id")},
        "commit_author": {
            "name": commit_author.get("name"),
            "email": commit_author.get("email"),
            "date": commit_author.get("date"),
        },
        "message": raw_commit.get("message"),
    }


def _build_pr_record(
    client: GitHubClient,
    owner: str,
    repo: str,
    pr: Dict[str, Any],
) -> Optional[Dict[str, Any]]:
    """Fetch all related resources for a single PR and assemble a record.

    Returning ``None`` indicates the PR should be skipped (e.g. head SHA
    missing, which can happen for closed PRs whose branch was deleted).
    The caller will filter those out.
    """
    number = pr.get("number")
    head = pr.get("head") or {}
    head_sha = head.get("sha")
    try:
        reviews = _fetch_reviews(client, owner, repo, number)
        commits = _fetch_commits(client, owner, repo, number)
        status_checks: Dict[str, Any]
        if head_sha:
            status_checks = _fetch_status_checks(client, owner, repo, head_sha)
        else:
            log.warning(
                "PR %s/%s#%s has no head.sha; status checks cannot be fetched.",
                owner,
                repo,
                number,
            )
            status_checks = {"combined_status": None, "check_runs": []}
    except GitHubAPIError as exc:
        log.error(
            "Failed to fully extract PR %s/%s#%s: %s",
            owner,
            repo,
            number,
            exc,
        )
        return None

    return {
        "repository": repo,
        "owner": owner,
        "pr": _slim_pr(pr),
        "reviews": [_slim_review(r) for r in reviews],
        "status_checks": status_checks,
        "commits": [_slim_commit(c) for c in commits],
    }


def run_extract(
    settings: Settings = SETTINGS,
    run_id: Optional[str] = None,
) -> ExtractResult:
    """Extract all compliance-relevant data for the configured org.

    Parameters
    ----------
    settings:
        Runtime settings. Defaults to module-level :data:`SETTINGS`.
    run_id:
        Logical id of this run. If omitted, a UTC timestamp is used.
        Airflow passes ``ts_nodash`` so the output file aligns with the
        task's logical run.
    """
    ensure_directories()
    if run_id is None:
        run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")

    client = GitHubClient(settings=settings)
    repos = _list_repositories(client, settings.github_org)

    # Step 1: list PRs per repo (cheap, sequential is fine and keeps
    # pagination simple). If repo count balloons, this loop can be
    # parallelized too.
    jobs: List[tuple] = []  # (owner, repo_name, pr)
    for repo in repos:
        name = repo.get("name")
        if not name:
            continue
        try:
            prs = _list_closed_prs(
                client,
                settings.github_org,
                name,
                settings.only_closed_prs,
            )
        except GitHubAPIError as exc:
            log.error("Skipping repo %s: %s", name, exc)
            continue
        for pr in prs:
            if settings.require_merged and not pr.get("merged_at"):
                continue
            jobs.append((settings.github_org, name, pr))

    log.info(
        "Prepared %d PR extraction jobs across %d repos (workers=%d)",
        len(jobs),
        len(repos),
        settings.max_workers,
    )

    # Step 2: fan out PR-level extraction across a thread pool. Each
    # job performs 3 dependent API calls, so I/O parallelism pays off
    # substantially.
    records: List[Dict[str, Any]] = []
    with ThreadPoolExecutor(max_workers=settings.max_workers) as pool:
        futures = {
            pool.submit(_build_pr_record, client, owner, repo, pr): (owner, repo, pr.get("number"))
            for (owner, repo, pr) in jobs
        }
        for future in as_completed(futures):
            owner, repo, number = futures[future]
            try:
                record = future.result()
            except Exception as exc:  # defensive: should be caught inside
                log.exception(
                    "Unhandled error building record for %s/%s#%s: %s",
                    owner,
                    repo,
                    number,
                    exc,
                )
                continue
            if record is not None:
                records.append(record)

    # Stable ordering for deterministic downstream output / diffs.
    records.sort(key=lambda r: (r["repository"], r["pr"]["number"]))

    output_path = Path(settings.raw_dir) / f"github_raw_{run_id}.json"
    payload = {
        "run_id": run_id,
        "extracted_at": datetime.now(timezone.utc).isoformat(),
        "org": settings.github_org,
        "repositories": [r.get("name") for r in repos if r.get("name")],
        "records": records,
    }
    with open(output_path, "w", encoding="utf-8") as fh:
        json.dump(payload, fh, indent=2, sort_keys=False)

    rel_out = as_repo_relative(output_path, settings)
    log.info(
        "Extract complete: %d records -> %s",
        len(records),
        rel_out,
    )
    return ExtractResult(
        output_path=rel_out,
        run_id=run_id,
        repositories=len(repos),
        pull_requests=len(records),
    )


def main() -> None:
    """CLI entry point: ``python -m src.extract``."""
    result = run_extract()
    print(json.dumps(asdict(result), indent=2))


if __name__ == "__main__":
    main()
