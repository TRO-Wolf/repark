"""Inspect recent full PR checks and repository cache use with the authenticated GitHub CLI."""

from __future__ import annotations

import argparse
import json
import subprocess
from datetime import datetime
from statistics import median
from typing import Any


def _get(endpoint: str) -> dict[str, Any]:
    route = "repos/{owner}/{repo}/actions/" + endpoint
    return json.loads(subprocess.check_output(["gh", "api", route], text=True))


def _seconds(start: str, end: str) -> int:
    return int((datetime.fromisoformat(end) - datetime.fromisoformat(start)).total_seconds())


def _duration(seconds: float) -> str:
    minutes, remainder = divmod(round(seconds), 60)
    return f"{minutes}m{remainder:02d}s"


def _full_run(run: dict[str, Any], jobs: list[dict[str, Any]], required: str) -> int | None:
    if run["conclusion"] != "success" or not any(
        job["name"] == required and job["conclusion"] == "success" for job in jobs
    ):
        return None
    end = max(job["completed_at"] for job in jobs if job["conclusion"] == "success")
    return _seconds(run["run_started_at"], end)


def _history(workflow: str, required: str, limit: int) -> None:
    runs = _get(f"workflows/{workflow}.yml/runs?event=pull_request&status=success&per_page=50")
    print(f"\n{workflow}    revision     elapsed    run / attempt")
    durations = []
    for run in runs["workflow_runs"]:
        attempt = f"runs/{run['id']}/attempts/{run['run_attempt']}"
        jobs = _get(f"{attempt}/jobs?per_page=100")["jobs"]
        seconds = _full_run(run, jobs, required)
        if seconds is None:
            continue
        durations.append(seconds)
        print(f"  {run['head_sha'][:10]}  {_duration(seconds):>8}    {attempt}")
        if len(durations) == limit:
            break
    if durations:
        print(f"Median over {len(durations)} qualifying runs    {_duration(median(durations))}")
    else:
        print("No qualifying runs in the sample")


def main() -> None:
    """Report build times and cache storage without starting jobs or changing caches."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--limit", type=int, choices=range(1, 51), default=5, metavar="1-50")
    args = parser.parse_args()
    usage = _get("cache/usage")
    size = usage["active_caches_size_in_bytes"] / 1e9
    print(f"{usage['active_caches_count']} caches occupy {size:.2f} GB")
    _history("smoke", "build debug wheel (profile ci)", args.limit)
    _history("ci", "Rust test build (workspace)", args.limit)


if __name__ == "__main__":
    main()
