#!/usr/bin/env python3
from __future__ import annotations

import argparse
import json
import os
import sys
import urllib.parse
import urllib.request
from collections.abc import Mapping, Sequence

import ci_rust_cache

API = "https://api.github.com"
PAGE = 100


def stale(
    caches: Sequence[Mapping], families: Sequence[str], runner: str, ref: str, keep: int
) -> list[Mapping]:
    """Return the caches on ref beyond each family's newest builds, older versions included."""
    found: list[Mapping] = []
    own = [cache for cache in caches if cache["ref"] == ref]
    for family in families:
        current = sorted(
            (
                cache
                for cache in own
                if cache["key"].startswith(f"{ci_rust_cache.VERSION}-{family}-{runner}-")
            ),
            key=lambda cache: cache["created_at"],
            reverse=True,
        )
        found += current[keep:]
        if current:
            found += [
                cache
                for cache in own
                if cache["key"].startswith(f"{ci_rust_cache.PREVIOUS}-{family}-{runner}-")
            ]
    return found


def _request(method: str, url: str, token: str) -> bytes:
    request = urllib.request.Request(
        url,
        method=method,
        headers={
            "Authorization": f"Bearer {token}",
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2022-11-28",
        },
    )
    with urllib.request.urlopen(request, timeout=60) as response:
        return response.read()


def listing(api: str, repository: str, token: str) -> list[dict]:
    """Return every cache of the repository, across all pages."""
    found: list[dict] = []
    page = 1
    while True:
        query = urllib.parse.urlencode({"per_page": PAGE, "page": page})
        body = json.loads(
            _request("GET", f"{api}/repos/{repository}/actions/caches?{query}", token)
        )
        found += body["actions_caches"]
        if len(body["actions_caches"]) < PAGE:
            return found
        page += 1


def _gigabytes(caches: Sequence[Mapping]) -> str:
    return f"{sum(cache['size_in_bytes'] for cache in caches) / 1e9:.2f} GB"


def main(argv: Sequence[str]) -> int:
    """Delete the Rust build caches a trusted push superseded, or print them with --dry-run."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--family", action="append", required=True)
    parser.add_argument("--keep", type=int, default=1)
    parser.add_argument("--dry-run", action="store_true")
    arguments = parser.parse_args(argv)
    environment = os.environ
    ref = environment.get("GITHUB_REF", "")
    event = environment.get("GITHUB_EVENT_NAME", "")
    trusted = ref in ci_rust_cache.TRUSTED_REFS and event == "push"
    if not arguments.dry_run and not trusted:
        print(f"ERROR: only a push to a trusted ref prunes caches, not {event} on {ref}")
        return 1
    if arguments.keep < 1:
        print("ERROR: --keep must leave at least the newest build")
        return 1
    api = environment.get("GITHUB_API_URL", API)
    repository = environment["GITHUB_REPOSITORY"]
    token = environment["GH_TOKEN"]
    runner = (
        f"{environment.get('RUNNER_OS', 'Linux')}-{environment.get('RUNNER_ARCH', 'X64').lower()}"
    )
    caches = listing(api, repository, token)
    doomed = stale(caches, arguments.family, runner, ref, arguments.keep)
    verb = "would delete" if arguments.dry_run else "delete"
    for cache in doomed:
        print(f"{verb} {cache['key']} ({cache['size_in_bytes']} bytes, {cache['ref']})")
        if not arguments.dry_run:
            _request("DELETE", f"{api}/repos/{repository}/actions/caches/{cache['id']}", token)
    kept = [cache for cache in caches if cache not in doomed]
    print(
        f"cache store: {len(caches)} caches, {_gigabytes(caches)}; after the prune "
        f"{len(kept)} caches, {_gigabytes(kept)}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
