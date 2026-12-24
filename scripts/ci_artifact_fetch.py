#!/usr/bin/env python3
from __future__ import annotations

import argparse
import concurrent.futures
import hashlib
import os
import sys
import time
import urllib.error
import urllib.request
from collections.abc import Callable, Sequence
from pathlib import Path

API = "https://api.github.com"
CONNECTIONS = 16
ATTEMPTS = 3
CHUNK = 4 << 20


class _Refuse(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args: object, **kwargs: object) -> None:
        return None


def _retried[T](call: Callable[[], T]) -> T:
    for attempt in range(1, ATTEMPTS):
        try:
            return call()
        except OSError:
            time.sleep(attempt)
    return call()


def blob_url(api: str, repository: str, artifact: str, token: str) -> str:
    """Return the signed storage URL the artifact download endpoint redirects to."""
    request = urllib.request.Request(
        f"{api}/repos/{repository}/actions/artifacts/{artifact}/zip",
        headers={"Authorization": f"Bearer {token}", "Accept": "application/vnd.github+json"},
    )
    try:
        with urllib.request.build_opener(_Refuse).open(request, timeout=60):
            pass
    except urllib.error.HTTPError as error:
        location = error.headers.get("Location")
        if error.code in (301, 302, 303, 307, 308) and location:
            return location
        raise
    raise RuntimeError(f"artifact {artifact}: the download endpoint did not redirect")


def _size(url: str) -> int:
    request = urllib.request.Request(url, headers={"Range": "bytes=0-0"})
    with urllib.request.urlopen(request, timeout=60) as response:
        return int(response.headers["Content-Range"].rsplit("/", 1)[1])


def _fetch_range(url: str, path: str, start: int, end: int) -> None:
    for attempt in range(1, ATTEMPTS + 1):
        request = urllib.request.Request(url, headers={"Range": f"bytes={start}-{end}"})
        descriptor = os.open(path, os.O_WRONLY)
        try:
            offset = start
            with urllib.request.urlopen(request, timeout=300) as response:
                while chunk := response.read(CHUNK):
                    os.pwrite(descriptor, chunk, offset)
                    offset += len(chunk)
            if offset == end + 1:
                return
            problem = f"range {start}-{end} ended at {offset}"
        except (OSError, urllib.error.URLError) as error:
            problem = f"range {start}-{end}: {error}"
        finally:
            os.close(descriptor)
        if attempt == ATTEMPTS:
            raise RuntimeError(problem)
        time.sleep(attempt)


def download(url: str, path: str, connections: int = CONNECTIONS) -> int:
    """Download the whole object at url into path over parallel byte ranges; return its size."""
    size = _retried(lambda: _size(url))
    with Path(path).open("wb") as handle:
        handle.truncate(size)
    step = max(1, -(-size // connections))
    ranges = [(start, min(start + step, size) - 1) for start in range(0, size, step)]
    with concurrent.futures.ThreadPoolExecutor(max(1, len(ranges))) as pool:
        for future in [pool.submit(_fetch_range, url, path, *part) for part in ranges]:
            future.result()
    return size


def sha256(path: str) -> str:
    """Return the hexadecimal SHA-256 of a file."""
    digest = hashlib.sha256()
    with Path(path).open("rb") as handle:
        while chunk := handle.read(CHUNK):
            digest.update(chunk)
    return digest.hexdigest()


def main(argv: Sequence[str]) -> int:
    """Download one unzipped artifact of a run and check it against its upload digest."""
    parser = argparse.ArgumentParser(prog="ci_artifact_fetch")
    parser.add_argument("artifact")
    parser.add_argument("digest")
    parser.add_argument("destination")
    arguments = parser.parse_args(argv)
    began = time.monotonic()
    url = _retried(
        lambda: blob_url(
            os.environ.get("GITHUB_API_URL", API),
            os.environ["GITHUB_REPOSITORY"],
            arguments.artifact,
            os.environ["GH_TOKEN"],
        )
    )
    size = download(url, arguments.destination)
    fetched = time.monotonic()
    expected = arguments.digest.removeprefix("sha256:").lower()
    found = sha256(arguments.destination)
    if found != expected:
        print(
            f"ERROR: artifact {arguments.artifact} has SHA-256 {found}, the upload said {expected}",
            file=sys.stderr,
        )
        return 1
    print(
        f"artifact {arguments.artifact}: {size} bytes in {fetched - began:.1f} s over "
        f"{CONNECTIONS} ranges, SHA-256 checked in {time.monotonic() - fetched:.1f} s"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
