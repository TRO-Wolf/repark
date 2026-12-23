"""Provision the pinned local Spark runtime once, separately from offline checks."""

import http.client
import logging
import sys
import tempfile
import urllib.request
from pathlib import Path

from .corpus import JAR_DIGEST
from .run import file_digest

_ROOTS = (
    "https://repo.maven.apache.org/maven2",
    "https://maven-central.storage-download.googleapis.com/maven2",
)
_ARTIFACT = (
    "/org/apache/iceberg/"
    "iceberg-spark-runtime-4.1_2.13/1.11.0/iceberg-spark-runtime-4.1_2.13-1.11.0.jar"
)


def _download() -> bytes:
    for root in _ROOTS:
        try:
            with urllib.request.urlopen(root + _ARTIFACT, timeout=45) as response:
                return response.read()
        except (OSError, http.client.HTTPException) as exc:
            logging.warning("Iceberg runtime download failed from %s (%s)", root, exc)
    raise RuntimeError("Could not retrieve the pinned Iceberg runtime from either repository")


def prepare(path: Path) -> None:
    """Download only if missing. Reject a changed artifact without replacing it."""
    if path.is_file():
        if file_digest(path) != JAR_DIGEST:
            raise ValueError(f"Wrong Iceberg runtime digest at {path}")
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=path.parent) as folder:
        dest = Path(folder) / "runtime.jar"
        dest.write_bytes(_download())
        if file_digest(dest) != JAR_DIGEST:
            raise ValueError("Unexpected Iceberg artifact digest")
        dest.replace(path)


if __name__ == "__main__":
    prepare(Path(sys.argv[1]))
