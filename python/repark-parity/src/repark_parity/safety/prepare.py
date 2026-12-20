"""Provision the pinned local Spark runtime once, separately from offline checks."""

import sys
import tempfile
import urllib.request
from pathlib import Path

from .corpus import JAR_DIGEST
from .run import file_digest

URL = (
    "https://repo.maven.apache.org/maven2/org/apache/iceberg/"
    "iceberg-spark-runtime-4.1_2.13/1.11.0/iceberg-spark-runtime-4.1_2.13-1.11.0.jar"
)


def prepare(path: Path) -> None:
    """Download only if missing. Reject a changed artifact without replacing it."""
    if path.is_file():
        if file_digest(path) != JAR_DIGEST:
            raise ValueError(f"Wrong Iceberg runtime digest at {path}")
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=path.parent) as folder:
        dest = Path(folder) / "runtime.jar"
        urllib.request.urlretrieve(URL, dest)
        if file_digest(dest) != JAR_DIGEST:
            raise ValueError("Unexpected Iceberg artifact digest")
        dest.replace(path)


if __name__ == "__main__":
    prepare(Path(sys.argv[1]))
