from __future__ import annotations

import gzip
import hashlib
import json
import re
from collections.abc import Iterable, Sequence
from pathlib import Path
from typing import Any

from repark_parity.icematrix.cells import DATA_DIR

SPARK_ANSWERS = DATA_DIR / "spark.jsonl.gz"
OVERRIDES = DATA_DIR / "overrides.json"
CHECKSUMS = DATA_DIR / "checksums.json"
MATRICES = DATA_DIR / "matrices"
MACHINE_PATH = re.compile(r"(?:^|[^A-Za-z0-9_.<>-])/(?:tmp|home|Users|root|var/folders)/")


def read_text(path: Path) -> str:
    """Return a file's text, decompressing a `.gz` file."""
    data = path.read_bytes()
    return (gzip.decompress(data) if path.suffix == ".gz" else data).decode("utf-8")


def write_text(path: Path, text: str) -> None:
    """Write text, compressed with a fixed header when the path ends in `.gz`, then rename."""
    path.parent.mkdir(parents=True, exist_ok=True)
    data = text.encode("utf-8")
    if path.suffix == ".gz":
        data = gzip.compress(data, compresslevel=9, mtime=0)
    temporary = path.with_name(path.name + ".partial")
    temporary.write_bytes(data)
    temporary.replace(path)


def encode_lines(records: Iterable[dict[str, Any]]) -> str:
    """Return records as sorted-key ASCII JSON lines."""
    return "".join(json.dumps(r, sort_keys=True, ensure_ascii=True) + "\n" for r in records)


def read_answers(paths: Sequence[Path]) -> dict[str, dict[str, Any]]:
    """Return the answers in JSON-lines files by cell id; a duplicate id fails."""
    answers: dict[str, dict[str, Any]] = {}
    for path in paths:
        for number, line in enumerate(read_text(path).splitlines(), 1):
            if not line.strip():
                continue
            record = json.loads(line)
            if record["id"] in answers:
                raise ValueError(f"{path}:{number}: second answer for {record['id']}")
            answers[record["id"]] = record
    return answers


def read_json(path: Path) -> Any:
    """Return a JSON file's value, decompressing a `.gz` file."""
    return json.loads(read_text(path))


def write_json(path: Path, value: Any) -> None:
    """Write a value as indented sorted-key ASCII JSON."""
    write_text(path, json.dumps(value, indent=1, sort_keys=True, ensure_ascii=True) + "\n")


def read_overrides(path: Path = OVERRIDES) -> dict[str, Any]:
    """Return the overrides by cell id."""
    return read_json(path)


def file_digest(path: Path) -> str:
    """Return the SHA-256 of a file's bytes."""
    return hashlib.sha256(path.read_bytes()).hexdigest()


def stored_files() -> list[Path]:
    """Return every stored data file the checksum manifest covers."""
    return sorted(
        p
        for p in DATA_DIR.rglob("*")
        if p.is_file() and p != CHECKSUMS and p.suffix != ".partial" and p.name != "map.md"
    )


def write_checksums() -> dict[str, str]:
    """Rewrite the checksum manifest from the stored files and return it."""
    manifest = {p.relative_to(DATA_DIR).as_posix(): file_digest(p) for p in stored_files()}
    write_json(CHECKSUMS, manifest)
    return manifest


def checksum_problems() -> list[str]:
    """Return every difference between the stored files and the checksum manifest."""
    manifest: dict[str, str] = read_json(CHECKSUMS)
    actual = {p.relative_to(DATA_DIR).as_posix(): file_digest(p) for p in stored_files()}
    problems = [f"{name}: not in checksums.json" for name in sorted(set(actual) - set(manifest))]
    problems += [f"{name}: listed but missing" for name in sorted(set(manifest) - set(actual))]
    problems += [
        f"{name}: SHA-256 differs from checksums.json"
        for name in sorted(set(actual) & set(manifest))
        if actual[name] != manifest[name]
    ]
    return problems


def machine_path_problems(path: Path) -> list[str]:
    """Return the lines of a stored text that hold an absolute machine path."""
    lines = read_text(path).splitlines()
    return [
        f"{path.name}:{n}: machine path"
        for n, line in enumerate(lines, 1)
        if MACHINE_PATH.search(line)
    ]
