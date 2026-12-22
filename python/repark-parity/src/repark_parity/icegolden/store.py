from __future__ import annotations

import hashlib
import json
import lzma
from pathlib import Path

from .canon import digest
from .decode import Record

DATA = Path(__file__).with_name("data")
MANIFEST = DATA / "manifest.json"
NAMES = ("staging", "spark")


def write(path: Path, content: Record, about: Record) -> Record:
    """Write a recording with its origin and return the digests that identify it."""
    about = {**about, "content_sha256": digest(content)}
    text = json.dumps({"about": about, "content": content}, sort_keys=True, separators=(",", ":"))
    raw = lzma.compress(text.encode(), preset=9 | lzma.PRESET_EXTREME)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(raw)
    return {**about, "file_sha256": hashlib.sha256(raw).hexdigest()}


def read(path: Path) -> tuple[Record, Record]:
    """Return a recording's origin and content after checking the content digest."""
    document = json.loads(lzma.decompress(path.read_bytes()))
    about, content = document["about"], document["content"]
    if digest(content) != about["content_sha256"]:
        raise ValueError(f"{path.name} does not match its content digest")
    return about, content


def committed(name: str) -> Path:
    """Return the path of a committed recording: the staging wheel or the Spark reference."""
    if name not in NAMES:
        raise ValueError(f"Unknown recording {name}")
    return DATA / f"{name}.json.xz"


def write_committed(name: str, content: Record, about: Record) -> None:
    """Replace a committed recording and the manifest entry that pins it."""
    entries = json.loads(MANIFEST.read_text()) if MANIFEST.is_file() else {}
    entries[name] = write(committed(name), content, about)
    MANIFEST.write_text(json.dumps(entries, indent=2, sort_keys=True) + "\n")


def read_committed(name: str) -> tuple[Record, Record]:
    """Return a committed recording. Refuse a file that its manifest does not name."""
    path = committed(name)
    entry = json.loads(MANIFEST.read_text())[name]
    if hashlib.sha256(path.read_bytes()).hexdigest() != entry["file_sha256"]:
        raise ValueError(f"The committed {name} recording changed without its manifest")
    about, content = read(path)
    if about["content_sha256"] != entry["content_sha256"]:
        raise ValueError(f"The committed {name} recording and its manifest disagree")
    return about, content
