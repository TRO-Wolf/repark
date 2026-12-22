from __future__ import annotations

import datetime
import decimal
import hashlib
import json
import re
from pathlib import Path
from typing import Any

from .decode import AvroFile, Record
from .rows import local

UUID = re.compile(r"[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}")
COUNTER = re.compile(r"(?<![0-9A-Za-z])\d{5}(?!\d)")
LONG = re.compile(r"(?<!\d)\d{6,19}(?!\d)")
DELETE_PATH = 2147483546
DELETE_POSITION = 2147483545
SNAPSHOT_SIZES = {
    "added-files-size": "added",
    "removed-files-size": "removed",
    "total-files-size": "total",
}
SIZE_KEYS = {
    "file_size_in_bytes": "file_path",
    "manifest_length": "manifest_path",
    "file-size-in-bytes": "statistics-path",
}
SHARED_KEYS = {"avro.schema", "schema", "iceberg.schema", "partition-spec"}
SCHEME = re.compile(r"^file:(?://)?(?=/)")


def digest(value: Any) -> str:
    """Return the SHA-256 of a JSON value with sorted keys."""
    return hashlib.sha256(json.dumps(value, sort_keys=True).encode()).hexdigest()


class Canon:
    """Replace the values of one table that change from run to run with ordinals."""

    def __init__(self, root: Path, table: Path, user: str) -> None:
        """Start with an empty name book for the table directory."""
        self.root = str(root)
        self.table = str(table)
        self.user = user
        self.snapshots: dict[int, str] = {}
        self.moments: dict[int, int] = {}
        self.uuids: dict[str, str] = {}
        self.labels: dict[str, str] = {}
        self.counts: dict[str, int] = {}
        self.sizes: dict[str, int] = {}
        self.footers: dict[str, int] = {}
        self.parquet: dict[str, Record] = {}
        self.blobs: set[tuple[str, int, int]] = set()
        self.exact: set[str] = set()
        self.shared: dict[str, Any] = {}

    def add_snapshots(self, snapshots: list[Record]) -> list[Record]:
        """Name each new snapshot by sequence number and return the new ones in that order."""
        fresh = [item for item in snapshots if item["snapshot-id"] not in self.snapshots]
        fresh.sort(key=lambda item: (item.get("sequence-number", 0), item["timestamp-ms"]))
        for item in fresh:
            self.snapshots[item["snapshot-id"]] = f"S{len(self.snapshots) + 1}"
            self.moments[item["snapshot-id"]] = item["timestamp-ms"]
        return fresh

    def label(self, path: str, kind: str) -> str:
        """Give a file the next ordinal of its kind, or return the one it has."""
        key = str(local(path))
        if key not in self.labels:
            self.counts[kind] = self.counts.get(kind, 0) + 1
            self.labels[key] = f"{kind}{self.counts[kind]}"
        return self.labels[key]

    def share(self, value: Any) -> str:
        """Store a repeated document once and return its reference."""
        key = "#" + digest(value)[:16]
        self.shared[key] = value
        return key

    def uuid(self, value: str) -> str:
        """Return the ordinal of a table UUID."""
        return self.uuids.setdefault(value, f"U{len(self.uuids) + 1}")

    def pattern(self, name: str) -> str:
        """Return a file name with its UUIDs, counters and snapshot IDs replaced."""
        return self.text(COUNTER.sub("<n>", UUID.sub("<uuid>", name)))

    def place(self, path: str) -> str:
        """Return a location relative to the table, with the file's ordinal when it has one."""
        scheme = "file:" if SCHEME.match(path) else ""
        plain = SCHEME.sub("", path)
        name = self.labels.get(plain)
        if name is None:
            return scheme + self.text(COUNTER.sub("<n>", UUID.sub("<uuid>", plain)))
        parent = str(Path(plain).parent).replace(self.table, "<table>", 1)
        return f"{scheme}{parent}/{name}"

    def _long(self, match: re.Match[str]) -> str:
        return self.snapshots.get(int(match.group()), match.group())

    def text(self, value: str) -> str:
        """Replace machine paths, UUIDs, snapshot IDs and the user name in a string."""
        if value == self.user:
            return "<user>"
        value = value.replace(self.table, "<table>").replace(self.root, "<root>")
        return LONG.sub(self._long, UUID.sub("<uuid>", value))

    def scalar(self, value: Any) -> Any:
        """Return one decoded value in its canonical JSON form."""
        if isinstance(value, bool) or value is None:
            return value
        if isinstance(value, int):
            return self.snapshots.get(value, value)
        if isinstance(value, bytes):
            return "0x" + value.hex()
        if isinstance(value, float):
            return repr(value)
        if isinstance(value, datetime.datetime | datetime.date | datetime.time):
            return value.isoformat()
        if isinstance(value, decimal.Decimal):
            return str(value)
        text = str(value)
        plain = SCHEME.sub("", text)
        return self.place(text) if plain in self.labels else self.text(text)

    def walk(self, value: Any) -> Any:
        """Return a decoded document in canonical form, with map arrays sorted by key."""
        if isinstance(value, dict):
            return {key: self._item(key, value) for key in value}
        if isinstance(value, list):
            if value and all(isinstance(x, dict) and x.keys() == {"key", "value"} for x in value):
                ordered = sorted(value, key=lambda item: item["key"])
                return {str(item["key"]): self.scalar(item["value"]) for item in ordered}
            return [self.walk(item) for item in value]
        return self.scalar(value)

    def _item(self, key: str, owner: Record) -> Any:
        value = owner[key]
        if key in SIZE_KEYS and SIZE_KEYS[key] in owner:
            return self.size(owner[SIZE_KEYS[key]], value)
        if key == "file-footer-size-in-bytes":
            same = self.footers.get(str(local(owner["statistics-path"]))) == value
            return "file" if same else "differs from the file"
        if key == "table-uuid":
            return self.uuid(value)
        return self.walk(value)

    def size(self, path: str, claimed: int) -> Any:
        """Return an exact size for an appended data file, or whether the stored size agrees."""
        key = str(local(path))
        if self.sizes.get(key) != claimed:
            return "differs from the file"
        return claimed if key in self.exact else "file"

    def _agree(self, claimed: Any, actual: Any, path: str) -> Any:
        if claimed != actual:
            return "differs from the file"
        return claimed if path in self.exact else "file"

    def entry(self, entry: Record) -> Record:
        """Return one manifest entry, with sizes and offsets checked against the file."""
        out = self.walk(entry)
        file, source = out["data_file"], entry["data_file"]
        path = str(local(source["file_path"]))
        footer = self.parquet.get(path)
        if footer is not None:
            sizes: dict[str, int] = {}
            for group in footer["groups"]:
                for leaf, size in zip(footer["leaves"], group["sizes"], strict=True):
                    sizes[str(leaf)] = sizes.get(str(leaf), 0) + size
            file["column_sizes"] = {
                key: self._agree(size, sizes.get(key), path)
                for key, size in (file.get("column_sizes") or {}).items()
            }
            if file.get("split_offsets") is not None:
                offsets = [group["offset"] for group in footer["groups"]]
                file["split_offsets"] = self._agree(file["split_offsets"], offsets, path)
        if source.get("content_offset") is not None:
            blob = path, source["content_offset"], source["content_size_in_bytes"]
            place = "blob" if blob in self.blobs else "differs from the file"
            file["content_offset"] = file["content_size_in_bytes"] = place
        if source.get("content") == 1:
            for name in ("lower_bounds", "upper_bounds"):
                for item in source.get(name) or []:
                    key = str(item["key"])
                    if item["key"] == DELETE_PATH:
                        file[name][key] = self._bound(item["value"].decode())
                    elif item["key"] == DELETE_POSITION:
                        file[name][key] = "position"
        return out

    def _bound(self, value: str) -> str:
        if SCHEME.sub("", value) in self.labels:
            return self.place(value)
        starts = [path for path in self.labels if path.startswith(SCHEME.sub("", value))]
        return self.place(starts[0]) + " (prefix)" if len(starts) == 1 else self.text(value)

    def header(self, header: dict[str, str]) -> Record:
        """Return an Avro header with its schemas stored once."""
        out: Record = {}
        for key in sorted(header):
            value = header[key]
            if key in SHARED_KEYS or value[:1] in "{[":
                out[key] = self.share(self.walk(json.loads(value)))
            else:
                out[key] = self.scalar(int(value) if value.isdigit() else value)
        return out

    def footer(self, footer: Record, path: str) -> Record:
        """Return a Parquet footer with its schemas stored once and its sizes left out."""
        pairs = {
            key: self.share(self.walk(json.loads(value))) if value[:1] in "{[" else self.text(value)
            for key, value in sorted(footer["pairs"].items())
        }
        out = {key: footer[key] for key in ("created_by", "version", "rows")}
        groups = [{key: group[key] for key in ("rows", "columns")} for group in footer["groups"]]
        if path not in self.exact:
            kinds = {digest(group["columns"]): group["columns"] for group in groups}
            groups = [{"columns": kinds[key]} for key in sorted(kinds)]
        return {**out, "groups": groups, "schema": self.share(footer["schema"]), "pairs": pairs}

    def _summary(self, summary: Record, totals: Record | None) -> Record:
        out = {key: self.scalar(value) for key, value in sorted(summary.items())}
        for key, name in SNAPSHOT_SIZES.items():
            if key in summary and totals is not None:
                same = int(summary[key]) == totals[name]
                out[key] = "files" if same else "differs from the files"
        return out

    def metadata(self, raw: Record, totals: dict[int, Record], stamps: dict[str, int]) -> Record:
        """Return table metadata with clocks reduced to the event that they repeat."""
        plain = {
            key: value
            for key, value in raw.items()
            if key not in {"snapshots", "snapshot-log", "metadata-log", "last-updated-ms"}
        }
        out = self.walk(plain)
        commits = set(self.moments.values())
        out["last-updated-ms"] = "commit" if raw["last-updated-ms"] in commits else "change"
        out["snapshots"] = []
        for item in sorted(
            raw.get("snapshots", []), key=lambda item: int(self.snapshots[item["snapshot-id"]][1:])
        ):
            entry = self.walk({k: v for k, v in item.items() if k not in {"timestamp-ms"}})
            entry["summary"] = self._summary(
                item.get("summary", {}), totals.get(item["snapshot-id"])
            )
            out["snapshots"].append(entry)
        out["snapshot-log"] = [
            [
                self.scalar(item["snapshot-id"]),
                "commit"
                if self.moments.get(item["snapshot-id"]) == item["timestamp-ms"]
                else "change",
            ]
            for item in raw.get("snapshot-log", [])
        ]
        out["metadata-log"] = [
            [
                self.place(item["metadata-file"]),
                "own" if stamps.get(item["metadata-file"]) == item["timestamp-ms"] else "other",
            ]
            for item in raw.get("metadata-log", [])
        ]
        return out

    def container(self, file: AvroFile) -> Record:
        """Return an Avro file's header in canonical form, without its records."""
        return {"header": self.header(file.header)}
