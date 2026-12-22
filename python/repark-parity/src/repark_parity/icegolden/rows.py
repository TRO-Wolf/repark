from __future__ import annotations

import datetime
import decimal
import hashlib
import json
from pathlib import Path
from typing import Any, NamedTuple

import pyarrow as pa
import pyarrow.parquet as pq

from .decode import AvroFile, Record, field_id, is_puffin, read_avro, read_vector

ROW_ID = 2147483540
ROW_SEQUENCE = 2147483539
DELETED = 2


class LiveFile(NamedTuple):
    """A manifest entry that a snapshot still references, with its inherited values."""

    file: Record
    sequence: int
    first_row_id: int | None


def local(path: str) -> Path:
    """Return the local path of a file location that may carry a file scheme."""
    return Path(path.removeprefix("file://").removeprefix("file:"))


def plain(value: Any) -> Any:
    """Return a value in one JSON form. Structs and maps both become sorted pairs."""
    if hasattr(value, "asDict"):
        value = value.asDict(recursive=False)
    if isinstance(value, dict):
        return sorted(([plain(key), plain(item)] for key, item in value.items()), key=repr)
    if isinstance(value, float):
        return "NaN" if value != value else repr(value)
    if isinstance(value, decimal.Decimal):
        return str(value)
    if isinstance(value, datetime.datetime):
        if value.tzinfo is not None:
            value = value.astimezone(datetime.UTC).replace(tzinfo=None)
        return value.isoformat()
    if isinstance(value, datetime.date | datetime.time):
        return value.isoformat()
    if isinstance(value, bytes | bytearray | memoryview):
        return "0x" + bytes(value).hex()
    if isinstance(value, list | tuple):
        return [plain(item) for item in value]
    return value


def _project(value: Any, field: pa.Field, kind: Any) -> Any:
    if value is None or isinstance(kind, str):
        return plain(value)
    if kind["type"] == "struct":
        children = {field_id(child): child for child in field.type}
        members = [
            [target["name"], _member(value, children.get(target["id"]), target)]
            for target in kind["fields"]
        ]
        return sorted(members, key=repr)
    if kind["type"] == "list":
        return [_project(item, field.type.value_field, kind["element"]) for item in value]
    pairs = [
        [
            _project(key, field.type.key_field, kind["key"]),
            _project(item, field.type.item_field, kind["value"]),
        ]
        for key, item in value
    ]
    return sorted(pairs, key=repr)


def _member(parent: Record, child: pa.Field | None, target: Record) -> Any:
    if child is None:
        return plain(target.get("initial-default"))
    return _project(parent[child.name], child, target["type"])


class Reader:
    """Read the rows of a snapshot from its files, without an engine."""

    def __init__(self) -> None:
        """Start with no decoded file."""
        self.avro: dict[str, AvroFile] = {}
        self.tables: dict[str, tuple[pa.Schema, list[Record]]] = {}
        self.prints: dict[str, str] = {}

    def container(self, path: str) -> AvroFile:
        """Return a decoded Avro file. Iceberg files never change, so decode each one once."""
        if path not in self.avro:
            self.avro[path] = read_avro(local(path))
        return self.avro[path]

    def live(self, manifest_list: str) -> tuple[list[LiveFile], list[LiveFile]]:
        """Return a snapshot's data files and delete files with inherited sequence and row IDs."""
        data: list[LiveFile] = []
        deletes: list[LiveFile] = []
        for manifest in self.container(manifest_list).records:
            records = self.container(manifest["manifest_path"]).records
            for entry, first in zip(records, row_starts(manifest, records), strict=True):
                if entry["status"] == DELETED:
                    continue
                sequence = entry["sequence_number"]
                if sequence is None:
                    sequence = manifest["sequence_number"]
                target = deletes if manifest["content"] else data
                target.append(LiveFile(entry["data_file"], sequence, first))
        return data, deletes

    def _table(self, path: str) -> tuple[pa.Schema, list[Record]]:
        if path not in self.tables:
            table = pq.ParquetFile(local(path)).read()
            self.tables[path] = table.schema, table.to_pylist()
        return self.tables[path]

    def stored(self, path: str) -> list[Record]:
        """Return the rows of one data file in their JSON form, with every stored column."""
        return [{key: plain(item) for key, item in row.items()} for row in self._table(path)[1]]

    def content(self, path: str) -> str:
        """Return the fingerprint of one data file's rows."""
        if path not in self.prints:
            self.prints[path] = fingerprint(self.stored(path))
        return self.prints[path]

    def positions(self, file: Record) -> dict[str, list[int]]:
        """Return the positions that one delete file removes from each data file."""
        if file["content"] != 1:
            raise ValueError("Equality deletes are outside this script")
        path = file["file_path"]
        if is_puffin(local(path)):
            start = file["content_offset"]
            raw = local(path).read_bytes()[start : start + file["content_size_in_bytes"]]
            return {file["referenced_data_file"]: read_vector(raw)}
        found: dict[str, list[int]] = {}
        for row in self._table(path)[1]:
            found.setdefault(row["file_path"], []).append(row["pos"])
        return found

    def _deleted(self, deletes: list[LiveFile]) -> dict[str, list[tuple[int, set[int]]]]:
        found: dict[str, list[tuple[int, set[int]]]] = {}
        for item in deletes:
            for path, positions in self.positions(item.file).items():
                found.setdefault(path, []).append((item.sequence, set(positions)))
        return found

    def rows(self, manifest_list: str, schema: Record) -> tuple[list[Any], list[Any]]:
        """Return the visible rows, and the same rows with their row ID and sequence number."""
        data, deletes = self.live(manifest_list)
        gone = self._deleted(deletes)
        visible: list[Any] = []
        lineage: list[Any] = []
        for item in data:
            path = item.file["file_path"]
            arrow, records = self._table(path)
            columns = {field_id(field): field for field in arrow}
            dropped = {
                position
                for sequence, positions in gone.get(path, [])
                if sequence >= item.sequence
                for position in positions
            }
            for position, record in enumerate(records):
                if position in dropped:
                    continue
                row = [
                    _member(record, columns.get(field["id"]), field) for field in schema["fields"]
                ]
                visible.append(row)
                if item.first_row_id is not None:
                    stored = [
                        record[columns[key].name] if key in columns else None
                        for key in (ROW_ID, ROW_SEQUENCE)
                    ]
                    lineage.append(
                        [
                            item.first_row_id + position if stored[0] is None else stored[0],
                            item.sequence if stored[1] is None else stored[1],
                            *row,
                        ]
                    )
        return visible, lineage


def row_starts(manifest: Record, records: list[Record]) -> list[int | None]:
    """Return each entry's first row ID, applying the inheritance order of format version 3."""
    following = manifest.get("first_row_id")
    starts: list[int | None] = []
    for entry in records:
        first = entry["data_file"].get("first_row_id")
        if first is None and following is not None and entry["status"] != DELETED:
            first = following
            following += entry["data_file"]["record_count"]
        starts.append(first)
    return starts


def fingerprint(rows: list[Any]) -> str:
    """Return the SHA-256 of a set of rows, independent of their order."""
    lines = sorted(json.dumps(row, ensure_ascii=True, sort_keys=True) for row in rows)
    return hashlib.sha256("\n".join(lines).encode()).hexdigest()
