from __future__ import annotations

import json
import random
import struct
import uuid
import zlib
from pathlib import Path
from typing import Any

import fastavro
import pyarrow as pa
import pyarrow.parquet as pq

from repark_parity.icegolden.decode import VECTOR_MAGIC
from repark_parity.icegolden.observe import Observer

type Record = dict[str, Any]

FIELDS = [
    {"id": 1, "name": "id", "required": False, "type": "int"},
    {"id": 2, "name": "name", "required": False, "type": "string"},
]
OPTIONAL_LONG = ["null", "long"]
LIST_SCHEMA = {
    "type": "record",
    "name": "manifest_file",
    "fields": [
        {"name": "manifest_path", "type": "string"},
        {"name": "manifest_length", "type": "long"},
        {"name": "partition_spec_id", "type": "int"},
        {"name": "content", "type": "int"},
        {"name": "sequence_number", "type": "long"},
        {"name": "added_snapshot_id", "type": "long"},
        {"name": "first_row_id", "type": OPTIONAL_LONG, "default": None},
    ],
}
SIZES = {
    "type": "array",
    "items": {
        "type": "record",
        "name": "size",
        "fields": [{"name": "key", "type": "int"}, {"name": "value", "type": "long"}],
    },
}
BOUNDS = {
    "type": "array",
    "items": {
        "type": "record",
        "name": "bound",
        "fields": [{"name": "key", "type": "int"}, {"name": "value", "type": "bytes"}],
    },
}
ENTRY_SCHEMA = {
    "type": "record",
    "name": "manifest_entry",
    "fields": [
        {"name": "status", "type": "int"},
        {"name": "snapshot_id", "type": OPTIONAL_LONG},
        {"name": "sequence_number", "type": OPTIONAL_LONG},
        {
            "name": "data_file",
            "type": {
                "type": "record",
                "name": "r2",
                "fields": [
                    {"name": "content", "type": "int"},
                    {"name": "file_path", "type": "string"},
                    {"name": "file_format", "type": "string"},
                    {"name": "record_count", "type": "long"},
                    {"name": "file_size_in_bytes", "type": "long"},
                    {"name": "column_sizes", "type": ["null", SIZES], "default": None},
                    {"name": "lower_bounds", "type": ["null", BOUNDS], "default": None},
                    {"name": "first_row_id", "type": OPTIONAL_LONG, "default": None},
                    {"name": "referenced_data_file", "type": ["null", "string"], "default": None},
                    {"name": "content_offset", "type": OPTIONAL_LONG, "default": None},
                    {"name": "content_size_in_bytes", "type": OPTIONAL_LONG, "default": None},
                ],
            },
        },
    ],
}


def vector(containers: list[tuple[int, int, bytes, bool]]) -> bytes:
    count = len(containers)
    runs = [item[3] for item in containers]
    heads = b"".join(struct.pack("<HH", key, size - 1) for key, size, _, _ in containers)
    if any(runs):
        flags = bytearray((count + 7) // 8)
        for index, run in enumerate(runs):
            flags[index // 8] |= run << (index % 8)
        body = struct.pack("<I", 12347 | (count - 1) << 16) + bytes(flags) + heads
        body += bytes(4 * count) if count >= 4 else b""
    else:
        body = struct.pack("<II", 12346, count) + heads + bytes(4 * count)
    body += b"".join(item[2] for item in containers)
    payload = VECTOR_MAGIC + struct.pack("<QI", 1, 0) + body
    return struct.pack(">I", len(payload)) + payload + struct.pack(">I", zlib.crc32(payload))


def puffin(blob: bytes, target: str) -> bytes:
    entry = {
        "type": "deletion-vector-v1",
        "fields": [2147483645],
        "snapshot-id": -1,
        "sequence-number": -1,
        "offset": 4,
        "length": len(blob),
        "properties": {"referenced-data-file": target, "cardinality": "1"},
    }
    footer = json.dumps({"blobs": [entry], "properties": {}}).encode()
    return b"PFA1" + blob + b"PFA1" + footer + struct.pack("<iI", len(footer), 0) + b"PFA1"


def _parquet(path: Path, columns: dict[str, tuple[int, pa.DataType, list[Any]]]) -> None:
    fields = [
        pa.field(name, kind, metadata={"PARQUET:field_id": str(number)})
        for name, (number, kind, _) in columns.items()
    ]
    arrays = [pa.array(values, kind) for _, kind, values in columns.values()]
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_arrays(arrays, schema=pa.schema(fields)), path)


def _sizes(path: Path, fields: list[int]) -> list[Record]:
    group = pq.ParquetFile(path).metadata.row_group(0)
    return [
        {"key": number, "value": group.column(index).total_compressed_size}
        for index, number in enumerate(fields)
    ]


def _avro(path: Path, schema: Record, header: Record, records: list[Record]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("wb") as handle:
        fastavro.writer(handle, schema, records, metadata=header)


class GoldenTable:
    def __init__(self, root: Path, seed: int, version: int = 2) -> None:
        self.random = random.Random(seed)
        self.version = version
        self.root = root
        self.table = root / "t"
        self.names = ["one", "two", "three"]
        self.operations = ["append", "delete"]
        self.deleted = 2
        self.extra_size = 0
        self.sized = [1, 2]
        self.snapshots = [self.random.randrange(10**13, 2**63) for _ in range(2)]
        self.start = 1_700_000_000_000 + self.random.randrange(10**9)

    def _uuid(self) -> str:
        return str(uuid.UUID(int=self.random.getrandbits(128), version=4))

    def _entry(self, path: Path, snapshot: int, rows: int, **values: Any) -> Record:
        file = {
            "content": 0,
            "file_path": str(path),
            "file_format": "PARQUET",
            "record_count": rows,
            "file_size_in_bytes": path.stat().st_size + self.extra_size,
            **values,
        }
        return {"status": 1, "snapshot_id": snapshot, "sequence_number": None, "data_file": file}

    def _manifest(self, number: int, content: int, entries: list[Record]) -> Record:
        path = self.table / f"metadata/{self._uuid()}-m{content}.avro"
        _avro(path, ENTRY_SCHEMA, {"content": "deletes" if content else "data"}, entries)
        return {
            "manifest_path": str(path),
            "manifest_length": path.stat().st_size,
            "partition_spec_id": 0,
            "content": content,
            "sequence_number": number + 1,
            "added_snapshot_id": self.snapshots[number],
            "first_row_id": 0 if self.version == 3 and not content else None,
        }

    def _delete(self, data: Path, position: int) -> Record:
        if self.version == 3:
            path = self.table / f"data/dv-00000-{self._uuid()}.puffin"
            blob = vector([(0, 1, struct.pack("<H", position), False)])
            path.write_bytes(puffin(blob, str(data)))
            return self._entry(
                path,
                self.snapshots[1],
                1,
                content=1,
                file_format="PUFFIN",
                referenced_data_file=str(data),
                content_offset=4,
                content_size_in_bytes=len(blob),
            )
        path = self.table / f"data/pos-del-00000-{self._uuid()}.parquet"
        columns = {
            "file_path": (2147483546, pa.string(), [str(data)]),
            "pos": (2147483545, pa.int64(), [position]),
        }
        _parquet(path, columns)
        bounds = [
            {"key": 2147483546, "value": str(data).encode()},
            {"key": 2147483545, "value": struct.pack("<q", position)},
        ]
        sizes = _sizes(path, [2147483546, 2147483545])
        self.random.shuffle(bounds)
        return self._entry(
            path, self.snapshots[1], 1, content=1, column_sizes=sizes, lower_bounds=bounds
        )

    def write(self) -> None:
        rows = list(enumerate(self.names, 1))
        if self.operations[0] != "append":
            self.random.shuffle(rows)
        data = self.table / f"data/{self._uuid()}-{self.random.randrange(5):05}.parquet"
        columns = {
            "id": (1, pa.int32(), [row[0] for row in rows]),
            "name": (2, pa.string(), [row[1] for row in rows]),
        }
        _parquet(data, columns)
        sizes = [item for item in _sizes(data, [1, 2]) if item["key"] in self.sized]
        self.random.shuffle(sizes)
        first = self._manifest(
            0, 0, [self._entry(data, self.snapshots[0], len(rows), column_sizes=sizes)]
        )
        position = [row[0] for row in rows].index(self.deleted)
        second = self._manifest(1, 1, [self._delete(data, position)])
        lists = []
        for number, manifests in enumerate(([first], [first, second])):
            path = self.table / f"metadata/snap-{self.snapshots[number]}-0-{self._uuid()}.avro"
            _avro(path, LIST_SCHEMA, {"snapshot-id": str(self.snapshots[number])}, manifests)
            lists.append(str(path))
        self._metadata(lists)

    def _metadata(self, lists: list[str]) -> None:
        times = [self.start, self.start + self.random.randrange(1, 5000)]
        snapshots = [
            {
                "snapshot-id": identity,
                "sequence-number": number + 1,
                "timestamp-ms": times[number],
                "manifest-list": lists[number],
                "summary": {
                    "operation": self.operations[number],
                    "engine.operation-id": self._uuid(),
                },
                "schema-id": 0,
                **({"parent-snapshot-id": self.snapshots[0]} if number else {}),
            }
            for number, identity in enumerate(self.snapshots)
        ]
        document = {
            "format-version": self.version,
            "table-uuid": self._uuid(),
            "location": str(self.table),
            "last-updated-ms": times[1],
            "schemas": [{"schema-id": 0, "type": "struct", "fields": FIELDS}],
            "current-schema-id": 0,
            "partition-specs": [{"spec-id": 0, "fields": []}],
            "default-spec-id": 0,
            "sort-orders": [{"order-id": 0, "fields": []}],
            "default-sort-order-id": 0,
            "properties": {"owner": "tester"},
            "current-snapshot-id": self.snapshots[1],
            "refs": {
                "main": {"snapshot-id": self.snapshots[1], "type": "branch"},
                "feat": {"snapshot-id": self.snapshots[0], "type": "branch"},
            },
            "snapshots": snapshots,
            "snapshot-log": [
                {"snapshot-id": identity, "timestamp-ms": times[number]}
                for number, identity in enumerate(self.snapshots)
            ],
            "metadata-log": [],
        }
        (self.table / "metadata/v1.metadata.json").write_text(json.dumps(document))
        (self.table / "metadata/version-hint.text").write_text("1")

    def rows(self) -> dict[str, list[list[Any]]]:
        rows = [[number, name] for number, name in enumerate(self.names, 1)]
        return {"feat": rows, "main": [row for row in rows if row[0] != self.deleted]}

    def observe(self) -> tuple[Record, Record]:
        observer = Observer(self.root, self.table, "tester")
        record = observer.step(self.rows())
        return {"step": "CREATE", "outcome": "ok", **record}, observer.canon.shared


def recording(table: GoldenTable) -> Record:
    step, shared = table.observe()
    return {"format": 1, "shared": shared, "tables": {"t": [step]}}
