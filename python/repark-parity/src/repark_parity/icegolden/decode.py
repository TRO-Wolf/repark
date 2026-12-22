from __future__ import annotations

import hashlib
import json
import struct
import zlib
from pathlib import Path
from typing import Any, NamedTuple

import fastavro
import pyarrow as pa
import pyarrow.parquet as pq

type Record = dict[str, Any]

PUFFIN_MAGIC = b"PFA1"
VECTOR_MAGIC = b"\xd1\xd3\x39\x64"
PLAIN_COOKIE = 12346
RUN_COOKIE = 12347
ARRAY_LIMIT = 4096
OFFSET_LIMIT = 4


class AvroFile(NamedTuple):
    """The header strings and the records of one Avro object container file."""

    header: dict[str, str]
    records: list[Record]


def read_avro(path: Path) -> AvroFile:
    """Decode a manifest list or a manifest with fastavro."""
    with path.open("rb") as handle:
        reader = fastavro.reader(handle)
        header = dict(reader.metadata)
        return AvroFile(header, list(reader))


def _array(raw: bytes, start: int, count: int) -> tuple[int, ...]:
    return struct.unpack_from(f"<{count}H", raw, start)


def _container(raw: bytes, at: int, count: int, runs: bool) -> tuple[list[int], int]:
    if runs:
        (pairs,) = struct.unpack_from("<H", raw, at)
        flat = _array(raw, at + 2, pairs * 2)
        spans = zip(flat[::2], flat[1::2], strict=True)
        values = [value for first, extra in spans for value in range(first, first + extra + 1)]
        return values, at + 2 + pairs * 4
    if count <= ARRAY_LIMIT:
        return list(_array(raw, at, count)), at + count * 2
    words = struct.unpack_from("<1024Q", raw, at)
    values = [
        index * 64 + bit for index, word in enumerate(words) for bit in range(64) if word >> bit & 1
    ]
    return values, at + 8192


def _bitmap(raw: bytes, at: int) -> tuple[list[int], int]:
    (cookie,) = struct.unpack_from("<I", raw, at)
    at += 4
    flags = b""
    if cookie & 0xFFFF == RUN_COOKIE:
        count = (cookie >> 16) + 1
        width = (count + 7) // 8
        flags = raw[at : at + width]
        at += width
    elif cookie == PLAIN_COOKIE:
        (count,) = struct.unpack_from("<I", raw, at)
        at += 4
    else:
        raise ValueError(f"Unknown bitmap cookie {cookie}")
    heads = _array(raw, at, count * 2)
    at += count * 4
    if not flags or count >= OFFSET_LIMIT:
        at += count * 4
    values: list[int] = []
    for index in range(count):
        high, size = heads[index * 2] << 16, heads[index * 2 + 1] + 1
        runs = bool(flags) and bool(flags[index // 8] >> (index % 8) & 1)
        low, at = _container(raw, at, size, runs)
        if len(low) != size:
            raise ValueError("Bitmap cardinality mismatch")
        values.extend(high | value for value in low)
    return values, at


def read_vector(blob: bytes) -> list[int]:
    """Return the deleted positions of one deletion vector blob after checking its checksum."""
    (length,) = struct.unpack_from(">I", blob, 0)
    body = blob[4 : 4 + length]
    (checksum,) = struct.unpack_from(">I", blob, 4 + length)
    if len(blob) != length + 8 or body[:4] != VECTOR_MAGIC or zlib.crc32(body) != checksum:
        raise ValueError("Malformed deletion vector")
    (count,) = struct.unpack_from("<Q", body, 4)
    at = 12
    positions: list[int] = []
    for _ in range(count):
        (key,) = struct.unpack_from("<I", body, at)
        values, at = _bitmap(body, at + 4)
        positions.extend(key << 32 | value for value in values)
    if at != len(body):
        raise ValueError("Trailing deletion vector bytes")
    return positions


def is_puffin(path: Path) -> bool:
    """Return whether a file starts with the Puffin magic. Iceberg gives no fixed suffix."""
    with path.open("rb") as handle:
        return handle.read(4) == PUFFIN_MAGIC


def puffin_footer_size(path: Path) -> int:
    """Return the size of a Puffin footer from its first magic to the end of the file."""
    raw = path.read_bytes()
    return struct.unpack_from("<i", raw, len(raw) - 12)[0] + 16


def read_puffin(path: Path) -> Record:
    """Return a Puffin footer with each blob's digest, and positions for deletion vectors."""
    raw = path.read_bytes()
    size, flags = struct.unpack_from("<iI", raw, len(raw) - 12)
    payload = raw[len(raw) - 12 - size : len(raw) - 12]
    marks = (raw[:4], raw[-4:], raw[len(raw) - 16 - size : len(raw) - 12 - size])
    if flags or any(mark != PUFFIN_MAGIC for mark in marks):
        raise ValueError(f"Unsupported Puffin file {path.name}")
    footer = json.loads(payload)
    for blob in footer["blobs"]:
        content = raw[blob["offset"] : blob["offset"] + blob["length"]]
        blob["sha256"] = hashlib.sha256(content).hexdigest()
        if blob["type"] == "deletion-vector-v1":
            blob["positions"] = read_vector(content)
    return footer


def field_id(field: pa.Field) -> int | None:
    """Return the Iceberg field ID that a Parquet column carries, if it has one."""
    raw = (field.metadata or {}).get(b"PARQUET:field_id")
    return None if raw is None else int(raw)


def _leaves(field: pa.Field) -> list[int | None]:
    kind = field.type
    if pa.types.is_struct(kind):
        return [leaf for child in kind for leaf in _leaves(child)]
    if pa.types.is_map(kind):
        return _leaves(kind.key_field) + _leaves(kind.item_field)
    if pa.types.is_list(kind):
        return _leaves(kind.value_field)
    return [field_id(field)]


def read_footer(path: Path) -> Record:
    """Return a Parquet footer's schema, row groups, codecs, sizes and key-value metadata."""
    file = pq.ParquetFile(path)
    meta = file.metadata
    groups = []
    for number in range(meta.num_row_groups):
        group = meta.row_group(number)
        chunks = [group.column(index) for index in range(group.num_columns)]
        groups.append(
            {
                "rows": group.num_rows,
                "columns": [
                    [chunk.path_in_schema, chunk.compression, sorted(chunk.encodings)]
                    for chunk in chunks
                ],
                "offset": min(
                    chunk.dictionary_page_offset or chunk.data_page_offset for chunk in chunks
                ),
                "sizes": [chunk.total_compressed_size for chunk in chunks],
            }
        )
    leaves = [leaf for field in file.schema_arrow for leaf in _leaves(field)]
    pairs = {key.decode(): value.decode() for key, value in (meta.metadata or {}).items()}
    return {
        "created_by": meta.created_by,
        "version": meta.format_version,
        "rows": meta.num_rows,
        "groups": groups,
        "leaves": leaves,
        "schema": str(file.schema).split("\n", 1)[1].strip(),
        "pairs": pairs,
    }
