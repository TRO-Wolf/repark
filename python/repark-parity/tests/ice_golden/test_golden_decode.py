from __future__ import annotations

import struct
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from golden_table import GoldenTable, vector

from repark_parity.icegolden.decode import read_footer, read_puffin, read_vector
from repark_parity.icegolden.rows import Reader, fingerprint, row_starts


def test_read_array_bitmap_and_run_containers() -> None:
    few = [0, 5, 65535]
    many = list(range(0, 10000, 2))
    words = [0] * 1024
    for value in many:
        words[value // 64] |= 1 << (value % 64)
    array = (0, len(few), struct.pack("<3H", *few), False)
    bitmap = (1, len(many), struct.pack("<1024Q", *words), False)
    assert read_vector(vector([array, bitmap])) == few + [65536 + value for value in many]
    run = (2, 11, struct.pack("<5H", 2, 7, 4, 100, 5), True)
    expected = few + [131072 + value for value in [*range(7, 12), *range(100, 106)]]
    assert read_vector(vector([array, run])) == expected
    assert len(read_vector(vector([array, bitmap, run, (9, 1, b"\x01\x00", False)]))) == 5015


def test_refuse_a_damaged_vector() -> None:
    blob = vector([(0, 1, b"\x01\x00", False)])
    assert read_vector(blob) == [1]
    for bad in (blob[:-1] + b"\x00", blob + b"\x00", blob[:4] + b"\x00" + blob[5:]):
        with pytest.raises(ValueError, match="Malformed"):
            read_vector(bad)


def test_read_puffin_footer_and_positions(tmp_path: Path) -> None:
    table = GoldenTable(tmp_path, 3, 3)
    table.write()
    path = next(table.table.glob("data/*.puffin"))
    (blob,) = read_puffin(path)["blobs"]
    assert blob["positions"] == [1]
    path.write_bytes(path.read_bytes()[:-1] + b"2")
    with pytest.raises(ValueError, match="Unsupported"):
        read_puffin(path)


def test_footer_names_nested_field_ids(tmp_path: Path) -> None:
    child = pa.field("k", pa.int32(), metadata={"PARQUET:field_id": "8"})
    item = pa.field("element", pa.struct([child]), metadata={"PARQUET:field_id": "7"})
    column = pa.field("deep", pa.list_(item), metadata={"PARQUET:field_id": "6"})
    table = pa.Table.from_arrays([pa.array([[{"k": 1}]], column.type)], schema=pa.schema([column]))
    pq.write_table(table, tmp_path / "a.parquet")
    footer = read_footer(tmp_path / "a.parquet")
    assert footer["leaves"] == [8]
    assert footer["rows"] == 1


@pytest.mark.parametrize("version", [2, 3])
def test_rows_apply_deletes_and_follow_field_ids(tmp_path: Path, version: int) -> None:
    table = GoldenTable(tmp_path, 4, version)
    table.write()
    lists = {}
    for path in table.table.glob("metadata/snap-*.avro"):
        lists[int(path.name.split("-")[1])] = str(path)
    schema = {
        "fields": [
            {"id": 2, "name": "renamed", "type": "string"},
            {"id": 9, "name": "added", "type": "int", "initial-default": 7},
            {"id": 1, "name": "id", "type": "long"},
        ]
    }
    reader = Reader()
    before, _ = reader.rows(lists[table.snapshots[0]], schema)
    after, lineage = reader.rows(lists[table.snapshots[1]], schema)
    assert before == [["one", 7, 1], ["two", 7, 2], ["three", 7, 3]]
    assert after == [["one", 7, 1], ["three", 7, 3]]
    if version == 3:
        assert lineage == [[0, 1, "one", 7, 1], [2, 1, "three", 7, 3]]
    else:
        assert lineage == []


def test_a_delete_does_not_reach_later_data(tmp_path: Path) -> None:
    table = GoldenTable(tmp_path, 5)
    table.write()
    reader = Reader()
    path = str(next(table.table.glob(f"metadata/snap-{table.snapshots[1]}-*.avro")))
    data, deletes = reader.live(path)
    assert [item.sequence for item in (*data, *deletes)] == [1, 2]
    for manifest in reader.container(path).records:
        if not manifest["content"]:
            manifest["sequence_number"] = 3
    rows, _ = reader.rows(path, {"fields": [{"id": 1, "name": "id", "type": "int"}]})
    assert sorted(rows) == [[1], [2], [3]]


def test_row_ids_follow_manifest_order_and_skip_deleted_entries() -> None:
    entries = [
        {"status": 1, "data_file": {"record_count": 3, "first_row_id": None}},
        {"status": 2, "data_file": {"record_count": 9, "first_row_id": None}},
        {"status": 0, "data_file": {"record_count": 5, "first_row_id": 2}},
        {"status": 1, "data_file": {"record_count": 1, "first_row_id": None}},
    ]
    assert row_starts({"first_row_id": 40}, entries) == [40, None, 2, 43]
    assert row_starts({}, entries) == [None, None, 2, None]


def test_fingerprint_ignores_order_and_keeps_duplicates() -> None:
    assert fingerprint([[1], [2]]) == fingerprint([[2], [1]])
    assert fingerprint([[1], [1]]) != fingerprint([[1]])
    assert fingerprint([[None]]) != fingerprint([["None"]])
