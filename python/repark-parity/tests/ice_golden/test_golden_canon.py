from __future__ import annotations

import json
from pathlib import Path

import pytest
from golden_table import GoldenTable, recording

from repark_parity.icegolden.canon import Canon
from repark_parity.icegolden.compare import compare
from repark_parity.icegolden.observe import Observer


def _table(tmp_path: Path, seed: int, version: int = 2) -> GoldenTable:
    return GoldenTable(tmp_path / ("x" * seed), seed, version)


@pytest.mark.parametrize("version", [2, 3])
def test_two_runs_with_other_identifiers_are_equal(tmp_path: Path, version: int) -> None:
    found = []
    for seed in (1, 9):
        table = _table(tmp_path, seed, version)
        table.write()
        found.append(recording(table))
        text = json.dumps(found[-1])
        assert str(tmp_path) not in text
        assert "tester" not in text
        assert all(str(identity) not in text for identity in table.snapshots)
        assert "findings" not in found[-1]["tables"]["t"][0]
    assert compare(*found) == []
    assert found[0] == found[1]


def test_row_order_in_a_rewritten_file_does_not_matter(tmp_path: Path) -> None:
    found = []
    for seed in range(1, 7):
        table = _table(tmp_path, seed)
        table.operations[0] = "overwrite"
        table.write()
        found.append(recording(table))
    assert all(item == found[0] for item in found)


@pytest.mark.parametrize("version", [2, 3])
@pytest.mark.parametrize("change", ["row", "delete", "operation", "appended"])
def test_a_changed_write_is_reported(tmp_path: Path, version: int, change: str) -> None:
    good, bad = _table(tmp_path, 1, version), _table(tmp_path, 2, version)
    if change == "row":
        bad.names[2] = "THREE"
    elif change == "delete":
        bad.deleted = 1
    elif change == "operation":
        bad.operations[1] = "overwrite"
    else:
        bad.names.append("four")
    good.write()
    bad.write()
    found = compare(recording(good), recording(bad))
    assert [item.table for item in found] == ["t"]
    paths = {item.path.split(".")[0] for item in found[0].changes}
    assert ("refs" in paths) == (change != "operation")
    assert compare(recording(good), recording(bad), "logical")


def test_a_wrong_size_or_count_in_a_manifest_is_reported(tmp_path: Path) -> None:
    good, bad = _table(tmp_path, 1), _table(tmp_path, 2)
    bad.extra_size = 1
    good.write()
    bad.write()
    found = compare(recording(good), recording(bad))
    values = {change.right for change in found[0].changes}
    assert values == {"differs from the file"}
    assert compare(recording(good), recording(bad), "logical") == []


def test_a_column_without_a_size_is_reported_as_that_column(tmp_path: Path) -> None:
    good, bad = _table(tmp_path, 1), _table(tmp_path, 2)
    for table in (good, bad):
        table.operations[0] = "overwrite"
    bad.sized = [2]
    good.write()
    bad.write()
    (step,) = compare(recording(good), recording(bad))
    assert {change.path.split(".column_sizes.")[1] for change in step.changes} == {"1"}
    assert {change.left for change in step.changes} == {"file"}


def test_an_engine_that_reads_other_rows_is_a_finding(tmp_path: Path) -> None:
    table = _table(tmp_path, 1)
    table.write()
    rows = table.rows()
    rows["main"].pop()
    record = Observer(table.root, table.table, "tester").step({**rows, "feat": {"error": "X"}})
    assert record["findings"] == [
        "feat: the engine cannot read this ref",
        "main: the engine reads other rows than the files hold",
    ]


def test_a_file_that_changes_in_place_is_a_finding(tmp_path: Path) -> None:
    table = _table(tmp_path, 1)
    table.write()
    observer = Observer(table.root, table.table, "tester")
    observer.step(table.rows())
    assert "findings" not in observer.step(table.rows())
    manifest = next(table.table.glob("metadata/*-m0.avro"))
    manifest.write_bytes(manifest.read_bytes() + b" ")
    assert observer.step(table.rows())["findings"] == [
        "rewritten in place: <table>/metadata/M1",
    ]


def test_a_dropped_table_starts_again_and_lists_what_is_left(tmp_path: Path) -> None:
    table = _table(tmp_path, 1)
    table.write()
    observer = Observer(table.root, table.table, "tester")
    first = observer.step(table.rows())
    for path in table.table.glob("metadata/v*"):
        path.unlink()
    dropped = observer.step({})
    assert dropped["metadata"] is None
    assert dropped["left"] == [
        "<table>/data/D1",
        "<table>/data/P1",
        "<table>/metadata/M1",
        "<table>/metadata/M2",
        "<table>/metadata/S1.list",
        "<table>/metadata/S2.list",
    ]
    again = _table(tmp_path, 1)
    again.random.seed(77)
    again.snapshots = [70000000000001, 70000000000002]
    again.write()
    assert observer.step(again.rows())["metadata"] == first["metadata"]


def test_ordinals_replace_short_and_long_snapshot_ids(tmp_path: Path) -> None:
    canon = Canon(tmp_path, tmp_path / "t", "tester")
    identities = [68043093231046, 8409077912841268549]
    canon.add_snapshots(
        [
            {"snapshot-id": identity, "sequence-number": number, "timestamp-ms": 5}
            for number, identity in enumerate(identities)
        ]
    )
    uid = "01a29ba2-dc9d-76a9-b915-06d46fe2c07b"
    assert canon.pattern(f"snap-68043093231046-0-{uid}.avro") == "snap-S1-0-<uuid>.avro"
    assert canon.scalar(8409077912841268549) == "S2"
    assert canon.scalar("8409077912841268549") == "S2"
    assert canon.scalar(68043093231047) == 68043093231047
    assert canon.pattern(f"{uid}-00012.parquet") == "<uuid>-<n>.parquet"
    assert canon.place(f"file:{tmp_path}/t/data/p=a/{uid}-00000.parquet") == (
        "file:<table>/data/p=a/<uuid>-<n>.parquet"
    )
    assert canon.scalar("tester") == "<user>"
    assert canon.scalar("a tester") == "a tester"


def test_map_arrays_are_sorted_and_other_arrays_keep_their_order(tmp_path: Path) -> None:
    canon = Canon(tmp_path, tmp_path / "t", "tester")
    pairs = [{"key": 10, "value": b"\x01"}, {"key": 2, "value": None}]
    assert canon.walk({"bounds": pairs, "order": [3, 1, 2]}) == {
        "bounds": {"2": None, "10": "0x01"},
        "order": [3, 1, 2],
    }
    assert list(canon.walk(pairs)) == ["2", "10"]
