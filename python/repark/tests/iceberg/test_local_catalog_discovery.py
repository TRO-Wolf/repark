"""A `type=hadoop` session finds, lists and writes the tables that are in its warehouse.

Each test uses separate sessions over one directory. The last one uses two processes.
"""

from __future__ import annotations

import subprocess
import sys
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from repark import ReparkSession
from repark.spark.session import _reset_active_session_for_tests

WRITES = 30
WRITER = """
import sys, time
from pathlib import Path
from repark import ReparkSession

root, tag, writes = Path(sys.argv[1]), int(sys.argv[2]), int(sys.argv[3])
session = (
    ReparkSession.builder.config("spark.sql.catalog.hc.type", "hadoop")
    .config("spark.sql.catalog.hc.warehouse", str(root / "wh"))
    .getOrCreate()
)
(root / f"ready{tag}").write_text("")
while len(list(root.glob("ready*"))) < 2:
    time.sleep(0.002)
kept = []
for index in range(writes):
    key = tag * 1000 + index
    try:
        session.sql(f"INSERT INTO hc.ns.t VALUES ({key}, 'w')").collect()
        kept.append(str(key))
    except Exception as error:
        text = str(error)
        if "already exists" not in text and "concurrently modified" not in text:
            raise
(root / f"kept{tag}").write_text(" ".join(kept))
"""


@pytest.fixture(autouse=True)
def _fresh_sessions() -> Iterator[None]:
    _reset_active_session_for_tests()
    yield
    _reset_active_session_for_tests()


def _open(warehouse: Path) -> Any:
    _reset_active_session_for_tests()
    return (
        ReparkSession.builder.config("spark.sql.catalog.hc.type", "hadoop")
        .config("spark.sql.catalog.hc.warehouse", str(warehouse))
        .getOrCreate()
    )


def _rows(session: Any, text: str) -> list[tuple[Any, ...]]:
    return sorted(tuple(row) for row in session.sql(text).collect())


def _fill(warehouse: Path) -> None:
    session = _open(warehouse)
    session.sql("CREATE NAMESPACE hc.ns")
    session.sql("CREATE TABLE hc.ns.t (id BIGINT, v STRING) USING iceberg")
    session.sql("INSERT INTO hc.ns.t VALUES (1, 'a'), (2, 'b')")
    session.stop()


def test_a_later_session_lists_and_reads_what_an_earlier_one_wrote(tmp_path: Path) -> None:
    _fill(tmp_path)
    session = _open(tmp_path)
    assert _rows(session, "SHOW NAMESPACES IN hc") == [("ns",)]
    assert _rows(session, "SHOW TABLES IN hc.ns") == [("ns", "t", False)]
    assert [table.name for table in session.catalog.listTables("hc.ns")] == ["t"]
    assert session.catalog.tableExists("hc.ns.t")
    assert not session.catalog.tableExists("hc.ns.u")
    assert session.catalog.databaseExists("hc.ns")
    described = dict(_rows(session, "DESCRIBE NAMESPACE hc.ns"))
    assert described["Location"] == str(tmp_path / "ns")
    expected = [(1, "a"), (2, "b")]
    assert _rows(session, "SELECT * FROM hc.ns.t") == expected
    assert sorted(tuple(r) for r in session.table("hc.ns.t").collect()) == expected
    loaded = session.read.format("iceberg").load("hc.ns.t")
    assert sorted(tuple(r) for r in loaded.collect()) == expected
    session.sql("USE hc.ns")
    assert _rows(session, "SELECT count(*) FROM t") == [(2,)]


@pytest.mark.parametrize(
    ("statement", "expected"),
    [
        ("INSERT INTO hc.ns.t VALUES (3, 'c')", [(1, "a"), (2, "b"), (3, "c")]),
        ("DELETE FROM hc.ns.t WHERE id = 1", [(2, "b")]),
        ("UPDATE hc.ns.t SET v = 'u' WHERE id = 1", [(1, "u"), (2, "b")]),
        (
            "MERGE INTO hc.ns.t t USING (SELECT 1 AS id, 'm' AS v) s ON t.id = s.id "
            "WHEN MATCHED THEN UPDATE SET v = s.v",
            [(1, "m"), (2, "b")],
        ),
        ("ALTER TABLE hc.ns.t ADD COLUMN c INT", [(1, "a", None), (2, "b", None)]),
        (
            "CALL hc.system.rewrite_data_files(table => 'ns.t', "
            "options => map('rewrite-all', 'true'))",
            [(1, "a"), (2, "b")],
        ),
        ("CREATE OR REPLACE TABLE hc.ns.t USING iceberg AS SELECT 7 AS id", [(7,)]),
    ],
)
def test_a_later_session_writes_what_a_third_one_reads(
    tmp_path: Path, statement: str, expected: list[tuple[Any, ...]]
) -> None:
    _fill(tmp_path)
    _open(tmp_path).sql(statement).collect()
    assert _rows(_open(tmp_path), "SELECT * FROM hc.ns.t") == expected


def test_an_open_session_follows_the_other_one(tmp_path: Path) -> None:
    first = _open(tmp_path)
    second = first.newSession()
    first.sql("CREATE NAMESPACE hc.ns")
    first.sql("CREATE TABLE hc.ns.t (id BIGINT) USING iceberg")
    assert _rows(second, "SELECT * FROM hc.ns.t") == []
    first.sql("INSERT INTO hc.ns.t VALUES (1)")
    held = second.table("hc.ns.t")
    assert held.count() == 1
    second.sql("INSERT INTO hc.ns.t VALUES (2)")
    first.sql("ALTER TABLE hc.ns.t ADD COLUMN c INT")
    assert _rows(second, "SELECT * FROM hc.ns.t") == [(1, None), (2, None)]
    first.sql("DROP TABLE hc.ns.t PURGE")
    assert _rows(second, "SHOW TABLES IN hc.ns") == []
    with pytest.raises(Exception, match="not found"):
        second.sql("SELECT * FROM hc.ns.t").collect()
    second.sql("DROP NAMESPACE hc.ns")
    assert _rows(first, "SHOW NAMESPACES IN hc") == []
    assert not (tmp_path / "ns").exists()


def test_writer_options_on_a_replace_leave_no_version_gap(tmp_path: Path) -> None:
    _fill(tmp_path)
    session = _open(tmp_path)
    frame = session.createDataFrame([(5, "r")], "id BIGINT, v STRING")
    writer = frame.writeTo("hc.ns.t").using("iceberg").option("snapshot-property.k", "v")
    writer.createOrReplace()
    folder = tmp_path / "ns" / "t" / "metadata"
    names = sorted(path.name for path in folder.glob("v*.metadata.json"))
    assert names == ["v1.metadata.json", "v2.metadata.json", "v3.metadata.json"]
    assert (folder / "version-hint.text").read_text() == "3"
    assert _rows(_open(tmp_path), "SELECT * FROM hc.ns.t") == [(5, "r")]


def test_what_only_one_session_would_know_is_refused(tmp_path: Path) -> None:
    session = _open(tmp_path / "wh")
    for clause in ("COMMENT 'c'", "WITH DBPROPERTIES ('a'='b')", f"LOCATION '{tmp_path}/x'"):
        with pytest.raises(Exception, match="metadata is not supported"):
            session.sql(f"CREATE NAMESPACE hc.ns {clause}")
    session.sql("CREATE NAMESPACE hc.ns")
    with pytest.raises(Exception, match="setProperties is not supported"):
        session.sql("ALTER NAMESPACE hc.ns SET DBPROPERTIES ('a'='b')")
    with pytest.raises(Exception, match="Cannot set a custom location for a path-based table"):
        session.sql(f"CREATE TABLE hc.ns.t (id INT) USING iceberg LOCATION '{tmp_path}/x'")
    with pytest.raises(Exception, match="cannot be empty or hold a path separator"):
        session.sql("SELECT * FROM hc.ns.`../ns/t`").collect()
    assert not (tmp_path / "x").exists()


def test_two_processes_lose_no_committed_row(tmp_path: Path) -> None:
    _fill(tmp_path / "wh")
    writers = [
        subprocess.Popen(
            [sys.executable, "-c", WRITER, str(tmp_path), str(tag), str(WRITES)],
            stderr=subprocess.PIPE,
        )
        for tag in (1, 2)
    ]
    deadline = time.monotonic() + 300
    for writer in writers:
        _, errors = writer.communicate(timeout=deadline - time.monotonic())
        assert writer.returncode == 0, errors.decode()
    kept = [int(key) for tag in (1, 2) for key in (tmp_path / f"kept{tag}").read_text().split()]
    rows = _rows(_open(tmp_path / "wh"), "SELECT id FROM hc.ns.t WHERE v = 'w'")
    assert rows == sorted((key,) for key in kept)
    assert len(kept) >= WRITES
