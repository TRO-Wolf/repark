"""`DROP TABLE` on a local `type=hadoop` warehouse deletes the table's directory and nothing else.

Every warehouse is in the directory that pytest made for the test. Two tests use other processes.
"""

from __future__ import annotations

import random
import subprocess
import sys
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from repark import ReparkSession
from repark.spark.session import _reset_active_session_for_tests

OPEN = """
import sys, time
from pathlib import Path
from repark import ReparkSession

root = Path(sys.argv[1])
session = (
    ReparkSession.builder.config("spark.sql.catalog.hc.type", "hadoop")
    .config("spark.sql.catalog.hc.warehouse", str(root / "wh"))
    .getOrCreate()
)
"""
DROPPER = (
    OPEN
    + """
for name in sys.argv[2].split(","):
    print(name, flush=True)
    session.sql(f"DROP TABLE hc.ns.{name}")
"""
)
USER = (
    OPEN
    + """
GONE = ("not found", "cannot be found", "No such table", "No such file", "concurrently modified")
GONE += ("already exists", "UUID does not match")
(root / "ready").write_text("")
kept = 0
while not (root / "stop").exists():
    for text in ("INSERT INTO hc.ns.t VALUES (7, 'w')", "SELECT count(*) FROM hc.ns.t"):
        try:
            session.sql(text).collect()
            kept += 1
        except Exception as error:
            if not any(part in str(error) for part in GONE):
                raise
(root / "kept").write_text(str(kept))
"""
)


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


def _make(session: Any, name: str = "t", properties: str = "") -> None:
    session.sql(f"CREATE TABLE hc.ns.{name} (id BIGINT, v STRING) USING iceberg {properties}")
    session.sql(f"INSERT INTO hc.ns.{name} VALUES (1, 'a'), (2, 'b')")


def _files(folder: Path) -> list[str]:
    return sorted(str(path.relative_to(folder)) for path in folder.rglob("*") if path.is_file())


@pytest.mark.parametrize("word", ["", " PURGE"])
def test_a_drop_deletes_the_directory_and_keeps_files_outside(tmp_path: Path, word: str) -> None:
    warehouse, outside = tmp_path / "wh", tmp_path / "outside"
    session = _open(warehouse)
    session.sql("CREATE NAMESPACE hc.ns")
    _make(session, properties=f"TBLPROPERTIES ('write.data.path'='{outside}/data')")
    frame = session.createDataFrame([(3, "c")], "id BIGINT, v STRING")
    frame.write.parquet(str(outside / "added"))
    source = f"`parquet`.`{outside}/added`"
    session.sql(f"CALL hc.system.add_files(table => 'ns.t', source_table => '{source}')")
    (warehouse / "ns/t/notes.txt").write_text("mine")
    before = _files(outside)
    assert _rows(session, "SELECT count(*) FROM hc.ns.t") == [(3,)]
    session.sql(f"DROP TABLE hc.ns.t{word}")
    assert not any((warehouse / "ns").iterdir())
    assert _files(outside) == before
    assert _rows(session, "SHOW TABLES IN hc.ns") == []
    _make(session)
    assert _rows(session, "SELECT * FROM hc.ns.t") == [(1, "a"), (2, "b")]
    assert len(list((warehouse / "ns/t").rglob("*.parquet"))) == 1
    session.sql(f"DROP TABLE IF EXISTS hc.ns.t{word}")
    session.sql(f"DROP TABLE IF EXISTS hc.ns.t{word}")
    session.sql("DROP NAMESPACE hc.ns")
    assert not any(warehouse.iterdir())


@pytest.mark.parametrize("word", ["", " PURGE"])
def test_a_registered_or_linked_table_does_not_take_its_source_along(
    tmp_path: Path, word: str
) -> None:
    session = _open(tmp_path)
    session.sql("CREATE NAMESPACE hc.ns")
    _make(session)
    before = _files(tmp_path)
    metadata = tmp_path / "ns/t/metadata/v2.metadata.json"
    session.sql(f"CALL hc.system.register_table(table => 'ns.copy', metadata_file => '{metadata}')")
    (tmp_path / "ns/link").symlink_to(tmp_path / "ns/t")
    for name in ("copy", "link"):
        assert len(_rows(session, f"SELECT * FROM hc.ns.{name}")) == 2
        session.sql(f"DROP TABLE hc.ns.{name}{word}")
    assert _files(tmp_path) == before
    assert _rows(session, "SELECT * FROM hc.ns.t") == [(1, "a"), (2, "b")]


def test_a_purge_with_gc_disabled_is_refused_and_a_plain_drop_is_not(tmp_path: Path) -> None:
    session = _open(tmp_path)
    session.sql("CREATE NAMESPACE hc.ns")
    _make(session, properties="TBLPROPERTIES ('gc.enabled'='false')")
    before = _files(tmp_path)
    with pytest.raises(Exception, match="Cannot purge table: GC is disabled"):
        session.sql("DROP TABLE hc.ns.t PURGE")
    assert _files(tmp_path) == before
    session.sql("DROP TABLE hc.ns.t")
    assert _files(tmp_path) == []


@pytest.mark.parametrize("word", ["", " PURGE"])
def test_a_refused_drop_names_the_path_and_deletes_nothing(tmp_path: Path, word: str) -> None:
    warehouse, outside = tmp_path / "wh", tmp_path / "outside"
    session = _open(warehouse)
    session.sql("CREATE NAMESPACE hc.ns")
    _make(session)
    _make(session, "u")
    (warehouse / "ns/t").rename(outside)
    (warehouse / "ns/t").symlink_to(outside)
    (warehouse / "ns/u/inner/metadata").mkdir(parents=True)
    (warehouse / "ns/u/inner/metadata/v1.metadata.json").write_text("{}")
    before = _files(tmp_path)
    for name, path, reason in (
        ("t", outside, "lies outside the warehouse"),
        ("u", warehouse / "ns/u/inner", "holds another table"),
    ):
        with pytest.raises(Exception, match=reason) as refused:
            session.sql(f"DROP TABLE hc.ns.{name}{word}")
        assert str(path) in str(refused.value)
        assert "Nothing was deleted" in str(refused.value)
        assert _rows(session, f"SELECT * FROM hc.ns.{name}") == [(1, "a"), (2, "b")]
    assert _files(tmp_path) == before


def test_a_killed_drop_leaves_whole_tables_and_nothing_else_that_is_listed(tmp_path: Path) -> None:
    names = [f"t{index}" for index in range(12)]
    warehouse = tmp_path / "wh"
    session = _open(warehouse)
    session.sql("CREATE NAMESPACE hc.ns")
    for name in names:
        _make(session, name)
        for index in range(400):
            (warehouse / f"ns/{name}/data/extra{index}").write_text("x")
    generator = random.Random(20261222)
    left = list(names)
    for _ in range(5):
        dropper = subprocess.Popen(
            [sys.executable, "-c", DROPPER, str(tmp_path), ",".join(left)],
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            text=True,
        )
        assert dropper.stdout is not None
        assert dropper.stdout.readline().strip() == left[0]
        time.sleep(generator.uniform(0, 0.02))
        dropper.kill()
        dropper.communicate(timeout=60)
        reader = _open(warehouse)
        left = [row[1] for row in _rows(reader, "SHOW TABLES IN hc.ns")]
        assert _rows(reader, "SHOW NAMESPACES IN hc") == [("ns",)]
        for name in names:
            assert reader.catalog.tableExists(f"hc.ns.{name}") == (name in left)
            assert (warehouse / "ns" / name).exists() == (name in left)
            if name in left:
                assert _rows(reader, f"SELECT * FROM hc.ns.{name}") == [(1, "a"), (2, "b")]
                assert len(list((warehouse / f"ns/{name}/data").glob("extra*"))) == 400
        if len(left) < 3:
            break
    assert len(left) < len(names)
    session = _open(warehouse)
    for name in left:
        session.sql(f"DROP TABLE hc.ns.{name}")
    session.sql("DROP NAMESPACE hc.ns")
    assert not any(warehouse.iterdir())


def test_a_session_uses_a_table_that_another_process_drops_and_creates(tmp_path: Path) -> None:
    warehouse = tmp_path / "wh"
    session = _open(warehouse)
    session.sql("CREATE NAMESPACE hc.ns")
    _make(session)
    user = subprocess.Popen(
        [sys.executable, "-c", USER, str(tmp_path)], stderr=subprocess.PIPE, text=True
    )
    deadline = time.monotonic() + 120
    while not (tmp_path / "ready").exists() and time.monotonic() < deadline:
        time.sleep(0.01)
    expected = [(1, "a"), (2, "b")]
    for index in range(25):
        rows = _rows(session, "SELECT * FROM hc.ns.t WHERE v <> 'w'")
        assert rows == expected, index
        session.sql("DROP TABLE hc.ns.t")
        assert not session.catalog.tableExists("hc.ns.t")
        if index % 2:
            session.sql("CREATE TABLE hc.ns.t (id BIGINT, v STRING) USING iceberg")
            expected = []
        else:
            session.sql(
                "CREATE TABLE hc.ns.t USING iceberg AS SELECT * FROM "
                "(VALUES (CAST(1 AS BIGINT), 'a'), (CAST(2 AS BIGINT), 'b')) AS s(id, v)"
            )
            expected = [(1, "a"), (2, "b")]
        time.sleep(0.02)
    (tmp_path / "stop").write_text("")
    _, errors = user.communicate(timeout=120)
    assert user.returncode == 0, errors
    assert int((tmp_path / "kept").read_text()) > 0
    total = _rows(session, "SELECT count(*) FROM hc.ns.t")[0][0]
    assert len(_rows(session, "SELECT * FROM hc.ns.t")) == total
