from __future__ import annotations

import threading
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest

from repark import _native
from repark.spark import SparkSession
from repark.spark.session import _reset_active_session_for_tests

pytestmark = pytest.mark.slow

RUNS = 12
HELD_READERS = 2
SCHEMA = "id INT, k INT, s STRING"
MODES = {
    "mor": "'format-version'='2', 'write.delete.mode'='merge-on-read', "
    "'write.update.mode'='merge-on-read', 'write.merge.mode'='merge-on-read'",
    "cow": "'format-version'='2', 'write.delete.mode'='copy-on-write', "
    "'write.update.mode'='copy-on-write', 'write.merge.mode'='copy-on-write'",
}
ROADS = ("name", "other_thread", "sql_view", "temp_view", "frame_before", "spark_table")
BY_NAME = ("name", "other_thread", "spark_table")
Rows = list[tuple[Any, ...]]


def count_s(value: str) -> Callable[[Rows], int]:
    return lambda rows: sum(1 for row in rows if row[1] == value)


def old_and_new(rows: Rows) -> tuple[int, int]:
    return (count_s("old")(rows), count_s("new")(rows))


KINDS: dict[str, tuple[Callable[[Any], Any], Any, tuple[str, ...]]] = {
    "merge": (count_s("mrg"), 100, ROADS),
    "update": (count_s("upd"), 100, ROADS),
    "delete": (lambda rows: sum(1 for row in rows if row[0] < 300), 0, ROADS),
    "insert": (count_s("mine"), 1, ROADS),
    "insert_overwrite": (count_s("old"), 0, ROADS),
    "append": (count_s("app"), 1, ROADS),
    "overwrite_partitions": (count_s("old"), 0, ROADS),
    "ctas_replace": (count_s("old"), 0, ROADS),
    "schema_change": (lambda columns: "extra" in columns, True, BY_NAME),
    "rollback": (count_s("gone"), 0, ROADS),
    "compaction": (lambda rows: len({row[0] for row in rows}), 1, ("name", "other_thread")),
    "drop_create": (old_and_new, (0, 1), (*BY_NAME, "sql_view", "temp_view")),
}
BOTH_MODES = ("merge", "update", "delete")
GUARDS = ("ctas_replace", "schema_change", "compaction")
CASES = [(kind, mode) for kind in KINDS for mode in MODES if mode == "mor" or kind in BOTH_MODES]


class Held:
    def __init__(self, spark: Any) -> None:
        self.spark = spark
        self.target: str | None = None
        self.loads = 0
        self.stop = threading.Event()
        self.threads = [
            threading.Thread(target=self.hold, daemon=True) for _ in range(HELD_READERS)
        ]
        for thread in self.threads:
            thread.start()

    def hold(self) -> None:
        while not self.stop.is_set():
            target = self.target
            if target is None:
                self.stop.wait(0.002)
                continue
            try:
                with _native.StatementScope():
                    while not self.stop.is_set() and self.target == target:
                        self.spark.table(target)
                        self.loads += 1
            except Exception:
                self.stop.wait(0.002)

    def close(self) -> None:
        self.stop.set()
        for thread in self.threads:
            thread.join(timeout=60)


@pytest.fixture
def spark(tmp_path: Path) -> Iterator[Any]:
    _reset_active_session_for_tests()
    session = (
        SparkSession.builder.config("datafusion.execution.target_partitions", "16")
        .config("spark.sql.catalog.hc", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.hc.type", "hadoop")
        .config("spark.sql.catalog.hc.warehouse", str(tmp_path / "warehouse"))
        .getOrCreate()
    )
    session.sql("CREATE NAMESPACE IF NOT EXISTS hc.pin")
    yield session
    session.stop()
    _reset_active_session_for_tests()


def view_of(table: str) -> str:
    return table.replace(".t_", ".v_")


def temp_of(table: str) -> str:
    return table.replace("hc.pin.t_", "tv_")


def create(spark: Any, table: str, mode: str, kind: str) -> None:
    spark.sql(f"CREATE TABLE {table} ({SCHEMA}) USING iceberg TBLPROPERTIES ({MODES[mode]})")
    step = 500 if kind == "compaction" else 3000
    for start in range(0, 3000, step):
        rows = f"range({start}, {start + step}, 3)"
        spark.sql(f"INSERT INTO {table} SELECT CAST(id AS INT), 0, 'old' FROM {rows}")


def commit(spark: Any, kind: str, table: str, mode: str, seed: int | None) -> None:
    short = table.removeprefix("hc.")
    replace = f"CREATE OR REPLACE TABLE {table} USING iceberg TBLPROPERTIES ({MODES[mode]})"
    statements = {
        "merge": f"MERGE INTO {table} t USING (SELECT id, k, s FROM {table} WHERE id < 300) u "
        "ON t.id = u.id WHEN MATCHED THEN UPDATE SET s = 'mrg'",
        "update": f"UPDATE {table} SET s = 'upd' WHERE id < 300",
        "delete": f"DELETE FROM {table} WHERE id < 300",
        "insert": f"INSERT INTO {table} VALUES (99999, 9, 'mine')",
        "insert_overwrite": f"INSERT OVERWRITE {table} "
        f"SELECT id, k, 'ovw' FROM {table} WHERE id < 300",
        "ctas_replace": f"{replace} AS SELECT CAST(id AS INT) AS id, CAST(0 AS INT) AS k, "
        "'ctas' AS s FROM range(0, 300, 3)",
        "schema_change": f"ALTER TABLE {table} ADD COLUMN extra STRING",
        "rollback": f"CALL hc.system.rollback_to_snapshot('{short}', {seed})",
        "compaction": f"CALL hc.system.rewrite_data_files(table => '{short}')",
    }
    if kind == "append":
        spark.createDataFrame([(99998, 9, "app")], SCHEMA).writeTo(table).append()
    elif kind == "overwrite_partitions":
        spark.createDataFrame([(99997, 9, "owp")], SCHEMA).writeTo(table).overwritePartitions()
    elif kind == "drop_create":
        spark.sql(f"DROP TABLE {table}")
        spark.sql(f"CREATE TABLE {table} ({SCHEMA}) USING iceberg TBLPROPERTIES ({MODES[mode]})")
        spark.sql(f"INSERT INTO {table} VALUES (5, 5, 'new')")
    else:
        spark.sql(statements[kind])


def read(spark: Any, kind: str, road: str, table: str, frame: Any) -> Any:
    if kind == "schema_change":
        if road == "spark_table":
            return spark.table(table).columns
        return spark.sql(f"SELECT * FROM {table} LIMIT 1").columns
    wanted = ["_file", "s"] if kind == "compaction" else ["id", "s"]
    listed = ", ".join(wanted)
    frames = {
        "name": lambda: spark.sql(f"SELECT {listed} FROM {table}"),
        "sql_view": lambda: spark.sql(f"SELECT {listed} FROM {view_of(table)}"),
        "temp_view": lambda: spark.sql(f"SELECT {listed} FROM {temp_of(table)}"),
        "frame_before": lambda: frame.select(*wanted),
        "spark_table": lambda: spark.table(table).select(*wanted),
    }
    return [tuple(row) for row in frames[road]().collect()]


def on_other_thread(call: Callable[[], Any]) -> Any:
    box: dict[str, Any] = {}
    helper = threading.Thread(target=lambda: box.update(found=call()))
    helper.start()
    helper.join(timeout=120)
    return box.get("found")


def one_run(spark: Any, held: Held, kind: str, mode: str, run: int) -> list[tuple[Any, ...]]:
    table = f"hc.pin.t_{kind}_{mode}_{run}"
    create(spark, table, mode, kind)
    seed = None
    if kind == "rollback":
        snapshots = f"SELECT snapshot_id FROM {table}.snapshots ORDER BY committed_at DESC"
        seed = spark.sql(snapshots).collect()[0][0]
        spark.sql(f"INSERT INTO {table} VALUES (88888, 8, 'gone')")
    spark.sql(f"CREATE VIEW {view_of(table)} AS SELECT * FROM {table}")
    spark.sql(f"CREATE OR REPLACE TEMP VIEW {temp_of(table)} AS SELECT * FROM {table}")
    frame = spark.table(table)
    held.target = table
    try:
        commit(spark, kind, table, mode, seed)
        probe, right, roads = KINDS[kind]
        wrong = []
        for road in roads:
            if road == "other_thread":
                found = on_other_thread(lambda: read(spark, kind, "name", table, frame))
            else:
                found = read(spark, kind, road, table, frame)
            value = None if found is None else probe(found)
            if value != right:
                wrong.append((run, road, value))
        return wrong
    finally:
        held.target = None
        spark.sql(f"DROP VIEW IF EXISTS {temp_of(table)}")


@pytest.mark.parametrize(
    ("kind", "mode"),
    CASES,
    ids=[f"guard-{kind}-{mode}" if kind in GUARDS else f"{kind}-{mode}" for kind, mode in CASES],
)
def test_a_read_after_the_sessions_commit_answers_it(spark: Any, kind: str, mode: str) -> None:
    held = Held(spark)
    try:
        wrong = [found for run in range(RUNS) for found in one_run(spark, held, kind, mode, run)]
    finally:
        held.close()
    assert held.loads > 0
    assert wrong == []
