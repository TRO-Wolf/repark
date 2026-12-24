from __future__ import annotations

import json
import re
import threading
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

import _stand_in
import pyarrow as pa
import pytest
from _opened_stand_in import KINDS, stand_in

from repark import ReparkSession
from repark._native import PyReparkSession
from repark_parity.icematrix.services import object_key

Answer = tuple[Any, ...]
Statement = Callable[[Any, str], Any]


def ids(session: ReparkSession, text: str) -> list[int]:
    return sorted(row[0] for row in session.sql(text).collect())


def native_ids(native: PyReparkSession, text: str) -> list[int]:
    return sorted(pa.table(native.sql(text)).column(0).to_pylist())


def used(session: ReparkSession, namespace: str) -> list[int]:
    session.sql(f"USE sc.{namespace}").collect()
    return ids(session, "SELECT id FROM t")


SPARK: dict[str, Statement] = {
    "SELECT": lambda s, ns: ids(s, f"SELECT id FROM sc.{ns}.t"),
    "INSERT": lambda s, ns: s.sql(f"INSERT INTO sc.{ns}.t VALUES (2)").collect(),
    "UPDATE": lambda s, ns: s.sql(f"UPDATE sc.{ns}.t SET id = 10 WHERE id = 1").collect(),
    "DELETE": lambda s, ns: s.sql(f"DELETE FROM sc.{ns}.t WHERE id = 1").collect(),
    "MERGE": lambda s, ns: s.sql(
        f"MERGE INTO sc.{ns}.t d USING (SELECT 1 AS id UNION ALL SELECT 3 AS id) u "
        "ON d.id = u.id WHEN MATCHED THEN UPDATE SET id = 11 WHEN NOT MATCHED THEN INSERT *"
    ).collect(),
    "DESCRIBE": lambda s, ns: [tuple(r)[:2] for r in s.sql(f"DESCRIBE TABLE sc.{ns}.t").collect()],
    "SHOW TABLES IN": lambda s, ns: sorted(
        r[1] for r in s.sql(f"SHOW TABLES IN sc.{ns}").collect()
    ),
    "SHOW NAMESPACES": lambda s, ns: ns in [r[0] for r in s.sql("SHOW NAMESPACES IN sc").collect()],
    "USE": used,
    "CREATE TABLE": lambda s, ns: s.sql(
        f"CREATE TABLE sc.{ns}.t2 (id INT) USING iceberg"
    ).collect(),
    "tableExists": lambda s, ns: s.catalog.tableExists(f"sc.{ns}.t"),
    "listTables": lambda s, ns: sorted(t.name for t in s.catalog.listTables(f"sc.{ns}")),
    "spark.table": lambda s, ns: sorted(r[0] for r in s.table(f"sc.{ns}.t").collect()),
    "writeTo append": lambda s, ns: (
        s.createDataFrame([(5,)], "id INT").writeTo(f"sc.{ns}.t").append()
    ),
}
NATIVE: dict[str, Statement] = {
    "native SELECT": lambda n, ns: native_ids(n, f"SELECT id FROM sc.{ns}.t"),
    "native INSERT": lambda n, ns: pa.table(n.sql(f"INSERT INTO sc.{ns}.t VALUES (6)")).num_rows,
}
READS_AND_WRITES = ("SELECT", "INSERT", "native SELECT", "native INSERT")
DROPPED_ONLY = "CREATE NAMESPACE"
GONE = (
    "not found",
    "The specified bucket does not exist",
    "The specified key does not exist",
)
HALF_CREATED = "does not have metadata location"


class World:
    def __init__(self, session: ReparkSession, service: _stand_in.StandIn, kind: str) -> None:
        self.base = session
        self.service = service
        self.kind = kind
        self.made = 0
        session.sql("CREATE TABLE sc.ns.seed (id INT) USING iceberg").collect()

    def name(self, row: str) -> str:
        self.made += 1
        return f"{row.replace('-', '_')}_{self.made}"

    def opened(self, native: bool) -> Any:
        if native:
            door = PyReparkSession.native(
                config=_stand_in.catalog_settings(self.service, self.kind, "sc")
            )
            native_ids(door, "SELECT id FROM sc.ns.seed")
            return door
        session = self.base.newSession()
        ids(session, "SELECT id FROM sc.ns.seed")
        return session

    def sql(self, *statements: str) -> None:
        for statement in statements:
            self.base.sql(statement).collect()

    def filled(self, namespace: str, value: int = 1) -> None:
        self.sql(
            f"CREATE TABLE sc.{namespace}.t (id INT) USING iceberg",
            f"INSERT INTO sc.{namespace}.t VALUES ({value})",
        )

    def uuid(self, namespace: str) -> str | None:
        entry = self.service.namespaces.get(namespace, {}).get("t")
        if entry is None:
            return None
        metadata = self.service.objects[object_key(entry["metadataLocation"])]
        return json.loads(metadata)["table-uuid"]


def answered(action: Callable[[], Any], namespace: str) -> Answer:
    try:
        value = action()
    except Exception as error:
        condition = getattr(error, "getCondition", lambda: None)()
        first = (str(error).splitlines() or [""])[0].replace(namespace, "<ns>")
        return ("refused", type(error).__name__, condition, re.sub(r"\d{6,}", "<n>", first))
    return ("ok", value if not hasattr(value, "collect") else None)


def seen_after(world: World, namespace: str) -> tuple[Answer, Answer]:
    reader = world.base.newSession()
    rows = answered(lambda: ids(reader, f"SELECT id FROM sc.{namespace}.t"), namespace)
    tables = answered(lambda: SPARK["SHOW TABLES IN"](reader, namespace), namespace)
    return rows, tables


def prepared(world: World, row: str, native: bool, fresh: bool) -> tuple[Any, str]:
    namespace = world.name(row)
    door = None
    if row in ("dropped", "recreated", "table-recreated"):
        world.sql(f"CREATE NAMESPACE sc.{namespace}")
        world.filled(namespace)
    if row == "known":
        world.sql(f"CREATE NAMESPACE sc.{namespace}")
    if not fresh:
        door = world.opened(native)
        reading = f"SELECT id FROM sc.{namespace}.t"
        if row in ("dropped", "recreated", "table-recreated"):
            (native_ids if native else ids)(door, reading)
        if row == "known" and not native:
            door.sql(f"SHOW TABLES IN sc.{namespace}").collect()
    if row == "created":
        world.sql(f"CREATE NAMESPACE sc.{namespace}")
        world.filled(namespace)
    if row in ("dropped", "recreated"):
        world.sql(f"DROP TABLE sc.{namespace}.t", f"DROP NAMESPACE sc.{namespace}")
    if row == "recreated":
        world.sql(f"CREATE NAMESPACE sc.{namespace}")
        world.filled(namespace, 100)
    if row == "known":
        world.filled(namespace)
    if row == "table-recreated":
        world.sql(f"DROP TABLE sc.{namespace}.t")
        world.filled(namespace, 100)
    if fresh:
        door = world.opened(native)
    return door, namespace


def statements(row: str) -> dict[str, tuple[bool, Statement]]:
    every = {name: (False, run) for name, run in SPARK.items()}
    every |= {name: (True, run) for name, run in NATIVE.items()}
    if row in ("recreated", "known", "table-recreated"):
        return {name: every[name] for name in READS_AND_WRITES}
    if row == "dropped":
        every[DROPPED_ONLY] = (False, lambda s, ns: s.sql(f"CREATE NAMESPACE sc.{ns}").collect())
    return every


def answers(world: World, row: str, fresh: bool) -> dict[str, tuple[Answer, ...]]:
    found: dict[str, tuple[Answer, ...]] = {}
    for name, (native, run) in statements(row).items():
        door, namespace = prepared(world, row, native, fresh)
        made = world.uuid(namespace)
        answer = answered(lambda run=run, door=door, ns=namespace: run(door, ns), namespace)
        kept = world.uuid(namespace) == made if row.endswith("recreated") else None
        found[name] = (answer, *seen_after(world, namespace), ("same table", kept))
    return found


ROWS = ("created", "dropped", "recreated", "known", "table-recreated")


@pytest.mark.parametrize("row", ROWS)
@pytest.mark.parametrize("kind", KINDS)
def test_an_open_session_answers_a_later_change_as_a_fresh_session_does(
    tmp_path: Path, kind: str, row: str
) -> None:
    with stand_in(tmp_path, kind) as (session, service):
        world = World(session, service, kind)
        opened = answers(world, row, fresh=False)
        assert opened == answers(world, row, fresh=True)
    if row != "dropped":
        assert {name: answer[0][0] for name, answer in opened.items()} == dict.fromkeys(
            opened, "ok"
        )
    if row.endswith("recreated"):
        assert opened["INSERT"][1] == ("ok", [2, 100])
        assert opened["native INSERT"][1] == ("ok", [6, 100])
        assert {answer[3] for answer in opened.values()} == {("same table", True)}


def raced(readers: list[Any], read: Callable[[Any], Any]) -> list[Any]:
    barrier = threading.Barrier(len(readers))

    def ready(reader: Any) -> Any:
        barrier.wait()
        return read(reader)

    with ThreadPoolExecutor(len(readers)) as pool:
        return list(pool.map(ready, readers))


@pytest.mark.parametrize("kind", KINDS)
def test_threads_and_sessions_resolve_a_later_namespace_together(tmp_path: Path, kind: str) -> None:
    with stand_in(tmp_path, kind) as (session, service):
        world = World(session, service, kind)
        one, two, door = world.opened(False), world.opened(False), world.opened(True)
        world.sql("CREATE NAMESPACE sc.later")
        world.filled("later")
        readers = [one, one, two, two, door]

        def read(reader: Any) -> Any:
            text = "SELECT id FROM sc.later.t"
            if reader is door:
                return answered(lambda: native_ids(door, text), "later")
            return answered(lambda: ids(reader, text), "later")

        assert raced(readers, read) == [("ok", [1])] * len(readers)
        gone = threading.Thread(
            target=world.sql,
            args=(
                "DROP TABLE sc.later.t",
                "DROP NAMESPACE sc.later",
                "CREATE NAMESPACE sc.later",
                "CREATE TABLE sc.later.t (id INT) USING iceberg",
                "INSERT INTO sc.later.t VALUES (100)",
            ),
        )
        gone.start()
        during = raced(readers, read)
        gone.join()
        rows = [tuple(answer[1]) for answer in during if answer[0] == "ok"]
        refusals = [answer[3] for answer in during if answer[0] == "refused"]
        assert set(rows) <= {(1,), (), (100,)}
        passing = GONE + ((HALF_CREATED,) if kind == "s3tables" else ())
        assert [text for text in refusals if not any(part in text for part in passing)] == []
        assert raced(readers, read) == [("ok", [100])] * len(readers)
        assert world.uuid("later") is not None


def test_a_reader_is_refused_in_words_while_s3_tables_holds_a_table_without_metadata(
    tmp_path: Path,
) -> None:
    with stand_in(tmp_path, "s3tables") as (session, service):
        world = World(session, service, "s3tables")
        one, door = world.opened(False), world.opened(True)
        before = len(service.calls)
        world.sql("CREATE TABLE sc.ns.whole (id INT) USING iceberg")
        steps = [action for action, _ in service.calls[before:]]
        assert steps.index("CreateTable") < steps.index("UpdateTableMetadataLocation")
        service.create_table("ns", "t")
        text = "SELECT id FROM sc.ns.t"
        during = [
            answered(lambda: ids(one, text), "ns"),
            answered(lambda: native_ids(door, text), "ns"),
        ]
        assert [answer[0] for answer in during] == ["refused", "refused"]
        assert [HALF_CREATED in answer[3] for answer in during] == [True, True]
        assert not any(part in answer[3] for answer in during for part in GONE)
        world.sql(
            "DROP TABLE sc.ns.t",
            "CREATE TABLE sc.ns.t (id INT) USING iceberg",
            "INSERT INTO sc.ns.t VALUES (7)",
        )
        assert ids(one, text) == [7]
        assert native_ids(door, text) == [7]
