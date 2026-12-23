from __future__ import annotations

from collections.abc import Iterator

import pyarrow as pa
import pytest
from _fake_catalog_writes import WritingTableService
from _fake_table_service import catalog_settings

from repark import ReparkSession
from repark._native import PyReparkSession
from repark.spark.session import _reset_active_session_for_tests

KINDS = ("s3tables", "glue")
MODES = ("copy-on-write", "merge-on-read")
AFTER_WRITES = "after the writes"
BEFORE_UPDATE = "before the update"
AFTER_LOAD = "after the first load"
TARGET = "c.other.t"
STATEMENTS = {
    "INSERT": f"INSERT INTO {TARGET} VALUES (5, 'e')",
    "UPDATE": f"UPDATE {TARGET} SET s = 'u' WHERE id = 1",
    "DELETE": f"DELETE FROM {TARGET} WHERE id = 1",
    "MERGE": (
        f"MERGE INTO {TARGET} d USING c.own.src u ON d.id = u.id "
        "WHEN MATCHED THEN UPDATE SET s = u.s "
        "WHEN NOT MATCHED THEN INSERT (id, s) VALUES (u.id, u.s)"
    ),
    "INSERT OVERWRITE": f"INSERT OVERWRITE {TARGET} SELECT id, s FROM c.own.src",
}
OTHER = f"DELETE FROM {TARGET} WHERE id = 3"
UPDATES = {"s3tables": "UpdateTableMetadataLocation", "glue": "UpdateTable"}
DATA = {"s3tables": "other/t/data", "glue": "other.db/t/data"}
COMMITTED = "committed"
REFUSED = "refused"
STARTING = [(1, "a"), (2, "b"), (3, "c")]
ALONE = {
    "INSERT": [(1, "a"), (2, "b"), (3, "c"), (5, "e")],
    "UPDATE": [(1, "u"), (2, "b"), (3, "c")],
    "DELETE": [(2, "b"), (3, "c")],
    "MERGE": [(1, "a"), (2, "m"), (3, "c"), (4, "n")],
    "INSERT OVERWRITE": [(2, "m"), (4, "n")],
}
UNTOUCHED = [(1, "a"), (2, "b")]
BESIDE = {
    "INSERT": (COMMITTED, [(1, "a"), (2, "b"), (5, "e")]),
    ("DELETE", "merge-on-read"): (COMMITTED, [(2, "b")]),
}


def without_aws(patch: pytest.MonkeyPatch) -> None:
    patch.setenv("AWS_EC2_METADATA_DISABLED", "true")
    patch.setenv("AWS_REGION", "us-east-1")
    patch.setenv("AWS_ACCESS_KEY_ID", "key")
    patch.setenv("AWS_SECRET_ACCESS_KEY", "secret")


@pytest.fixture
def service(monkeypatch: pytest.MonkeyPatch) -> Iterator[WritingTableService]:
    without_aws(monkeypatch)
    fake = WritingTableService()
    fake.namespaces = {"own": {}, "other": {}}
    yield fake
    _reset_active_session_for_tests()
    fake.close()


def connect(service: WritingTableService, kind: str) -> ReparkSession:
    builder = ReparkSession.builder.appName("catalog-interleave")
    for key, value in catalog_settings(service, kind, "c").items():
        builder = builder.config(key, value)
    return builder.getOrCreate()


def prepared(service: WritingTableService, kind: str, mode: str) -> ReparkSession:
    session = connect(service, kind)
    modes = ", ".join(
        f"'write.{operation}.mode'='{mode}'" for operation in ("update", "delete", "merge")
    )
    session.sql(
        f"CREATE TABLE {TARGET} (id INT, s STRING) USING iceberg "
        f"TBLPROPERTIES ('format-version'='2', {modes})"
    ).collect()
    session.sql(f"INSERT INTO {TARGET} VALUES (1, 'a'), (2, 'b'), (3, 'c')").collect()
    session.sql("CREATE TABLE c.own.src (id INT, s STRING) USING iceberg").collect()
    session.sql("INSERT INTO c.own.src VALUES (2, 'm'), (4, 'n')").collect()
    return session


def outcome(session: ReparkSession, statement: str) -> str:
    try:
        session.sql(statement).collect()
    except Exception as error:
        if "conflicting" in str(error):
            return REFUSED
        return f"{type(error).__name__}: {error}"
    return COMMITTED


def stored(session: ReparkSession) -> list[tuple[object, ...]]:
    return sorted(tuple(row) for row in session.table(TARGET).collect())


def interleaved(
    service: WritingTableService, kind: str, mode: str, name: str, moment: str
) -> tuple[str, list[tuple[object, ...]], list[tuple[str, str]]]:
    session = prepared(service, kind, mode)
    other = PyReparkSession.native(config=catalog_settings(service, kind, "c"))
    mine: list[tuple[str, str]] = []
    commits: list[int] = []

    def commit_other() -> None:
        mine.extend(service.take_calls())
        pa.table(other.sql(OTHER))
        service.take_calls()
        commits.append(1)

    if moment == AFTER_WRITES:
        service.after_writing(DATA[kind], "other", commit_other)
    elif moment == BEFORE_UPDATE:
        service.before(UPDATES[kind], "other", commit_other)
    else:
        service.after("GetTable", "other", commit_other)
    service.take_calls()
    answer = outcome(session, STATEMENTS[name])
    mine.extend(service.take_calls())
    assert commits == [1]
    return answer, stored(session), [call for call in mine if not call[0].startswith("S3 ")]


def expected(name: str, mode: str) -> tuple[str, list[tuple[object, ...]]]:
    return BESIDE.get(name) or BESIDE.get((name, mode)) or (REFUSED, UNTOUCHED)


@pytest.mark.parametrize("moment", [AFTER_WRITES, BEFORE_UPDATE])
@pytest.mark.parametrize("name", list(STATEMENTS))
@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("kind", KINDS)
def test_another_session_commits_between_the_load_and_the_commit(
    service: WritingTableService, kind: str, mode: str, name: str, moment: str
) -> None:
    answer, rows, _ = interleaved(service, kind, mode, name, moment)
    assert (answer, rows) == expected(name, mode)


@pytest.mark.parametrize("name", list(STATEMENTS))
@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("kind", KINDS)
def test_a_commit_right_after_the_planning_load_is_found_at_the_commit(
    service: WritingTableService, kind: str, mode: str, name: str
) -> None:
    answer, rows, _ = interleaved(service, kind, mode, name, AFTER_LOAD)
    assert (answer, rows) == expected(name, mode)


@pytest.mark.parametrize("kind", KINDS)
def test_a_retried_commit_loads_the_table_again(service: WritingTableService, kind: str) -> None:
    answer, rows, calls = interleaved(service, kind, MODES[0], "INSERT", BEFORE_UPDATE)
    assert (answer, rows) == BESIDE["INSERT"]
    update = UPDATES[kind]
    assert [action for action, space in calls if space == "other"] == [
        "GetTable",
        "GetTable",
        "GetTable",
        update,
        "GetTable",
        "GetTable",
        update,
    ]


@pytest.mark.parametrize("name", list(STATEMENTS))
@pytest.mark.parametrize("kind", KINDS)
def test_a_statement_alone_lands_its_rows(
    service: WritingTableService, kind: str, name: str
) -> None:
    session = prepared(service, kind, MODES[0])
    assert stored(session) == STARTING
    assert outcome(session, STATEMENTS[name]) == COMMITTED
    assert stored(session) == ALONE[name]
