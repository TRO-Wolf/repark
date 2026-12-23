from __future__ import annotations

import copy
from collections.abc import Callable, Iterator
from typing import Any

import pyarrow as pa
import pytest
from _fake_catalog_writes import WritingTableService
from _fake_table_service import catalog_settings

from repark import ReparkSession
from repark._native import PyReparkSession
from repark.errors import AnalysisException
from repark.spark.session import _reset_active_session_for_tests

KINDS = ("s3tables", "glue")
UPDATE = {"s3tables": "UpdateTableMetadataLocation", "glue": "UpdateTable"}
LOAD = "GetTable other"
SOURCE = "GetTable own"
MERGE = (
    "MERGE INTO c.other.n1 d USING (SELECT id FROM c.own.t) u ON d.id = u.id "
    "WHEN MATCHED THEN UPDATE SET s = 'm' WHEN NOT MATCHED THEN INSERT (id, s) VALUES (u.id, 'i')"
)
SPARK: list[tuple[str, Callable[[ReparkSession], Any]]] = [
    ("SELECT", lambda s: s.sql("SELECT * FROM c.other.t").collect()),
    (
        "join",
        lambda s: s.sql("SELECT a.id FROM c.own.t a JOIN c.other.t b ON a.id = b.id").collect(),
    ),
    ("tableExists", lambda s: s.catalog.tableExists("c.other.t")),
    ("tableExists of an absent table", lambda s: s.catalog.tableExists("c.other.absent")),
    (
        "CREATE TABLE",
        lambda s: s.sql("CREATE TABLE c.other.n1 (id INT, s STRING) USING iceberg").collect(),
    ),
    (
        "INSERT",
        lambda s: s.sql("INSERT INTO c.other.n1 VALUES (1, 'a'), (2, 'b'), (3, 'c')").collect(),
    ),
    ("UPDATE", lambda s: s.sql("UPDATE c.other.n1 SET s = 'z' WHERE id = 2").collect()),
    ("DELETE", lambda s: s.sql("DELETE FROM c.other.n1 WHERE id = 1").collect()),
    ("MERGE", lambda s: s.sql(MERGE).collect()),
    (
        "INSERT OVERWRITE",
        lambda s: s.sql("INSERT OVERWRITE c.other.n1 SELECT id, 'o' FROM c.own.t").collect(),
    ),
    (
        "ALTER TABLE ADD COLUMN",
        lambda s: s.sql("ALTER TABLE c.other.n1 ADD COLUMN extra INT").collect(),
    ),
    ("writeTo create", lambda s: s.table("c.own.t").writeTo("c.other.w1").create()),
    ("writeTo append", lambda s: s.table("c.own.t").writeTo("c.other.t").append()),
    (
        "CTAS",
        lambda s: s.sql(
            "CREATE TABLE c.other.made USING iceberg AS SELECT id FROM c.other.t"
        ).collect(),
    ),
    ("DROP TABLE", lambda s: s.sql("DROP TABLE c.other.n1").collect()),
]
NATIVE = [
    ("SELECT", "SELECT id FROM c.other.t"),
    ("CREATE TABLE", "CREATE TABLE c.other.nn (id INT)"),
    ("INSERT", "INSERT INTO c.other.nn VALUES (1), (2)"),
    ("DELETE", "DELETE FROM c.other.nn WHERE id = 1"),
    ("DROP TABLE", "DROP TABLE c.other.nn"),
]


def spark_allowed(kind: str) -> dict[str, list[str]]:
    write = [LOAD, LOAD, f"{UPDATE[kind]} other"]
    created = {
        "s3tables": [
            LOAD,
            "GetNamespace other",
            "CreateTable other",
            LOAD,
            f"{UPDATE[kind]} other",
        ],
        "glue": [LOAD, "GetNamespace other", "CreateTable other"],
    }[kind]
    written = {
        "s3tables": [
            SOURCE,
            LOAD,
            SOURCE,
            "GetNamespace other",
            "CreateTable other",
            LOAD,
            f"{UPDATE[kind]} other",
            LOAD,
            f"{UPDATE[kind]} other",
        ],
        "glue": [SOURCE, LOAD, SOURCE, "GetNamespace other", "CreateTable other"],
    }[kind]
    ctas = {
        "s3tables": [
            LOAD,
            "GetNamespace other",
            LOAD,
            "CreateTable other",
            LOAD,
            f"{UPDATE[kind]} other",
            LOAD,
            f"{UPDATE[kind]} other",
        ],
        "glue": [LOAD, "GetNamespace other", LOAD, "CreateTable other"],
    }[kind]
    return {
        "SELECT": [LOAD],
        "join": [LOAD, SOURCE],
        "tableExists": [LOAD],
        "tableExists of an absent table": [LOAD],
        "CREATE TABLE": created,
        "INSERT": write,
        "UPDATE": write,
        "DELETE": write,
        "MERGE": [LOAD, LOAD, SOURCE, f"{UPDATE[kind]} other"],
        "INSERT OVERWRITE": [LOAD, LOAD, SOURCE, f"{UPDATE[kind]} other"],
        "ALTER TABLE ADD COLUMN": write,
        "writeTo create": written,
        "writeTo append": [LOAD, LOAD, SOURCE, SOURCE, f"{UPDATE[kind]} other"],
        "CTAS": ctas,
        "DROP TABLE": [LOAD, "DeleteTable other"],
    }


def native_allowed(kind: str) -> dict[str, list[str]]:
    write = [LOAD, LOAD, f"{UPDATE[kind]} other"]
    created = {
        "s3tables": [LOAD, "CreateTable other", LOAD, f"{UPDATE[kind]} other"],
        "glue": [LOAD, "GetNamespace other", "CreateTable other"],
    }[kind]
    return {
        "SELECT": [LOAD],
        "CREATE TABLE": created,
        "INSERT": write,
        "DELETE": write,
        "DROP TABLE": [LOAD, "DeleteTable other"],
    }


def without_aws(patch: pytest.MonkeyPatch) -> None:
    patch.setenv("AWS_EC2_METADATA_DISABLED", "true")
    patch.setenv("AWS_REGION", "us-east-1")
    patch.setenv("AWS_ACCESS_KEY_ID", "key")
    patch.setenv("AWS_SECRET_ACCESS_KEY", "secret")


def connect(service: WritingTableService, kind: str) -> ReparkSession:
    builder = ReparkSession.builder.appName("catalog-requests")
    for key, value in catalog_settings(service, kind, "c").items():
        builder = builder.config(key, value)
    return builder.getOrCreate()


@pytest.fixture(scope="module")
def seeded() -> Iterator[WritingTableService]:
    with pytest.MonkeyPatch.context() as patch:
        without_aws(patch)
        fake = WritingTableService()
        fake.namespaces = {"own": {}, "other": {}}
        seeder = connect(fake, "s3tables")
        for namespace in ("own", "other"):
            seeder.sql(f"CREATE TABLE c.{namespace}.t (id INT) USING iceberg").collect()
            seeder.sql(f"INSERT INTO c.{namespace}.t VALUES (1), (2)").collect()
        seeder.stop()
        _reset_active_session_for_tests()
        yield fake
        fake.close()


@pytest.fixture
def service(
    seeded: WritingTableService, monkeypatch: pytest.MonkeyPatch
) -> Iterator[WritingTableService]:
    without_aws(monkeypatch)
    fake = WritingTableService()
    fake.namespaces = copy.deepcopy(seeded.namespaces)
    fake.objects = dict(seeded.objects)
    yield fake
    _reset_active_session_for_tests()
    fake.close()
    assert fake.unknown == []


def catalog_calls(service: WritingTableService) -> list[str]:
    return sorted(
        f"{action} {space}".strip()
        for action, space in service.take_calls()
        if not action.startswith("S3 ")
    )


@pytest.mark.parametrize("kind", KINDS)
def test_each_spark_statement_sends_only_its_allowed_requests(
    service: WritingTableService, kind: str
) -> None:
    session = connect(service, kind)
    assert catalog_calls(service) == ["ListNamespaces"]
    measured = {}
    for name, run in SPARK:
        run(session)
        measured[name] = catalog_calls(service)
    assert measured == {name: sorted(calls) for name, calls in spark_allowed(kind).items()}


@pytest.mark.parametrize("kind", KINDS)
def test_each_native_statement_sends_only_its_allowed_requests(
    service: WritingTableService, kind: str
) -> None:
    native = PyReparkSession.native(config=catalog_settings(service, kind, "c"))
    assert catalog_calls(service) == ["ListNamespaces"]
    measured = {}
    for name, text in NATIVE:
        pa.table(native.sql(text))
        measured[name] = catalog_calls(service)
    assert measured == {name: sorted(calls) for name, calls in native_allowed(kind).items()}


@pytest.mark.parametrize("size", [1, 50, 500])
@pytest.mark.parametrize("kind", KINDS)
def test_a_session_start_lists_the_namespaces_and_no_tables(
    monkeypatch: pytest.MonkeyPatch, kind: str, size: int
) -> None:
    without_aws(monkeypatch)
    fake = WritingTableService()
    fake.namespaces = {f"ns{index:04d}": {} for index in range(size)}
    try:
        connect(fake, kind)
        assert catalog_calls(fake) == ["ListNamespaces"]
    finally:
        _reset_active_session_for_tests()
        fake.close()


@pytest.mark.parametrize("kind", KINDS)
def test_a_table_another_session_creates_after_the_start_is_found(
    service: WritingTableService, kind: str
) -> None:
    session = connect(service, kind)
    assert not session.catalog.tableExists("c.other.late")
    with pytest.raises(AnalysisException, match="late"):
        session.sql("SELECT * FROM c.other.late").collect()
    other = PyReparkSession.native(config=catalog_settings(service, kind, "c"))
    pa.table(other.sql("CREATE TABLE c.other.late (id INT)"))
    pa.table(other.sql("INSERT INTO c.other.late VALUES (7)"))
    assert session.catalog.tableExists("c.other.late")
    assert [tuple(row) for row in session.sql("SELECT * FROM c.other.late").collect()] == [(7,)]
    assert "late" in [table.name for table in session.catalog.listTables("c.other")]
