from __future__ import annotations

import copy
import re
import warnings
from collections.abc import Callable, Iterator

import pyarrow as pa
import pytest
from _fake_catalog_writes import SERVICE_FAILURES
from _fake_table_service import (
    ARN,
    DENIED,
    THROTTLED,
    FakeTableService,
    catalog_settings,
    denial,
)

import repark
from repark import ReparkSession
from repark._native import PyReparkSession
from repark.errors import AnalysisException, PySparkException
from repark.spark.session import _reset_active_session_for_tests

KINDS = ("s3tables", "glue")
LISTING = f"Cannot list the tables of namespace `other`: {DENIED}: {denial('ListTables')}"
LOAD = f"Cannot load table `other.t`: {DENIED}: {denial('GetTable')}"
ROWS = [(1,), (2,)]
INFORMATION_SCHEMA = "datafusion.catalog.information_schema"
PLACES = {
    "s3tables": f"table bucket `{ARN}`",
    "glue": "the Glue Data Catalog of the credentials' account in region `us-east-1`",
}
STORAGE_CAUSE = re.compile(
    r"Cannot load table `other\.t`: Failure in doing io operation, source: PermissionDenied "
    r'\(persistent\) at read, context: \{ .* \} => S3Error \{ code: "AccessDenied", '
    r'message: "Access Denied"'
)


@pytest.fixture(scope="module")
def seeded() -> Iterator[FakeTableService]:
    with pytest.MonkeyPatch.context() as patch:
        without_aws(patch)
        fake = FakeTableService()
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
    seeded: FakeTableService, monkeypatch: pytest.MonkeyPatch
) -> Iterator[FakeTableService]:
    without_aws(monkeypatch)
    fake = FakeTableService()
    fake.namespaces = copy.deepcopy(seeded.namespaces)
    fake.objects = dict(seeded.objects)
    yield fake
    fake.close()
    assert fake.unknown == []


def without_aws(patch: pytest.MonkeyPatch) -> None:
    patch.setenv("AWS_EC2_METADATA_DISABLED", "true")
    patch.setenv("AWS_REGION", "us-east-1")
    patch.setenv("AWS_ACCESS_KEY_ID", "key")
    patch.setenv("AWS_SECRET_ACCESS_KEY", "secret")


def connect(service: FakeTableService, kind: str) -> ReparkSession:
    builder = ReparkSession.builder.appName("unlisted-namespace")
    for key, value in catalog_settings(service, kind, "c").items():
        builder = builder.config(key, value)
    return builder.getOrCreate()


def rows(session: ReparkSession, table: str) -> list[tuple[int, ...]]:
    return sorted(tuple(row) for row in session.table(table).collect())


def assert_said_once(error: pytest.ExceptionInfo[BaseException], expected: str) -> None:
    text = str(error.value)
    assert text.count(expected) == 1, text
    assert text.count(DENIED) == 1, text
    assert "raw: Response" not in text


@pytest.mark.parametrize("kind", KINDS)
def test_a_session_starts_beside_a_namespace_it_cannot_list(
    service: FakeTableService, kind: str
) -> None:
    service.refuse("ListTables", "other")
    session = connect(service, kind)
    assert service.take_calls() == [("ListNamespaces", "")]
    assert rows(session, "c.own.t") == ROWS
    assert rows(session, "c.other.t") == ROWS
    assert [action for action, _ in service.take_calls() if action == "ListTables"] == []


@pytest.mark.parametrize("kind", KINDS)
def test_a_throttled_listing_lets_the_session_start(service: FakeTableService, kind: str) -> None:
    service.refuse("ListTables", "other", THROTTLED)
    session = connect(service, kind)
    assert rows(session, "c.other.t") == ROWS
    service.allow("ListTables", "other")
    assert [table.name for table in session.catalog.listTables("c.other")] == ["t"]


@pytest.mark.parametrize("kind", KINDS)
def test_only_the_refused_namespace_fails_to_list_until_it_is_granted(
    service: FakeTableService, kind: str
) -> None:
    service.refuse("ListTables", "other")
    session = connect(service, kind)
    for listing in (
        lambda: session.sql("SHOW TABLES IN c.other").collect(),
        lambda: session.sql("SHOW TABLES IN c.other LIKE 't*'").collect(),
        lambda: session.catalog.listTables("c.other"),
        lambda: session.catalog.listTables("c.other", "t*"),
    ):
        for _ in range(2):
            with pytest.raises(PySparkException) as error:
                listing()
            assert_said_once(error, LISTING)
    assert [table.name for table in session.catalog.listTables("c.own")] == ["t"]
    assert len(session.sql("SHOW TABLES IN c.own").collect()) == 1
    names = {row[0] for row in session.sql("SHOW NAMESPACES IN c").collect()}
    assert names == {"own", "other"}
    assert session.catalog.databaseExists("c.other")
    with pytest.raises(AnalysisException, match="SCHEMA_NOT_FOUND"):
        session.catalog.listTables("c.absent")
    service.allow("ListTables", "other")
    assert [table.name for table in session.catalog.listTables("c.other")] == ["t"]
    assert len(session.sql("SHOW TABLES IN c.other").collect()) == 1


@pytest.mark.parametrize("kind", KINDS)
def test_the_current_namespace_can_be_one_that_cannot_be_listed(
    service: FakeTableService, kind: str
) -> None:
    service.refuse("ListTables", "other")
    session = connect(service, kind)
    session.sql("USE c.other")
    assert rows(session, "t") == ROWS
    assert session.catalog.tableExists("t")
    with pytest.raises(PySparkException) as error:
        session.catalog.listTables()
    assert_said_once(error, LISTING)


@pytest.mark.parametrize("kind", KINDS)
def test_a_current_namespace_that_does_not_exist_still_lists_the_temporary_views(
    service: FakeTableService, kind: str
) -> None:
    session = connect(service, kind)
    session.sql("USE c")
    assert session.catalog.currentDatabase() not in service.namespaces
    session.createDataFrame([(1,)], ["id"]).createOrReplaceTempView("seen")
    assert [table.name for table in session.catalog.listTables()] == ["seen"]


def test_every_way_to_name_a_table_works_without_a_listing(service: FakeTableService) -> None:
    service.refuse("ListTables", "other")
    session = connect(service, "s3tables")
    session.table("c.own.t").writeTo("c.other.t").append()
    assert rows(session, "c.other.t") == [(1,), (1,), (2,), (2,)]
    session.range(3, 4).selectExpr("CAST(id AS INT) AS id").write.mode("append").saveAsTable(
        "c.other.t"
    )
    session.sql("INSERT INTO c.other.t VALUES (4)")
    session.sql("UPDATE c.other.t SET id = 9 WHERE id = 4")
    session.sql("DELETE FROM c.other.t WHERE id < 3")
    session.sql(
        "MERGE INTO c.other.t t USING c.own.t s ON t.id = s.id WHEN NOT MATCHED THEN INSERT *"
    )
    assert rows(session, "c.other.t") == [(1,), (2,), (3,), (9,)]
    session.sql("CREATE TABLE c.other.made USING iceberg AS SELECT id FROM c.other.t").collect()
    assert rows(session, "c.other.made") == rows(session, "c.other.t")
    assert [row[0] for row in session.sql("DESCRIBE TABLE c.other.t").collect()] == ["id"]
    assert session.sql("SELECT * FROM c.other.t.snapshots").count() >= 6
    assert session.catalog.tableExists("c.other.t")
    assert not session.catalog.tableExists("c.other.absent")
    assert session.catalog.getTable("c.other.t").name == "t"
    assert [column.name for column in session.catalog.listColumns("c.other.t")] == ["id"]
    session.catalog.refreshTable("c.other.t")
    session.refresh_catalog_provider("c")
    assert rows(session, "c.other.made") == rows(session, "c.other.t")
    for missing in (
        lambda: session.table("c.other.absent").collect(),
        lambda: session.sql("SELECT * FROM c.other.absent").collect(),
    ):
        with pytest.raises(AnalysisException, match="absent"):
            missing()


@pytest.mark.parametrize("kind", KINDS)
@pytest.mark.parametrize(
    "statement",
    [
        lambda session: session.table("c.other.t").collect(),
        lambda session: session.sql("SELECT * FROM c.other.t").collect(),
        lambda session: session.sql("INSERT INTO c.other.t VALUES (3)").collect(),
        lambda session: session.sql("DELETE FROM c.other.t WHERE id = 1").collect(),
        lambda session: session.sql("DESCRIBE TABLE c.other.t").collect(),
        lambda session: session.table("c.own.t").writeTo("c.other.t").append(),
        lambda session: session.catalog.tableExists("c.other.t"),
        lambda session: session.catalog.getTable("c.other.t"),
        lambda session: session.catalog.listColumns("c.other.t"),
    ],
    ids=[
        "spark.table",
        "SELECT",
        "INSERT",
        "DELETE",
        "DESCRIBE",
        "writeTo",
        "tableExists",
        "getTable",
        "listColumns",
    ],
)
def test_a_refused_load_names_the_table_and_the_reason_once(
    service: FakeTableService, kind: str, statement: Callable[[ReparkSession], object]
) -> None:
    service.refuse("ListTables", "other")
    service.refuse("GetTable", "other")
    session = connect(service, kind)
    with pytest.raises(PySparkException) as error:
        statement(session)
    assert_said_once(error, LOAD)
    service.allow("GetTable", "other")
    assert rows(session, "c.other.t") == ROWS


@pytest.mark.parametrize("kind", KINDS)
def test_a_table_whose_files_are_refused_is_named_and_not_reported_as_absent(
    service: FakeTableService, kind: str
) -> None:
    service.refuse("ListTables", "other")
    service.unreadable.add("other")
    session = connect(service, kind)
    for statement in ("SELECT * FROM c.other.t", "DESCRIBE TABLE c.other.t"):
        with pytest.raises(PySparkException, match=r"Cannot load table `other\.t`: ") as error:
            session.sql(statement).collect()
        assert STORAGE_CAUSE.search(str(error.value)), str(error.value)
    assert session.catalog.tableExists("c.other.t")
    service.unreadable.clear()
    assert rows(session, "c.other.t") == ROWS


@pytest.mark.parametrize("kind", KINDS)
def test_the_native_door_resolves_by_name(
    service: FakeTableService, kind: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    service.refuse("ListTables", "other")
    native = PyReparkSession.native(config=catalog_settings(service, kind, "c"))
    monkeypatch.setattr(repark, "_ANSI_NATIVE", native)
    assert repark.sql("SELECT id FROM c.other.t ORDER BY id").to_arrow().num_rows == 2
    service.refuse("GetTable", "other")
    with pytest.raises(PySparkException) as error:
        repark.sql("SELECT id FROM c.other.t").to_arrow()
    assert_said_once(error, LOAD)


def notes(caught: list[warnings.WarningMessage], fragment: str) -> list[str]:
    return [str(note.message) for note in caught if fragment in str(note.message)]


@pytest.mark.parametrize("kind", KINDS)
def test_a_refused_list_of_namespaces_starts_the_session_with_a_warning(
    service: FakeTableService, kind: str
) -> None:
    service.refuse("ListNamespaces", "")
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        session = connect(service, kind)
    assert notes(caught, "refused the list of its namespaces") == [
        f"The catalog `c` at {PLACES[kind]} refused the list of its namespaces, so this "
        "session looks up each namespace by name when a statement names it and cannot list "
        f"the namespaces of this catalog: {DENIED}: {denial('ListNamespaces')}"
    ]
    assert rows(session, "c.own.t") == ROWS
    service.refuse("GetTable", "other")
    with pytest.raises(PySparkException) as error:
        session.sql("SELECT * FROM c.other.t").collect()
    assert_said_once(
        error,
        f"Cannot load table `other.t` from the catalog `c` at {PLACES[kind]}: "
        f"{DENIED}: {denial('GetTable')}",
    )


@pytest.mark.parametrize("code", [THROTTLED, *SERVICE_FAILURES])
@pytest.mark.parametrize("kind", KINDS)
def test_a_list_of_namespaces_that_fails_for_another_reason_still_fails_the_session(
    service: FakeTableService, kind: str, code: str
) -> None:
    service.refuse("ListNamespaces", "", code)
    with pytest.raises(PySparkException) as error:
        connect(service, kind)
    text = str(error.value)
    expected = f"The catalog `c` at {PLACES[kind]} could not list its namespaces: {code}: "
    assert text.count(expected) == 1, text
    assert "raw: Response" not in text


@pytest.mark.parametrize("kind", KINDS)
def test_a_wrong_table_bucket_or_account_names_the_catalog_and_the_place_at_the_start(
    service: FakeTableService, kind: str
) -> None:
    service.refuse("ListNamespaces", "", "NotFoundException")
    with pytest.raises(PySparkException) as error:
        connect(service, kind)
    code = {"s3tables": "NotFoundException", "glue": "EntityNotFoundException"}[kind]
    text = str(error.value)
    expected = f"The catalog `c` at {PLACES[kind]} could not list its namespaces: {code}: "
    assert text.count(expected) == 1, text
    assert "raw: Response" not in text


@pytest.mark.parametrize("kind", KINDS)
def test_a_catalog_that_cannot_be_reached_still_fails_the_session(kind: str) -> None:
    gone = FakeTableService()
    gone.close()
    with pytest.raises(PySparkException):
        connect(gone, kind)


@pytest.mark.parametrize("kind", KINDS)
def test_a_native_listing_that_leaves_out_a_namespace_warns_once(
    service: FakeTableService, kind: str
) -> None:
    service.refuse("ListTables", "other")
    settings = {**catalog_settings(service, kind, "c"), INFORMATION_SCHEMA: "true"}
    native = PyReparkSession.native(config=settings)
    listings = (
        "SHOW TABLES",
        "SELECT table_catalog, table_schema, table_name FROM information_schema.tables",
    )

    def listed(query: str) -> tuple[list[str], list[tuple[str, str]]]:
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            table = pa.table(native.sql(query)).to_pylist()
        names = sorted(
            (row["table_schema"], row["table_name"])
            for row in table
            if row["table_catalog"] == "c" and row["table_schema"] != "information_schema"
        )
        return notes(caught, "could not be listed"), names

    assert listed(listings[0]) == (
        [
            "The tables of namespace `other` in catalog `c` could not be listed, so a listing "
            f"of tables shows only those this session has named: {LISTING}"
        ],
        [("own", "t")],
    )
    assert listed(listings[1]) == ([], [("own", "t")])
    assert pa.table(native.sql("SELECT id FROM c.other.t ORDER BY id")).num_rows == 2
    assert listed(listings[0]) == ([], [("other", "t"), ("own", "t")])
