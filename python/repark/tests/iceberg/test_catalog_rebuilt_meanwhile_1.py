from __future__ import annotations

import contextlib
import json
from collections.abc import Iterator

import pyarrow as pa
import pytest
from _fake_catalog_writes import RenumberingTableService
from _fake_table_service import catalog_settings

from repark import ReparkSession
from repark._native import PyReparkSession
from repark.spark.session import _reset_active_session_for_tests

KINDS = ("s3tables", "glue")
TARGET = "c.ns.t"
STATEMENTS = {
    "INSERT": f"INSERT INTO {TARGET} VALUES (2, 'mine')",
    "UPDATE": f"UPDATE {TARGET} SET s = 'mine' WHERE id = 1",
    "DELETE": f"DELETE FROM {TARGET} WHERE id = 1",
    "MERGE": (
        f"MERGE INTO {TARGET} d USING (SELECT 1 AS id, 'mine' AS s) u ON d.id = u.id "
        "WHEN MATCHED THEN UPDATE SET s = u.s "
        "WHEN NOT MATCHED THEN INSERT (id, s) VALUES (u.id, u.s)"
    ),
}
UPDATES = {"s3tables": "UpdateTableMetadataLocation", "glue": "UpdateTable"}
HOMES = {"s3tables": "ns/t", "glue": "ns.db/t"}
AFTER_DATA = "after the data files"
AFTER_METADATA = "after the first metadata file"
AS_UPDATE = "as the update arrives"
DROPPED = [(1, "old"), (3, "old")]
WINDOW = (
    "the rebuild lands between the pointer read and the update: the window of one round trip "
    "that staging and Iceberg's Java client have too"
)


def without_aws(patch: pytest.MonkeyPatch) -> None:
    patch.setenv("AWS_EC2_METADATA_DISABLED", "true")
    patch.setenv("AWS_REGION", "us-east-1")
    patch.setenv("AWS_ACCESS_KEY_ID", "key")
    patch.setenv("AWS_SECRET_ACCESS_KEY", "secret")


@pytest.fixture
def service(monkeypatch: pytest.MonkeyPatch) -> Iterator[RenumberingTableService]:
    without_aws(monkeypatch)
    fake = RenumberingTableService()
    fake.namespaces = {"ns": {}}
    yield fake
    _reset_active_session_for_tests()
    fake.close()


def connect(service: RenumberingTableService, kind: str) -> ReparkSession:
    builder = ReparkSession.builder.appName("catalog-rebuilt-meanwhile")
    for key, value in catalog_settings(service, kind, "c").items():
        builder = builder.config(key, value)
    return builder.getOrCreate()


def version(service: RenumberingTableService, kind: str) -> str:
    table = service.namespaces["ns"]["t"]
    return str(table["glueVersion"] if kind == "glue" else table["versionToken"])


def uuid(service: RenumberingTableService) -> str:
    location = str(service.namespaces["ns"]["t"]["metadataLocation"])
    return str(json.loads(service.objects["/" + location.removeprefix("s3://")])["table-uuid"])


def rows(service: RenumberingTableService, kind: str) -> list[tuple[object, ...]]:
    reader = PyReparkSession.native(config=catalog_settings(service, kind, "c"))
    found = pa.table(reader.sql(f"SELECT id, s FROM {TARGET}")).to_pylist()
    return sorted((row["id"], row["s"]) for row in found)


def rebuilt_meanwhile(
    service: RenumberingTableService, kind: str, name: str, moment: str
) -> tuple[list[tuple[object, ...]], str, list[tuple[object, ...]], str]:
    session = connect(service, kind)
    session.sql(f"CREATE TABLE {TARGET} (id INT, s STRING) USING iceberg").collect()
    session.sql(f"INSERT INTO {TARGET} VALUES {DROPPED[0]}, {DROPPED[1]}").collect()
    read = version(service, kind)
    other = PyReparkSession.native(config=catalog_settings(service, kind, "c"))
    written: list[tuple[object, ...]] = []
    rebuilt: list[str] = []

    def rebuild() -> None:
        pa.table(other.sql(f"DROP TABLE {TARGET}"))
        pa.table(other.sql(f"CREATE TABLE {TARGET} (id INT, s STRING)"))
        while version(service, kind) != read and len(written) < 5:
            row = (100 + len(written), "new")
            pa.table(other.sql(f"INSERT INTO {TARGET} VALUES {row}"))
            written.append(row)
        rebuilt.extend([version(service, kind), uuid(service)])

    if moment == AS_UPDATE:
        service.before(UPDATES[kind], "ns", rebuild)
    else:
        directory = "data" if moment == AFTER_DATA else "metadata"
        service.after_writing(f"{HOMES[kind]}/{directory}", "ns", rebuild)
    with contextlib.suppress(Exception):
        session.sql(STATEMENTS[name]).collect()
    assert rebuilt[0] == read
    return written, rebuilt[1], rows(service, kind), uuid(service)


@pytest.mark.parametrize(
    "moment",
    [
        AFTER_DATA,
        AFTER_METADATA,
        pytest.param(AS_UPDATE, marks=pytest.mark.xfail(strict=True, reason=WINDOW)),
    ],
)
@pytest.mark.parametrize("name", list(STATEMENTS))
@pytest.mark.parametrize("kind", KINDS)
def test_a_table_created_again_meanwhile_keeps_its_own_rows(
    service: RenumberingTableService, kind: str, name: str, moment: str
) -> None:
    written, created, stored, now = rebuilt_meanwhile(service, kind, name, moment)
    assert written
    assert set(written) <= set(stored)
    assert not set(DROPPED) & set(stored)
    assert now == created
