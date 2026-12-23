from __future__ import annotations

from collections.abc import Callable, Iterator
from typing import Any

import pytest
from _fake_table_service import FakeTableService, catalog_settings

from repark import ReparkSession
from repark.spark.session import _reset_active_session_for_tests

BAD_ROWS = (
    "SELECT CAST(id % 3 AS INT) AS g, CAST(CASE WHEN id = 299999 "
    "THEN CAST(concat('x', CAST(id AS STRING)) AS BIGINT) "
    "ELSE id END AS DECIMAL(38,0)) AS s FROM range(300000)"
)
FAILING_INSERTS: dict[str, Callable[[ReparkSession, str], Any]] = {
    "insert_into": lambda spark, t: spark.sql(f"INSERT INTO {t} SELECT * FROM bad").collect(),
    "insert_by_name": lambda spark, t: spark.sql(
        f"INSERT INTO {t} BY NAME SELECT s, g FROM bad"
    ).collect(),
    "insert_overwrite": lambda spark, t: spark.sql(
        f"INSERT OVERWRITE {t} SELECT * FROM bad"
    ).collect(),
    "write_to_append_options": lambda spark, t: (
        spark.table("bad").writeTo(t).option("snapshot-property.run", "7").append()
    ),
}


@pytest.fixture
def service(monkeypatch: pytest.MonkeyPatch) -> Iterator[FakeTableService]:
    monkeypatch.setenv("AWS_EC2_METADATA_DISABLED", "true")
    monkeypatch.setenv("AWS_REGION", "us-east-1")
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "key")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "secret")
    fake = FakeTableService()
    fake.namespaces = {"ns": {}}
    yield fake
    fake.close()
    assert fake.unknown == []


def connect(service: FakeTableService) -> ReparkSession:
    _reset_active_session_for_tests()
    builder = ReparkSession.builder.appName("test-ice-failed-store-write-1")
    for key, value in catalog_settings(service, "s3tables", "c").items():
        builder = builder.config(key, value)
    return builder.config("spark.sql.ansi.enabled", "true").getOrCreate()


def data_objects(service: FakeTableService) -> dict[str, int]:
    with service.lock:
        return {key: len(body) for key, body in service.objects.items() if "/data/" in key}


@pytest.mark.parametrize("door", FAILING_INSERTS)
def test_an_insert_whose_last_row_fails_leaves_no_object(
    service: FakeTableService, door: str
) -> None:
    session = connect(service)
    table = "c.ns.t"
    session.sql(
        f"CREATE TABLE {table} (g INT, s DECIMAL(38,0)) USING iceberg PARTITIONED BY (g) "
        "TBLPROPERTIES ('write.target-file-size-bytes'='1')"
    ).collect()
    session.sql(f"INSERT INTO {table} VALUES (1, 0), (7, 0)").collect()
    session.sql(BAD_ROWS).createOrReplaceTempView("bad")
    stored = data_objects(service)
    assert len(stored) == 2
    for _ in range(2):
        with pytest.raises(Exception, match="CAST_INVALID_INPUT"):
            FAILING_INSERTS[door](session, table)
        assert data_objects(service) == stored
    assert sorted((row.g, int(row.s)) for row in session.table(table).collect()) == [(1, 0), (7, 0)]
    assert data_objects(service) == stored
    session.stop()
    _reset_active_session_for_tests()
