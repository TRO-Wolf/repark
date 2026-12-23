from __future__ import annotations

from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import _stand_in
import pyarrow as pa
import pytest
from _fake_table_service import ARN
from _opened_stand_in import stand_in

from repark import ReparkSession
from repark._native import PyReparkSession
from repark.errors import PySparkException
from repark.spark.session import _reset_active_session_for_tests
from repark_parity.icematrix.services import OFFLINE, offline

DUMP_MARKS = ("raw: Response", "ServiceError", "ErrorMetadata", "aws sdk error", "SdkBody")
NAME_REFUSED = "BadRequestException: The specified table name is not valid."
NO_WAREHOUSE = "Cannot derive default warehouse location, warehouse path must not be null or empty"


def refusal(action: Callable[[], Any]) -> str:
    with pytest.raises(PySparkException) as refused:
        action()
    return str(refused.value)


def one_line(message: str, *parts: str) -> None:
    assert len(message.splitlines()) == 1, message
    assert [mark for mark in DUMP_MARKS if mark in message] == [], message
    for part in parts:
        assert part in message, message


def test_a_name_the_service_refuses_is_refused_in_one_line(tmp_path: Path) -> None:
    with stand_in(tmp_path, "s3tables") as (session, service):
        place = f"in the catalog `sc` at table bucket `{ARN}`"
        statements = {
            "ns.CaseName": "CREATE TABLE sc.ns.CaseName (id INT) USING iceberg",
            "ns.t-x": "CREATE TABLE sc.ns.`t-x` (id INT) USING iceberg",
            "ns.c-x": "CREATE TABLE sc.ns.`c-x` USING iceberg AS SELECT 1 AS id",
            "ns.r-x": "CREATE OR REPLACE TABLE sc.ns.`r-x` USING iceberg AS SELECT 1 AS id",
        }
        for name, text in statements.items():
            message = refusal(lambda text=text: session.sql(text).collect())
            one_line(message, f"Cannot create table `{name}` {place}: {NAME_REFUSED}")
        frame = session.createDataFrame([(1,)], "id INT")
        for name, write in {
            "ns.w-x": lambda: frame.writeTo("sc.ns.`w-x`").create(),
            "ns.s-x": lambda: frame.write.saveAsTable("sc.ns.`s-x`"),
        }.items():
            one_line(refusal(write), f"Cannot create table `{name}` {place}: {NAME_REFUSED}")
        namespace = refusal(lambda: session.sql("CREATE NAMESPACE sc.`Bad-Ns`").collect())
        one_line(
            namespace,
            f"Cannot create namespace `Bad-Ns` {place}",
            "BadRequestException: The specified namespace name is not valid.",
        )
        assert sorted(service.namespaces["ns"]) == []
        session.sql("CREATE TABLE sc.ns.ok (id INT) USING iceberg").collect()
        renamed = refusal(lambda: session.sql("ALTER TABLE sc.ns.ok RENAME TO ns.`ok-r`").collect())
        one_line(renamed, f"Cannot rename table `ns.ok` to `ns.ok-r` {place}: {NAME_REFUSED}")
        assert sorted(service.namespaces["ns"]) == ["ok"]


def test_a_moved_location_the_service_refuses_is_refused_in_one_line(tmp_path: Path) -> None:
    with stand_in(tmp_path, "s3tables") as (session, _):
        session.sql("CREATE TABLE sc.ns.t (id INT) USING iceberg").collect()
        moved = f"ALTER TABLE sc.ns.t SET LOCATION 's3://{_stand_in.BUCKET}/elsewhere/t'"
        one_line(
            refusal(lambda: session.sql(moved).collect()),
            "Cannot commit to table `ns.t` in the catalog `sc` at table bucket",
            "BadRequestException: The specified metadata location is not valid.",
        )


@contextmanager
def glue_without_a_warehouse(root: Path) -> Iterator[tuple[ReparkSession, _stand_in.StandIn]]:
    service = _stand_in.StandIn(root)
    try:
        with offline(service):
            builder = ReparkSession.builder.appName("glue-without-a-warehouse")
            for key, value in {
                "spark.hadoop.fs.s3a.endpoint": service.url,
                "spark.hadoop.fs.s3a.path.style.access": "true",
                "spark.hadoop.fs.s3a.access.key": OFFLINE["AWS_ACCESS_KEY_ID"],
                "spark.hadoop.fs.s3a.secret.key": OFFLINE["AWS_SECRET_ACCESS_KEY"],
            }.items():
                builder = builder.config(key, value)
            for name in ("sc", "hc"):
                for key, value in _stand_in.catalog_settings(service, "glue", name).items():
                    if not (name == "sc" and key.endswith(".warehouse")):
                        builder = builder.config(key, value)
            yield builder.getOrCreate(), service
        assert service.unknown == []
    finally:
        _reset_active_session_for_tests()
        service.close()


def test_a_glue_catalog_without_a_warehouse_answers_as_iceberg_does(tmp_path: Path) -> None:
    with glue_without_a_warehouse(tmp_path) as (session, service):
        bucket = f"s3://{_stand_in.BUCKET}"

        def run(*statements: str) -> None:
            for statement in statements:
                session.sql(statement).collect()

        def ids(table: str) -> list[int]:
            return sorted(row[0] for row in session.sql(f"SELECT id FROM {table}").collect())

        run(
            f"CREATE NAMESPACE hc.ns LOCATION '{bucket}/ns'",
            "CREATE TABLE hc.ns.t (id INT) USING iceberg",
            "INSERT INTO hc.ns.t VALUES (1)",
        )
        assert ids("sc.ns.t") == [1]
        run("INSERT INTO sc.ns.t VALUES (2)")
        assert ids("hc.ns.t") == [1, 2]
        run(
            f"CREATE NAMESPACE sc.placed LOCATION '{bucket}/placed'",
            "CREATE TABLE sc.placed.t (id INT) USING iceberg",
            "CREATE TABLE sc.placed.c USING iceberg AS SELECT 1 AS id",
        )
        described = session.sql("DESCRIBE TABLE EXTENDED sc.placed.t").collect()
        assert [row[1] for row in described if row[0] == "Location"] == [f"{bucket}/placed/t"]
        assert ids("sc.placed.c") == [1]
        run("CREATE NAMESPACE sc.plain")
        frame = session.createDataFrame([(1,)], "id INT")
        for create in (
            lambda: run("CREATE TABLE sc.plain.t (id INT) USING iceberg"),
            lambda: run("CREATE TABLE sc.plain.c USING iceberg AS SELECT 1 AS id"),
            lambda: frame.writeTo("sc.plain.w").create(),
        ):
            with pytest.raises(Exception, match=NO_WAREHOUSE):
                create()
        settings = _stand_in.catalog_settings(service, "glue", "sc")
        native = PyReparkSession.native(
            config={key: value for key, value in settings.items() if "warehouse" not in key}
        )
        with pytest.raises(Exception, match=NO_WAREHOUSE):
            pa.table(native.sql("CREATE TABLE sc.plain.n (id INT)"))
        assert session.sql("SHOW TABLES IN sc.plain").collect() == []
