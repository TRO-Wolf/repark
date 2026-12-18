from __future__ import annotations

import json
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from repark.spark import SparkSession as ReparkSession

CARD = "DML-CORRELATED-NOT-IN-NULL-KEY-1"
EOA1_CARD = "EXISTS-OVER-AGGREGATE-1"
UPDATE_REFUSAL = "UPDATE with a subquery in its WHERE clause is refused"
NULL_SET = "SELECT q.k FROM u AS q WHERE q.y > t.v"
EMPTY_FOR_NULL = "SELECT q.k FROM s AS q WHERE q.k = t.k AND q.y > 20"
MODES = ["copy-on-write", "merge-on-read"]
ANSI = ["true", "false"]

SPARK_READS = {
    "null_key_empty_set": (f"SELECT id FROM t WHERE k NOT IN ({EMPTY_FOR_NULL})", [1, 3, 4, 6]),
    "null_key_non_empty_set": (
        "SELECT id FROM t WHERE k NOT IN (SELECT q.k FROM s AS q WHERE q.y > t.v)",
        [1, 4, 6],
    ),
    "null_in_the_set": (f"SELECT id FROM t WHERE k NOT IN ({NULL_SET})", [5, 6]),
    "two_correlations": (
        "SELECT id FROM t WHERE k NOT IN "
        "(SELECT q.k FROM u AS q WHERE q.y > t.v AND q.y < t.v + 80)",
        [5, 6],
    ),
    "not_of_in": (
        "SELECT id FROM hc.ns.t WHERE NOT (k IN "
        "(SELECT q.k FROM hc.ns.u AS q WHERE q.y > hc.ns.t.v))",
        [5, 6],
    ),
    "derived_table": (
        f"SELECT * FROM (SELECT id FROM t WHERE k NOT IN ({NULL_SET})) AS d",
        [5, 6],
    ),
    "cte": (f"WITH c AS (SELECT id FROM t WHERE k NOT IN ({NULL_SET})) SELECT * FROM c", [5, 6]),
    "expression_key": (
        "SELECT id FROM t WHERE k + 1 NOT IN (SELECT q.k + 1 FROM u AS q WHERE q.y > t.v)",
        [5, 6],
    ),
    "int_against_bigint": (
        "SELECT id FROM t WHERE k NOT IN (SELECT q.k FROM t3 AS q WHERE q.y > t.v)",
        [5, 6],
    ),
    "int_against_decimal": (
        "SELECT id FROM t WHERE k NOT IN (SELECT q.k FROM src AS q WHERE q.y > t.v)",
        [4, 5, 6],
    ),
    "decimal_against_decimal": (
        "SELECT id FROM tgt WHERE k NOT IN (SELECT q.k FROM src AS q WHERE q.y > tgt.v)",
        [4],
    ),
    "string_key": (
        "SELECT id FROM t WHERE CAST(k AS STRING) NOT IN "
        "(SELECT CAST(q.k AS STRING) FROM u AS q WHERE q.y > t.v)",
        [5, 6],
    ),
    "beside_an_ungrouped_exists": (
        f"SELECT id FROM t WHERE k NOT IN ({NULL_SET}) "
        "AND EXISTS (SELECT count(*) FROM s WHERE s.k = t.k)",
        [5, 6],
    ),
    "after_another_conjunct": (
        f"SELECT id FROM t WHERE v > 15 AND k NOT IN ({NULL_SET})",
        [5, 6],
    ),
    "uncorrelated_null_in_the_set": (
        "SELECT id FROM t WHERE k NOT IN (SELECT q.k FROM u AS q)",
        [],
    ),
    "uncorrelated": ("SELECT id FROM t WHERE k NOT IN (SELECT q.k FROM s AS q)", [4, 6]),
}
REFUSED_READS = {
    "key_holds_a_subquery": (
        "SELECT id FROM t WHERE (SELECT max(y) FROM s) NOT IN "
        "(SELECT q.y FROM u AS q WHERE q.k = t.k)",
        CARD,
    ),
    "over_a_correlated_aggregate": (
        "SELECT id FROM t WHERE k NOT IN (SELECT max(q.k) FROM u AS q WHERE q.y > t.v)",
        EOA1_CARD,
    ),
}
SPARK_WRITES = {
    "delete_null_in_the_set": (
        f"DELETE FROM t WHERE k NOT IN ({NULL_SET})",
        "t",
        [(1, 1, 10), (2, 2, 20), (3, None, 30), (4, 4, 40)],
    ),
    "delete_null_key_empty_set": (
        f"DELETE FROM t WHERE k NOT IN ({EMPTY_FOR_NULL})",
        "t",
        [(2, 2, 20), (5, 5, 50)],
    ),
    "insert": (
        f"INSERT INTO t2 SELECT id, k FROM t WHERE k NOT IN ({NULL_SET})",
        "t2",
        [(4, 0), (5, 5), (6, -1), (99, 99)],
    ),
    "insert_overwrite": (
        f"INSERT OVERWRITE t2 SELECT id, k FROM t WHERE k NOT IN ({NULL_SET})",
        "t2",
        [(5, 5), (6, -1)],
    ),
    "merge_source": (
        f"MERGE INTO t2 USING (SELECT id, k FROM t WHERE k NOT IN ({NULL_SET})) AS src "
        "ON t2.id = src.id WHEN MATCHED THEN UPDATE SET k = src.k WHEN NOT MATCHED THEN INSERT *",
        "t2",
        [(4, 0), (5, 5), (6, -1), (99, 99)],
    ),
    "ctas": (
        f"CREATE TABLE t4 USING iceberg AS SELECT id FROM t WHERE k NOT IN ({NULL_SET})",
        "t4",
        [(5,), (6,)],
    ),
}


@pytest.fixture
def warehouse(tmp_path: Path) -> Path:
    return tmp_path / "wh"


@pytest.fixture
def session(warehouse: Path) -> Iterator[Any]:
    spark = (
        ReparkSession.builder.appName("correlated-not-in-null-key")
        .config("spark.sql.catalog.hc", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.hc.type", "hadoop")
        .config("spark.sql.catalog.hc.warehouse", str(warehouse))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.ansi.enabled", "true")
        .getOrCreate()
    )
    spark.sql("CREATE NAMESPACE IF NOT EXISTS hc.ns").collect()
    spark.sql("USE hc.ns").collect()
    yield spark
    spark.stop()


def seed(spark: Any, mode: str) -> None:
    modes = (
        "TBLPROPERTIES ('format-version' = '2', "
        f"'write.delete.mode' = '{mode}', 'write.update.mode' = '{mode}', "
        f"'write.merge.mode' = '{mode}')"
    )
    for statement in (
        f"CREATE TABLE t (id INT, k INT, v INT) USING iceberg {modes}",
        "INSERT INTO t VALUES (1, 1, 10), (2, 2, 20), (3, NULL, 30), (4, 4, 40), (5, 5, 50), "
        "(6, -1, 60)",
        "CREATE TABLE s (k INT, y INT) USING iceberg",
        "INSERT INTO s VALUES (1, 10), (2, 25), (5, 60)",
        "CREATE TABLE u (k INT, y INT) USING iceberg",
        "INSERT INTO u VALUES (1, 15), (NULL, 35), (4, 100)",
        f"CREATE TABLE t2 (id INT, k INT) USING iceberg {modes}",
        "INSERT INTO t2 VALUES (99, 99), (4, 0)",
        "CREATE TABLE t3 (k BIGINT, y INT) USING iceberg",
        "INSERT INTO t3 VALUES (1, 15), (NULL, 35), (4, 100)",
        "CREATE TABLE src (k DECIMAL(10,2), y INT) USING iceberg",
        "INSERT INTO src VALUES (1.00, 15), (NULL, 35), (4.50, 100)",
        "CREATE TABLE tgt (id INT, k DECIMAL(5,1), v INT) USING iceberg",
        "INSERT INTO tgt VALUES (1, 1.0, 10), (2, 4.5, 20), (3, NULL, 30), (4, 2.0, 110)",
    ):
        spark.sql(statement).collect()


def ordered(rows: list[Any]) -> list[tuple[Any, ...]]:
    return sorted((tuple(row) for row in rows), key=lambda row: tuple((v is None, v) for v in row))


def table_rows(spark: Any, name: str) -> list[tuple[Any, ...]]:
    return ordered(spark.sql(f"SELECT * FROM hc.ns.{name}").collect())


def metadata_state(warehouse: Path, name: str) -> tuple[str, Any] | None:
    folder = warehouse / "ns" / name / "metadata"
    hint = folder / "version-hint.text"
    if not hint.exists():
        return None
    location = folder / f"v{hint.read_text().strip()}.metadata.json"
    current = json.loads(location.read_text()).get("current-snapshot-id")
    return location.name, current


@pytest.mark.parametrize("ansi", ANSI)
@pytest.mark.parametrize("key", sorted(SPARK_READS))
def test_a_correlated_not_in_reads_sparks_rows(session: Any, key: str, ansi: str) -> None:
    sql, spark_ids = SPARK_READS[key]
    seed(session, "copy-on-write")
    session.conf.set("spark.sql.ansi.enabled", ansi)
    assert sorted(row[0] for row in session.sql(sql).collect()) == spark_ids


def test_a_correlated_not_in_in_a_having_reads_sparks_null_key(session: Any) -> None:
    seed(session, "copy-on-write")
    sql = "SELECT k FROM t GROUP BY k HAVING k NOT IN (SELECT q.k FROM u AS q WHERE q.y > t.k)"
    assert [tuple(row) for row in session.sql(sql).collect()] == [(None,)]


def test_a_temp_view_over_the_shape_reads_sparks_rows(session: Any) -> None:
    seed(session, "copy-on-write")
    session.sql(
        f"CREATE OR REPLACE TEMPORARY VIEW v4 AS SELECT id FROM t WHERE k NOT IN ({NULL_SET})"
    ).collect()
    assert sorted(row[0] for row in session.sql("SELECT * FROM v4").collect()) == [5, 6]


@pytest.mark.parametrize("key", sorted(REFUSED_READS))
def test_a_correlated_not_in_with_no_measured_rewrite_is_refused(session: Any, key: str) -> None:
    sql, refusal = REFUSED_READS[key]
    seed(session, "copy-on-write")
    with pytest.raises(Exception, match=refusal):
        session.sql(sql).collect()


@pytest.mark.parametrize("ansi", ANSI)
@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("key", sorted(SPARK_WRITES))
def test_a_write_over_the_shape_stores_sparks_rows(
    session: Any, key: str, mode: str, ansi: str
) -> None:
    sql, target, spark_rows = SPARK_WRITES[key]
    seed(session, mode)
    session.conf.set("spark.sql.ansi.enabled", ansi)
    session.sql(sql).collect()
    assert table_rows(session, target) == spark_rows


def test_a_dataframe_writer_over_the_shape_stores_sparks_rows(session: Any) -> None:
    seed(session, "copy-on-write")
    session.sql(f"SELECT id, k FROM t WHERE k NOT IN ({NULL_SET})").writeTo("hc.ns.t2").append()
    assert table_rows(session, "t2") == [(4, 0), (5, 5), (6, -1), (99, 99)]


@pytest.mark.parametrize("mode", MODES)
def test_an_update_over_the_shape_stays_refused_and_changes_nothing(
    session: Any, warehouse: Path, mode: str
) -> None:
    seed(session, mode)
    rows_before = table_rows(session, "t")
    state_before = metadata_state(warehouse, "t")
    assert state_before is not None
    with pytest.raises(Exception, match=UPDATE_REFUSAL):
        session.sql(f"UPDATE t SET v = 0 WHERE k NOT IN ({NULL_SET})").collect()
    assert table_rows(session, "t") == rows_before
    assert metadata_state(warehouse, "t") == state_before


def test_the_native_door_reads_and_writes_sparks_rows(tmp_path: Path) -> None:
    import repark
    from repark._native import PyReparkSession

    root = tmp_path / "native"
    root.mkdir()
    conf = {
        "spark.sql.ansi.enabled": "true",
        "spark.sql.session.timeZone": "UTC",
        "spark.sql.catalog.hc.type": "hadoop",
        "spark.sql.catalog.hc.warehouse": str(root),
    }
    native = PyReparkSession.native(config=conf)
    native.register_late_catalogs(conf)
    native.create_namespace("hc", "ns", str(root / "ns"))
    previous = getattr(repark, "_ANSI_NATIVE", None)
    repark._ANSI_NATIVE = native
    shape = "SELECT q.k FROM hc.ns.u AS q WHERE q.y > hc.ns.t.v"
    try:
        for statement in (
            "CREATE TABLE hc.ns.t (id INT, k INT, v INT)",
            "INSERT INTO hc.ns.t VALUES (1, 1, 10), (2, 2, 20), (3, NULL, 30), (4, 4, 40), "
            "(5, 5, 50), (6, -1, 60)",
            "CREATE TABLE hc.ns.u (k INT, y INT)",
            "INSERT INTO hc.ns.u VALUES (1, 15), (NULL, 35), (4, 100)",
            "CREATE TABLE hc.ns.t2 (id INT)",
        ):
            repark.sql(statement).collect()
        read = f"SELECT id FROM hc.ns.t WHERE k NOT IN ({shape})"
        assert sorted(row[0] for row in repark.sql(read).collect()) == [5, 6]
        repark.sql(f"INSERT INTO hc.ns.t2 {read}").collect()
        assert ordered(repark.sql("SELECT * FROM hc.ns.t2").collect()) == [(5,), (6,)]
    finally:
        repark._ANSI_NATIVE = previous
