from __future__ import annotations

import json
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from repark.spark import SparkSession as ReparkSession

CARD = "SUBQUERY-SOURCE-COLUMN-CASE-1"
UPDATE_REFUSAL = "UPDATE with a subquery in its WHERE clause is refused"
AMBIGUOUS = "AMBIGUOUS_REFERENCE"
MODES = ["copy-on-write", "merge-on-read"]
ANSI = ["true", "false"]
EXISTS_K2 = "SELECT k FROM t WHERE EXISTS (SELECT 1 FROM u WHERE K = 2)"

SPARK_READS = {
    "exists": (EXISTS_K2, [(1,), (2,), (3,)]),
    "exists_k5": ("SELECT k FROM t WHERE EXISTS (SELECT 1 FROM u WHERE K = 5)", [(1,), (2,), (3,)]),
    "exists_no_match": ("SELECT k FROM t WHERE EXISTS (SELECT 1 FROM u WHERE K = 7)", []),
    "not_exists": ("SELECT k FROM t WHERE NOT EXISTS (SELECT 1 FROM u WHERE K = 2)", []),
    "in": ("SELECT k FROM t WHERE k IN (SELECT 3 FROM u WHERE K = 5)", [(3,)]),
    "not_in": ("SELECT k FROM t WHERE k NOT IN (SELECT 3 FROM u WHERE K = 5)", [(1,), (2,)]),
    "scalar": (
        "SELECT k, (SELECT max(`X`) FROM u WHERE K = 2) AS m FROM t",
        [(1, 20), (2, 20), (3, 20)],
    ),
    "correlated_beside_a_qualified_outer_name": (
        "SELECT k FROM t WHERE EXISTS (SELECT 1 FROM u WHERE K = t.k)",
        [(2,)],
    ),
    "correlated_beside_an_outer_alias": (
        "SELECT o.k FROM t AS o WHERE EXISTS (SELECT 1 FROM u WHERE K = o.k)",
        [(2,)],
    ),
    "lower_case_name": (
        "SELECT k FROM t WHERE EXISTS (SELECT 1 FROM u WHERE k = 5)",
        [(1,), (2,), (3,)],
    ),
    "quoted_lower_case_name": (
        "SELECT k FROM t WHERE EXISTS (SELECT 1 FROM u WHERE `k` = 5)",
        [(1,), (2,), (3,)],
    ),
    "upper_case_outer_column": (
        "SELECT `K` FROM u WHERE EXISTS (SELECT 1 FROM t WHERE `K` = 2)",
        [(2,), (5,)],
    ),
    "cte": (
        "WITH q AS (SELECT k FROM t WHERE EXISTS (SELECT 1 FROM u WHERE K = 2)) SELECT * FROM q",
        [(1,), (2,), (3,)],
    ),
    "cte_source": (
        "WITH c AS (SELECT * FROM u) SELECT k FROM t WHERE EXISTS (SELECT 1 FROM c WHERE K = 5)",
        [(1,), (2,), (3,)],
    ),
    "derived_source": (
        "SELECT k FROM t WHERE EXISTS (SELECT 1 FROM (SELECT * FROM u) d WHERE K = 5)",
        [(1,), (2,), (3,)],
    ),
    "having": (
        "SELECT k, count(*) AS n FROM t GROUP BY k HAVING EXISTS (SELECT 1 FROM u WHERE K = 5)",
        [(1, 1), (2, 1), (3, 1)],
    ),
}
CONTROL_READS = {
    "quoted_upper_case_name": (
        "SELECT k FROM t WHERE EXISTS (SELECT 1 FROM u WHERE `K` = 2)",
        [(1,), (2,), (3,)],
    ),
    "qualified_inner_name": (
        "SELECT k FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.K = 2)",
        [(1,), (2,), (3,)],
    ),
    "qualified_outer_name_only": (
        "SELECT k FROM t WHERE EXISTS (SELECT 1 FROM u WHERE `X` = t.k * 10)",
        [(2,)],
    ),
    "outer_alias_name_only": (
        "SELECT o.k FROM t AS o WHERE EXISTS (SELECT 1 FROM u WHERE `X` = o.k * 10)",
        [(2,)],
    ),
    "no_twin_in_the_subquery": (
        "SELECT k FROM t WHERE EXISTS (SELECT 1 FROM s WHERE x = 2 AND K = 2)",
        [(2,)],
    ),
    "upper_case_outer_query": (
        "SELECT X FROM u WHERE EXISTS (SELECT 1 FROM t WHERE k = 2)",
        [(20,), (50,)],
    ),
    "no_subquery_upper_case": ("SELECT K, X FROM u WHERE K = 2", [(2, 20)]),
    "no_subquery_lower_case": ("SELECT k, v FROM t WHERE k > 1", [(2, 2), (3, 3)]),
    "join": ("SELECT t.k, u.X FROM t JOIN u ON t.k = u.K", [(2, 20)]),
}
CASE_SENSITIVE_READS = {
    "upper_case_name": (
        "SELECT k FROM t WHERE EXISTS (SELECT 1 FROM u WHERE K = 5)",
        [(1,), (2,), (3,)],
    ),
    "lower_case_name_binds_the_outer_table": (
        "SELECT k FROM t WHERE EXISTS (SELECT 1 FROM u WHERE k = 2)",
        [(2,)],
    ),
}
SPARK_WRITES = {
    "insert": (
        "INSERT INTO t2 SELECT k FROM t WHERE EXISTS (SELECT 1 FROM u WHERE K = 5)",
        "t2",
        [(1,), (2,), (3,), (9,)],
    ),
    "insert_overwrite": (
        f"INSERT OVERWRITE t2 {EXISTS_K2}",
        "t2",
        [(1,), (2,), (3,)],
    ),
    "insert_overwrite_not_exists": (
        "INSERT OVERWRITE t2 SELECT k FROM t WHERE NOT EXISTS (SELECT 1 FROM u WHERE K = 5)",
        "t2",
        [],
    ),
    "merge_source": (
        f"MERGE INTO t2 USING ({EXISTS_K2}) AS src ON t2.k = src.k WHEN NOT MATCHED THEN INSERT *",
        "t2",
        [(1,), (2,), (3,), (9,)],
    ),
    "merge_source_matched": (
        "MERGE INTO t2 USING (SELECT k + 6 AS k FROM t WHERE EXISTS "
        "(SELECT 1 FROM u WHERE K = 5)) AS src ON t2.k = src.k "
        "WHEN MATCHED THEN UPDATE SET k = 0 WHEN NOT MATCHED THEN INSERT *",
        "t2",
        [(0,), (7,), (8,)],
    ),
    "ctas": (
        f"CREATE TABLE t3 USING iceberg AS {EXISTS_K2}",
        "t3",
        [(1,), (2,), (3,)],
    ),
    "ctas_in": (
        "CREATE TABLE t3 USING iceberg AS SELECT k FROM t WHERE k IN (SELECT 3 FROM u WHERE K = 5)",
        "t3",
        [(3,)],
    ),
    "delete_qualified_outer_name_only": (
        "DELETE FROM t WHERE EXISTS (SELECT 1 FROM u WHERE `X` = t.k * 10)",
        "t",
        [(1, 1), (3, 3)],
    ),
    "delete_quoted_upper_case_name": (
        "DELETE FROM t WHERE EXISTS (SELECT 1 FROM u WHERE `K` = 5)",
        "t",
        [],
    ),
}
REFUSED_DELETES = {
    "upper_case_name": "DELETE FROM t WHERE EXISTS (SELECT 1 FROM u WHERE K = 2)",
    "upper_case_name_k5": "DELETE FROM t WHERE EXISTS (SELECT 1 FROM u WHERE K = 5)",
    "not_exists": "DELETE FROM t WHERE NOT EXISTS (SELECT 1 FROM u WHERE K = 2)",
    "lower_case_name": "DELETE FROM t WHERE EXISTS (SELECT 1 FROM u WHERE k = 5)",
}


@pytest.fixture
def warehouse(tmp_path: Path) -> Path:
    return tmp_path / "wh"


@pytest.fixture
def session(warehouse: Path) -> Iterator[Any]:
    spark = (
        ReparkSession.builder.appName("subquery-source-column-case")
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
    spark.conf.set("spark.sql.caseSensitive", "false")
    spark.stop()


def seed(spark: Any, mode: str) -> None:
    modes = (
        "TBLPROPERTIES ('format-version' = '2', "
        f"'write.delete.mode' = '{mode}', 'write.update.mode' = '{mode}', "
        f"'write.merge.mode' = '{mode}')"
    )
    for statement in (
        f"CREATE TABLE t (k INT, v INT) USING iceberg {modes}",
        "INSERT INTO t VALUES (1, 1), (2, 2), (3, 3)",
        "CREATE TABLE u (K INT, X INT) USING iceberg",
        "INSERT INTO u VALUES (2, 20), (5, 50)",
        "CREATE TABLE s (x INT) USING iceberg",
        "INSERT INTO s VALUES (2)",
        f"CREATE TABLE t2 (k INT) USING iceberg {modes}",
        "INSERT INTO t2 VALUES (9)",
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
def test_an_upper_case_subquery_column_reads_sparks_rows(session: Any, key: str, ansi: str) -> None:
    sql, spark_rows = SPARK_READS[key]
    seed(session, "copy-on-write")
    session.conf.set("spark.sql.ansi.enabled", ansi)
    assert ordered(session.sql(sql).collect()) == spark_rows


@pytest.mark.parametrize("key", sorted(CONTROL_READS))
def test_a_read_with_no_captured_name_reads_sparks_rows(session: Any, key: str) -> None:
    sql, spark_rows = CONTROL_READS[key]
    seed(session, "copy-on-write")
    assert ordered(session.sql(sql).collect()) == spark_rows


@pytest.mark.parametrize("key", sorted(CASE_SENSITIVE_READS))
def test_a_case_sensitive_session_reads_sparks_rows(session: Any, key: str) -> None:
    sql, spark_rows = CASE_SENSITIVE_READS[key]
    seed(session, "copy-on-write")
    session.conf.set("spark.sql.caseSensitive", "true")
    assert ordered(session.sql(sql).collect()) == spark_rows


def test_a_temp_view_over_the_shape_reads_sparks_rows(session: Any) -> None:
    seed(session, "copy-on-write")
    session.sql(f"CREATE OR REPLACE TEMPORARY VIEW v2 AS {EXISTS_K2}").collect()
    assert ordered(session.sql("SELECT * FROM v2").collect()) == [(1,), (2,), (3,)]


def test_a_subquery_over_a_temp_view_reads_sparks_rows(session: Any) -> None:
    seed(session, "copy-on-write")
    session.sql("CREATE OR REPLACE TEMPORARY VIEW uv AS SELECT * FROM u").collect()
    sql = "SELECT k FROM t WHERE EXISTS (SELECT 1 FROM uv WHERE K = 5)"
    assert ordered(session.sql(sql).collect()) == [(1,), (2,), (3,)]


def test_a_subquery_table_with_both_spellings_is_ambiguous_as_in_spark(session: Any) -> None:
    seed(session, "copy-on-write")
    session.conf.set("spark.sql.caseSensitive", "true")
    session.sql("CREATE TABLE w (k INT, K INT) USING iceberg").collect()
    session.sql("INSERT INTO w VALUES (7, 2)").collect()
    session.conf.set("spark.sql.caseSensitive", "false")
    for sql in (
        "SELECT k FROM t WHERE EXISTS (SELECT 1 FROM w WHERE K = 2)",
        "SELECT k FROM t WHERE EXISTS (SELECT 1 FROM w WHERE `K` = 2)",
    ):
        with pytest.raises(Exception, match=AMBIGUOUS):
            session.sql(sql).collect()


@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("key", sorted(SPARK_WRITES))
def test_a_write_over_the_shape_stores_sparks_rows(session: Any, key: str, mode: str) -> None:
    sql, target, spark_rows = SPARK_WRITES[key]
    seed(session, mode)
    session.sql(sql).collect()
    assert table_rows(session, target) == spark_rows


def test_a_case_sensitive_insert_stores_sparks_rows(session: Any) -> None:
    seed(session, "copy-on-write")
    session.conf.set("spark.sql.caseSensitive", "true")
    session.sql(
        "INSERT INTO t2 SELECT k FROM t WHERE EXISTS (SELECT 1 FROM u WHERE K = 5)"
    ).collect()
    assert table_rows(session, "t2") == [(1,), (2,), (3,), (9,)]


def test_a_dataframe_writer_over_the_shape_stores_sparks_rows(session: Any) -> None:
    seed(session, "copy-on-write")
    session.sql(EXISTS_K2).writeTo("hc.ns.t2").append()
    assert table_rows(session, "t2") == [(1,), (2,), (3,), (9,)]


def test_a_merge_source_with_a_scalar_subquery_stores_sparks_rows(session: Any) -> None:
    seed(session, "copy-on-write")
    session.sql(
        "MERGE INTO t2 USING (SELECT k, (SELECT max(`X`) FROM u WHERE K = 2) AS m FROM t) AS src "
        "ON t2.k = src.m WHEN NOT MATCHED THEN INSERT (k) VALUES (src.m)"
    ).collect()
    assert table_rows(session, "t2") == [(9,), (20,), (20,), (20,)]


@pytest.mark.parametrize("case_sensitive", ["false", "true"])
@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("key", sorted(REFUSED_DELETES))
def test_a_delete_over_the_shape_is_refused_and_changes_nothing(
    session: Any, warehouse: Path, key: str, mode: str, case_sensitive: str
) -> None:
    seed(session, mode)
    session.conf.set("spark.sql.caseSensitive", case_sensitive)
    rows_before = table_rows(session, "t")
    state_before = metadata_state(warehouse, "t")
    assert state_before is not None
    with pytest.raises(Exception, match=CARD):
        session.sql(REFUSED_DELETES[key]).collect()
    assert table_rows(session, "t") == rows_before
    assert metadata_state(warehouse, "t") == state_before


@pytest.mark.parametrize("mode", MODES)
def test_a_case_sensitive_merge_source_is_refused_and_changes_nothing(
    session: Any, warehouse: Path, mode: str
) -> None:
    seed(session, mode)
    session.conf.set("spark.sql.caseSensitive", "true")
    rows_before = table_rows(session, "t2")
    state_before = metadata_state(warehouse, "t2")
    assert state_before is not None
    with pytest.raises(Exception, match=CARD):
        session.sql(
            f"MERGE INTO t2 USING ({EXISTS_K2}) AS src ON t2.k = src.k "
            "WHEN NOT MATCHED THEN INSERT *"
        ).collect()
    assert table_rows(session, "t2") == rows_before
    assert metadata_state(warehouse, "t2") == state_before


@pytest.mark.parametrize("mode", MODES)
def test_an_update_over_the_shape_stays_refused_and_changes_nothing(
    session: Any, warehouse: Path, mode: str
) -> None:
    seed(session, mode)
    rows_before = table_rows(session, "t")
    state_before = metadata_state(warehouse, "t")
    assert state_before is not None
    with pytest.raises(Exception, match=UPDATE_REFUSAL):
        session.sql("UPDATE t SET v = 0 WHERE EXISTS (SELECT 1 FROM u WHERE K = 2)").collect()
    assert table_rows(session, "t") == rows_before
    assert metadata_state(warehouse, "t") == state_before


def test_the_native_door_refuses_the_shape_and_reads_the_controls(tmp_path: Path) -> None:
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
    try:
        for statement in (
            "CREATE TABLE hc.ns.t (k INT, v INT)",
            "INSERT INTO hc.ns.t VALUES (1, 1), (2, 2), (3, 3)",
            "CREATE TABLE hc.ns.u (`K` INT, `X` INT)",
            "INSERT INTO hc.ns.u VALUES (2, 20), (5, 50)",
        ):
            repark.sql(statement).collect()
        for sql in (
            "SELECT k FROM hc.ns.t WHERE EXISTS (SELECT 1 FROM hc.ns.u WHERE K = 2)",
            "SELECT k FROM hc.ns.t WHERE k IN (SELECT 3 FROM hc.ns.u WHERE K = 5)",
        ):
            with pytest.raises(Exception, match=CARD):
                repark.sql(sql).collect()
        quoted = "SELECT k FROM hc.ns.t WHERE EXISTS (SELECT 1 FROM hc.ns.u WHERE `K` = 2)"
        assert ordered(repark.sql(quoted).collect()) == [(1,), (2,), (3,)]
        assert ordered(repark.sql("SELECT k FROM hc.ns.t WHERE k > 1").collect()) == [(2,), (3,)]
    finally:
        repark._ANSI_NATIVE = previous
