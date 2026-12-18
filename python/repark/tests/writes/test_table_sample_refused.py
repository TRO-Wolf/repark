from __future__ import annotations

import json
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from repark import functions
from repark.spark import SparkSession as ReparkSession

REFUSAL = "TABLESAMPLE is refused: RePark does not sample a table or a subquery"
MODES = ["copy-on-write", "merge-on-read"]
T_ROWS = "(3, 1, 30), (1, 1, 10), (5, 2, NULL), (2, 2, 20), (4, 1, 40)"
ANSI = ["true", "false"]

REFUSED_READS = {
    "percent_zero": "SELECT count(*) AS c FROM t TABLESAMPLE (0 PERCENT)",
    "percent_hundred": "SELECT count(*) AS c FROM t TABLESAMPLE (100 PERCENT)",
    "one_row": "SELECT count(*) AS c FROM t TABLESAMPLE (1 ROWS)",
    "rows_at_or_above_count": "SELECT count(*) AS c FROM t TABLESAMPLE (10 ROWS)",
    "bucket_one_of_one": "SELECT count(*) AS c FROM t TABLESAMPLE (BUCKET 1 OUT OF 1)",
    "repeatable": "SELECT count(*) AS c FROM t TABLESAMPLE (0 PERCENT) REPEATABLE (7)",
    "lower_case": "select count(*) as c from t tablesample (0 percent)",
    "rows": "SELECT id FROM t TABLESAMPLE (0 PERCENT)",
    "subquery": "SELECT count(*) AS c FROM (SELECT * FROM t TABLESAMPLE (0 ROWS)) AS sub",
    "cte": "WITH q AS (SELECT * FROM t TABLESAMPLE (0 PERCENT)) SELECT count(*) AS c FROM q",
    "scalar_subquery": (
        "SELECT id FROM t WHERE id > (SELECT count(*) FROM t TABLESAMPLE (0 PERCENT))"
    ),
    "join_alias_after": (
        "SELECT count(*) AS c FROM t TABLESAMPLE (0 PERCENT) AS a JOIN u ON a.id = u.id"
    ),
    "alias_after": "SELECT count(*) AS c FROM t TABLESAMPLE (0 PERCENT) AS a",
}

CONTROLS = {
    "no_sample": ("SELECT count(*) AS c FROM t", [(5,)]),
    "string_literal": (
        "SELECT 'TABLESAMPLE (0 PERCENT)' AS s, count(*) AS c FROM t",
        [("TABLESAMPLE (0 PERCENT)", 5)],
    ),
    "limit_zero": ("SELECT count(*) AS c FROM (SELECT * FROM t LIMIT 0) AS q", [(0,)]),
}

REFUSED_WRITES = {
    "insert": ("INSERT INTO t2 SELECT count(*) FROM t TABLESAMPLE (0 PERCENT)", "t2"),
    "insert_rows": ("INSERT INTO t2 SELECT id FROM t TABLESAMPLE (2 ROWS)", "t2"),
    "overwrite": ("INSERT OVERWRITE t2 SELECT id FROM t TABLESAMPLE (0 ROWS)", "t2"),
    "merge_source": (
        (
            "MERGE INTO t2 USING (SELECT id FROM t TABLESAMPLE (0 PERCENT)) AS src "
            "ON t2.a = src.id WHEN MATCHED THEN DELETE"
        ),
        "t2",
    ),
    "delete_in_subquery": (
        "DELETE FROM t2 WHERE a IN (SELECT id FROM t TABLESAMPLE (0 PERCENT))",
        "t2",
    ),
    "update_in_subquery": (
        "UPDATE t2 SET a = 0 WHERE a IN (SELECT id FROM t TABLESAMPLE (0 PERCENT))",
        "t2",
    ),
}


@pytest.fixture
def warehouse(tmp_path: Path) -> Path:
    return tmp_path / "wh"


@pytest.fixture
def session(warehouse: Path) -> Iterator[Any]:
    spark = (
        ReparkSession.builder.appName("table-sample-refused")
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
    props = (
        " TBLPROPERTIES ('format-version' = '2', "
        f"'write.delete.mode' = '{mode}', 'write.update.mode' = '{mode}', "
        f"'write.merge.mode' = '{mode}')"
    )
    for statement in (
        "CREATE TABLE t (id INT, k INT, v INT) USING iceberg",
        f"INSERT INTO t VALUES {T_ROWS}",
        "CREATE TABLE u (id INT) USING iceberg",
        "INSERT INTO u VALUES (1), (2)",
        f"CREATE TABLE t2 (a INT) USING iceberg{props}",
        "INSERT INTO t2 VALUES (1), (2), (9)",
    ):
        spark.sql(statement).collect()


def ordered(rows: Any) -> list[tuple[Any, ...]]:
    return sorted((tuple(row) for row in rows), key=repr)


def stored(spark: Any, name: str) -> list[tuple[Any, ...]]:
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
@pytest.mark.parametrize("key", sorted(REFUSED_READS))
def test_every_tablesample_read_is_refused(session: Any, key: str, ansi: str) -> None:
    seed(session, "copy-on-write")
    session.conf.set("spark.sql.ansi.enabled", ansi)
    with pytest.raises(Exception, match=REFUSAL):
        session.sql(REFUSED_READS[key]).collect()


@pytest.mark.parametrize("key", sorted(CONTROLS))
def test_a_read_without_the_clause_answers_sparks_rows(session: Any, key: str) -> None:
    sql, spark_rows = CONTROLS[key]
    seed(session, "copy-on-write")
    assert ordered(session.sql(sql).collect()) == ordered(spark_rows)


def test_a_temporary_view_over_tablesample_is_refused(session: Any) -> None:
    seed(session, "copy-on-write")
    with pytest.raises(Exception, match=REFUSAL):
        session.sql(
            "CREATE OR REPLACE TEMPORARY VIEW v9 AS SELECT * FROM t TABLESAMPLE (0 PERCENT)"
        ).collect()
    assert not session.catalog.tableExists("v9")


@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("key", sorted(REFUSED_WRITES))
def test_a_refused_tablesample_write_keeps_rows_snapshot_and_metadata(
    session: Any, warehouse: Path, key: str, mode: str
) -> None:
    sql, target = REFUSED_WRITES[key]
    seed(session, mode)
    rows_before = stored(session, target)
    state_before = metadata_state(warehouse, target)
    assert state_before is not None
    assert state_before[1] is not None
    with pytest.raises(Exception, match=REFUSAL):
        session.sql(sql).collect()
    assert stored(session, target) == rows_before
    assert metadata_state(warehouse, target) == state_before


def test_a_refused_create_table_as_select_leaves_no_table(session: Any, warehouse: Path) -> None:
    seed(session, "copy-on-write")
    with pytest.raises(Exception, match=REFUSAL):
        session.sql(
            "CREATE TABLE t3 USING iceberg AS SELECT * FROM t TABLESAMPLE (0 PERCENT)"
        ).collect()
    assert not session.catalog.tableExists("hc.ns.t3")
    assert metadata_state(warehouse, "t3") is None


def test_a_dataframe_writer_over_a_sampled_query_is_refused_before_the_write(
    session: Any, warehouse: Path
) -> None:
    seed(session, "copy-on-write")
    state_before = metadata_state(warehouse, "t2")
    with pytest.raises(Exception, match=REFUSAL):
        session.sql("SELECT id AS a FROM t TABLESAMPLE (0 PERCENT)").writeTo("hc.ns.t2").append()
    assert stored(session, "t2") == [(1,), (2,), (9,)]
    assert metadata_state(warehouse, "t2") == state_before


@pytest.mark.parametrize(
    "build",
    [
        lambda t: t.filter("id > (SELECT count(*) FROM hc.ns.t TABLESAMPLE (0 PERCENT))"),
        lambda t: t.selectExpr("(SELECT count(*) FROM hc.ns.t TABLESAMPLE (0 PERCENT)) AS c"),
        lambda t: t.select(
            functions.expr("(SELECT count(*) FROM hc.ns.t TABLESAMPLE (0 PERCENT))").alias("c")
        ),
    ],
    ids=["filter", "select_expr", "f_expr"],
)
def test_an_expression_string_with_a_sampled_subquery_is_refused(session: Any, build: Any) -> None:
    seed(session, "copy-on-write")
    with pytest.raises(Exception, match=REFUSAL):
        build(session.table("t")).collect()


def test_the_dataframe_sample_method_does_not_reach_the_clause(session: Any) -> None:
    seed(session, "copy-on-write")
    frame = session.table("t")
    assert frame.sample(fraction=1.0).count() == 5
    assert frame.sample(fraction=0.0).count() == 0


def test_the_native_door_refuses_tablesample_before_anything_is_written(tmp_path: Path) -> None:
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
            "CREATE TABLE hc.ns.t (id INT, k INT, v INT)",
            f"INSERT INTO hc.ns.t VALUES {T_ROWS}",
            "CREATE TABLE hc.ns.t2 (a INT)",
            "INSERT INTO hc.ns.t2 VALUES (1), (2), (9)",
        ):
            repark.sql(statement).collect()
        assert repark.sql("SELECT count(*) FROM hc.ns.t").collect()[0][0] == 5
        state_before = metadata_state(root, "t2")
        with pytest.raises(Exception, match=REFUSAL):
            repark.sql("SELECT count(*) FROM hc.ns.t TABLESAMPLE (0 PERCENT)").collect()
        with pytest.raises(Exception, match=REFUSAL):
            repark.sql(
                "INSERT INTO hc.ns.t2 SELECT count(*) FROM hc.ns.t TABLESAMPLE (0 PERCENT)"
            ).collect()
        assert ordered(repark.sql("SELECT * FROM hc.ns.t2").collect()) == [(1,), (2,), (9,)]
        assert metadata_state(root, "t2") == state_before
    finally:
        repark._ANSI_NATIVE = previous
