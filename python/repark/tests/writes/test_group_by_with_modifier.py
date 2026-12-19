from __future__ import annotations

import json
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from repark import functions
from repark.spark import SparkSession as ReparkSession

REFUSAL = "is refused: RePark plans only one WITH ROLLUP or WITH CUBE"
CARD = "EXISTS-OVER-AGGREGATE-1"
MODES = ["copy-on-write", "merge-on-read"]
ANSI = ["true", "false"]
ROLLUP_K = [(1, 2), (2, 1), (None, 1), (None, 4)]
CUBE_KV = [
    (1, 10, 1),
    (1, 20, 1),
    (1, None, 2),
    (2, 20, 1),
    (2, None, 1),
    (None, 10, 1),
    (None, 10, 2),
    (None, 20, 2),
    (None, None, 1),
    (None, None, 4),
]
MERGE = (
    "MERGE INTO t USING (SELECT k, count(*) AS v FROM u GROUP BY {g}) s ON t.k = s.k "
    "WHEN MATCHED THEN UPDATE SET v = s.v WHEN NOT MATCHED THEN INSERT (k, v) VALUES (s.k, s.v)"
)
MERGED = [(1, 2), (2, 1), (None, 100), (None, 1), (None, 4)]
WITH_T4 = [(1, 2), (2, 1), (7, 7), (None, 1), (None, 4)]
FEXPR_COUNT = (
    "(SELECT count(*) FROM (SELECT k FROM VALUES (1), (2), (CAST(NULL AS INT)) AS x(k) "
    "GROUP BY k WITH ROLLUP) y)"
)

READS = {
    "with_rollup": ("SELECT k, count(*) FROM u GROUP BY k WITH ROLLUP", ROLLUP_K),
    "with_cube_two_keys": ("SELECT k, v, count(*) FROM u GROUP BY k, v WITH CUBE", CUBE_KV),
    "having": (
        "SELECT k, count(*) FROM u GROUP BY k WITH ROLLUP HAVING count(*) > 1",
        [(1, 2), (None, 4)],
    ),
    "grouping": (
        "SELECT k, grouping(k), count(*) FROM u GROUP BY k WITH CUBE",
        [(1, 0, 2), (2, 0, 1), (None, 0, 1), (None, 1, 4)],
    ),
    "grouping_id": (
        "SELECT k, v, grouping_id(), count(*) FROM u GROUP BY k, v WITH ROLLUP",
        [
            (1, 10, 0, 1),
            (1, 20, 0, 1),
            (1, None, 1, 2),
            (2, 20, 0, 1),
            (2, None, 1, 1),
            (None, 10, 0, 1),
            (None, None, 1, 1),
            (None, None, 3, 4),
        ],
    ),
    "subquery": (
        "SELECT * FROM (SELECT k, count(*) AS c FROM u GROUP BY k WITH ROLLUP) x WHERE c > 0",
        ROLLUP_K,
    ),
    "listed_grouping_sets": (
        "SELECT k, v, count(*) FROM u GROUP BY k, v GROUPING SETS ((k), (v))",
        [(1, None, 2), (2, None, 1), (None, 10, 2), (None, 20, 2), (None, None, 1)],
    ),
    "cte": (
        "WITH c1 AS (SELECT k, count(*) AS c FROM u GROUP BY k WITH CUBE) SELECT k, c FROM c1",
        ROLLUP_K,
    ),
    "values": (
        "SELECT k, count(*) FROM VALUES (1), (1), (CAST(NULL AS INT)) AS x(k) "
        "GROUP BY k WITH ROLLUP",
        [(1, 2), (None, 1), (None, 3)],
    ),
    "nested_key": ("SELECT k, count(*) FROM u GROUP BY (k) WITH ROLLUP", ROLLUP_K),
    "expression_key": (
        "SELECT k + 1 AS k1, count(*) FROM u GROUP BY k + 1 WITH CUBE",
        [(2, 2), (3, 1), (None, 1), (None, 4)],
    ),
    "union": (
        "SELECT k, count(*) FROM u GROUP BY k WITH ROLLUP UNION ALL "
        "SELECT v, count(*) FROM u GROUP BY v WITH CUBE",
        [(1, 2), (10, 2), (2, 1), (20, 2), (None, 1), (None, 4), (None, 4)],
    ),
    "scalar_subquery": (
        "SELECT (SELECT count(*) FROM (SELECT k FROM u GROUP BY k WITH ROLLUP) x) AS n",
        [(4,)],
    ),
    "lower_case": ("select k, count(*) from u group by k with rollup", ROLLUP_K),
    "comments": (
        "SELECT k, count(*) FROM u GROUP BY k /* c */ WITH -- d\n ROLLUP",
        ROLLUP_K,
    ),
    "cte_named_rollup": (
        "WITH rollup AS (SELECT k FROM u) SELECT k, count(*) FROM rollup GROUP BY k WITH CUBE",
        ROLLUP_K,
    ),
    "string_literal": (
        "SELECT 'GROUP BY k WITH ROLLUP' AS s, count(*) FROM u GROUP BY k WITH ROLLUP",
        [
            ("GROUP BY k WITH ROLLUP", 1),
            ("GROUP BY k WITH ROLLUP", 1),
            ("GROUP BY k WITH ROLLUP", 2),
            ("GROUP BY k WITH ROLLUP", 4),
        ],
    ),
}

REFUSED_READS = {
    "two_modifiers": ("SELECT k, count(*) FROM u GROUP BY k WITH ROLLUP WITH CUBE", REFUSAL),
    "rollup_over_rollup": ("SELECT k, count(*) FROM u GROUP BY ROLLUP (k) WITH ROLLUP", REFUSAL),
    "sets_with_rollup": (
        "SELECT k, count(*) FROM u GROUP BY GROUPING SETS ((k), ()) WITH ROLLUP",
        REFUSAL,
    ),
    "all_with_rollup": ("SELECT k, count(*) FROM u GROUP BY ALL WITH ROLLUP", REFUSAL),
    "totals": ("SELECT k, count(*) FROM u GROUP BY k WITH TOTALS", REFUSAL),
    "tuple": ("SELECT k, v, count(*) FROM u GROUP BY (k, v) WITH ROLLUP", REFUSAL),
    "all_grouping_sets": (
        "SELECT k, count(*) FROM u GROUP BY ALL GROUPING SETS ((k), ())",
        REFUSAL,
    ),
    "exists_correlated": (
        "SELECT k FROM t WHERE EXISTS (SELECT count(*) FROM u WHERE u.k = t.k "
        "GROUP BY u.k WITH ROLLUP) ORDER BY k",
        CARD,
    ),
}

WRITES = {
    "insert": ("INSERT INTO t4 SELECT k, count(*) FROM u GROUP BY k WITH ROLLUP", "t4", WITH_T4),
    "insert_overwrite": (
        "INSERT OVERWRITE t4 SELECT k, count(*) FROM u GROUP BY k WITH ROLLUP",
        "t4",
        ROLLUP_K,
    ),
    "insert_cte_cube": (
        "INSERT INTO t4 WITH c AS (SELECT k, count(*) AS v FROM u GROUP BY k WITH CUBE) "
        "SELECT k, v FROM c",
        "t4",
        WITH_T4,
    ),
    "insert_union": (
        "INSERT INTO t4 SELECT k, count(*) FROM u GROUP BY k WITH ROLLUP UNION ALL SELECT 5, 5",
        "t4",
        [(1, 2), (2, 1), (5, 5), (7, 7), (None, 1), (None, 4)],
    ),
    "merge_source_rollup": (MERGE.format(g="k WITH ROLLUP"), "t", MERGED),
    "merge_source_cube": (MERGE.format(g="k WITH CUBE"), "t", MERGED),
    "insert_listed_grouping_sets": (
        "INSERT INTO t4 SELECT k, v FROM u GROUP BY k, v GROUPING SETS ((k), (v))",
        "t4",
        [(1, None), (2, None), (7, 7), (None, 10), (None, 20), (None, None)],
    ),
}

REFUSED_WRITES = {
    "insert_two_modifiers": (
        "INSERT INTO t4 SELECT k, count(*) FROM u GROUP BY k WITH ROLLUP WITH CUBE",
        "t4",
        REFUSAL,
    ),
    "merge_source_two_modifiers": (MERGE.format(g="k WITH ROLLUP WITH CUBE"), "t", REFUSAL),
    "insert_position_key": (
        "INSERT INTO t4 SELECT 5 AS a, count(*) AS n FROM u GROUP BY 1 WITH ROLLUP",
        "t4",
        "GROUP BY with a position",
    ),
    "insert_exists_correlated": (
        "INSERT INTO t3 SELECT k FROM t WHERE EXISTS (SELECT count(*) FROM u WHERE u.k = t.k "
        "GROUP BY u.k WITH ROLLUP)",
        "t3",
        CARD,
    ),
}

REFUSED_CTAS = {
    "listed_grouping_sets": "CREATE TABLE t5 USING iceberg AS SELECT k, count(*) AS v FROM u "
    "GROUP BY k, v GROUPING SETS ((k))",
    "two_modifiers": "CREATE TABLE t5 USING iceberg AS SELECT k, count(*) AS v FROM u "
    "GROUP BY k WITH ROLLUP WITH CUBE",
}


@pytest.fixture
def warehouse(tmp_path: Path) -> Path:
    return tmp_path / "wh"


@pytest.fixture
def session(warehouse: Path) -> Iterator[Any]:
    spark = (
        ReparkSession.builder.appName("group-by-with-modifier")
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


def seed(spark: Any, mode: str, with_t4: bool = True) -> None:
    props = (
        " TBLPROPERTIES ('format-version' = '2', "
        f"'write.delete.mode' = '{mode}', 'write.update.mode' = '{mode}', "
        f"'write.merge.mode' = '{mode}')"
    )
    statements = [
        "CREATE TABLE u (k INT, v INT) USING iceberg",
        "INSERT INTO u VALUES (1, 10), (1, 20), (NULL, 10), (2, 20)",
        f"CREATE TABLE t (k INT, v BIGINT) USING iceberg{props}",
        "INSERT INTO t VALUES (1, 100), (NULL, 100)",
        "CREATE TABLE t2 (k INT, v INT) USING iceberg",
        "CREATE TABLE t3 (k INT) USING iceberg",
        "INSERT INTO t3 VALUES (9)",
    ]
    if with_t4:
        statements += [
            f"CREATE TABLE t4 (k INT, v BIGINT) USING iceberg{props}",
            "INSERT INTO t4 VALUES (7, 7)",
        ]
    for statement in statements:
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
@pytest.mark.parametrize("key", sorted(READS))
def test_a_modifier_read_answers_sparks_rows(session: Any, key: str, ansi: str) -> None:
    sql, spark_rows = READS[key]
    seed(session, "copy-on-write")
    session.conf.set("spark.sql.ansi.enabled", ansi)
    assert ordered(session.sql(sql).collect()) == ordered(spark_rows)


def test_a_temporary_view_over_with_rollup_answers_sparks_rows(session: Any) -> None:
    seed(session, "copy-on-write")
    session.sql(
        "CREATE OR REPLACE TEMPORARY VIEW w AS SELECT k, count(*) AS c FROM u "
        "GROUP BY k WITH ROLLUP"
    ).collect()
    assert ordered(session.sql("SELECT * FROM w").collect()) == ordered(ROLLUP_K)


@pytest.mark.parametrize("key", sorted(REFUSED_READS))
def test_every_other_modifier_shape_is_refused(session: Any, key: str) -> None:
    sql, refusal = REFUSED_READS[key]
    seed(session, "copy-on-write")
    with pytest.raises(Exception, match=refusal):
        session.sql(sql).collect()


@pytest.mark.parametrize("ansi", ANSI)
@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("key", sorted(WRITES))
def test_a_modifier_write_stores_sparks_rows(session: Any, key: str, mode: str, ansi: str) -> None:
    sql, target, spark_rows = WRITES[key]
    seed(session, mode)
    session.conf.set("spark.sql.ansi.enabled", ansi)
    session.sql(sql).collect()
    assert stored(session, target) == ordered(spark_rows)


def test_a_two_key_cube_insert_stores_sparks_rows(session: Any) -> None:
    seed(session, "copy-on-write")
    session.sql("INSERT INTO t2 SELECT k, v FROM u GROUP BY k, v WITH CUBE").collect()
    assert stored(session, "t2") == ordered(
        [
            (1, 10),
            (1, 20),
            (1, None),
            (2, 20),
            (2, None),
            (None, 10),
            (None, 10),
            (None, 20),
            (None, None),
            (None, None),
        ]
    )


@pytest.mark.parametrize("ansi", ANSI)
def test_a_create_table_as_select_with_rollup_stores_sparks_rows(session: Any, ansi: str) -> None:
    seed(session, "copy-on-write", with_t4=False)
    session.conf.set("spark.sql.ansi.enabled", ansi)
    session.sql(
        "CREATE TABLE t4 USING iceberg AS SELECT k, count(*) AS v FROM u GROUP BY k WITH ROLLUP"
    ).collect()
    assert stored(session, "t4") == ordered(ROLLUP_K)


def test_a_dataframe_writer_over_with_rollup_stores_sparks_rows(session: Any) -> None:
    seed(session, "copy-on-write")
    frame = session.sql("SELECT k, count(*) AS v FROM u GROUP BY k WITH ROLLUP")
    frame.writeTo("hc.ns.t4").append()
    assert stored(session, "t4") == ordered(WITH_T4)


@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("key", sorted(REFUSED_WRITES))
def test_a_refused_modifier_write_keeps_rows_snapshot_and_metadata(
    session: Any, warehouse: Path, key: str, mode: str
) -> None:
    sql, target, refusal = REFUSED_WRITES[key]
    seed(session, mode)
    rows_before = stored(session, target)
    state_before = metadata_state(warehouse, target)
    assert state_before is not None
    assert state_before[1] is not None
    with pytest.raises(Exception, match=refusal):
        session.sql(sql).collect()
    assert stored(session, target) == rows_before
    assert metadata_state(warehouse, target) == state_before


@pytest.mark.parametrize("mode", MODES)
def test_an_fexpr_subquery_with_rollup_answers_sparks_rows(session: Any, mode: str) -> None:
    seed(session, mode)
    frame = session.table("t").select("k", functions.expr(FEXPR_COUNT).alias("n"))
    assert ordered(frame.collect()) == [(1, 4), (None, 4)]


@pytest.mark.parametrize("mode", MODES)
def test_an_fexpr_subquery_with_rollup_writes_sparks_rows(session: Any, mode: str) -> None:
    seed(session, mode)
    frame = session.table("t").select("k", functions.expr(FEXPR_COUNT).alias("v"))
    frame.writeTo("hc.ns.t4").append()
    assert stored(session, "t4") == ordered([(1, 4), (7, 7), (None, 4)])


@pytest.mark.parametrize("key", sorted(REFUSED_CTAS))
def test_a_refused_create_table_as_select_leaves_no_table(
    session: Any, warehouse: Path, key: str
) -> None:
    seed(session, "copy-on-write")
    with pytest.raises(Exception, match=REFUSAL):
        session.sql(REFUSED_CTAS[key]).collect()
    assert not session.catalog.tableExists("hc.ns.t5")
    assert metadata_state(warehouse, "t5") is None


def test_the_native_door_reads_and_inserts_with_rollup_as_spark(tmp_path: Path) -> None:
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
            "CREATE TABLE hc.ns.u (k INT, v INT)",
            "INSERT INTO hc.ns.u VALUES (1, 10), (1, 20), (NULL, 10), (2, 20)",
            "CREATE TABLE hc.ns.t4 (k INT, v BIGINT)",
            "INSERT INTO hc.ns.t4 VALUES (7, 7)",
        ):
            repark.sql(statement).collect()
        read = repark.sql("SELECT k, count(*) FROM hc.ns.u GROUP BY k WITH ROLLUP").collect()
        assert ordered(read) == ordered(ROLLUP_K)
        cube = repark.sql("SELECT k, v, count(*) FROM hc.ns.u GROUP BY k, v WITH CUBE").collect()
        assert ordered(cube) == ordered(CUBE_KV)
        repark.sql(
            "INSERT INTO hc.ns.t4 SELECT k, count(*) FROM hc.ns.u GROUP BY k WITH ROLLUP"
        ).collect()
        assert ordered(repark.sql("SELECT * FROM hc.ns.t4").collect()) == ordered(WITH_T4)
        with pytest.raises(Exception, match=REFUSAL):
            repark.sql(
                "INSERT INTO hc.ns.t4 SELECT k, count(*) FROM hc.ns.u "
                "GROUP BY k WITH ROLLUP WITH CUBE"
            ).collect()
        assert ordered(repark.sql("SELECT * FROM hc.ns.t4").collect()) == ordered(WITH_T4)
    finally:
        repark._ANSI_NATIVE = previous
