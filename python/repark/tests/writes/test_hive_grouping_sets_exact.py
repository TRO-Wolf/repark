from __future__ import annotations

import json
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from repark import functions
from repark.spark import SparkSession as ReparkSession

MODES = ["copy-on-write", "merge-on-read"]
ANSI = ["true", "false"]
UNSET = "with a GROUP BY key that no grouping set names as written is refused"
UNORDERED = "with grouping_id where no order of the grouping sets numbers it by the GROUP BY list"
ALIKE = "with two keys written differently over the same columns"
ALIAS = "with a key that names a select-list alias"
G = "SELECT k, v, grouping_id() AS g, count(*) AS n FROM u GROUP BY "
LIST_ORDER = [
    (1, None, 2, 2),
    (2, None, 2, 1),
    (3, None, 2, 1),
    (None, 10, 1, 2),
    (None, 20, 1, 2),
    (None, None, 1, 1),
    (None, None, 2, 1),
]
KV_SCHEMA = [
    ["k", "int", True],
    ["v", "int", True],
    ["g", "bigint", False],
    ["n", "bigint", False],
]
ROWS = (
    "VALUES (1, 10), (1, 20), (CAST(NULL AS INT), 10), (2, 20), (3, CAST(NULL AS INT)) AS s(k, v)"
)
KEYS = "SELECT k, grouping_id() AS g FROM u GROUP BY v, k GROUPING SETS ((k), (v))"
ROW_SETS = f"FROM {ROWS} GROUP BY v, k GROUPING SETS ((k), (v))"
UNORDERED_KEYS = (
    f"SELECT k FROM {ROWS} GROUP BY k, v, k + v GROUPING SETS ((k, k + v), (v)) "
    "HAVING grouping_id() > 0"
)

READS = {
    "list_order": (G + "v, k GROUPING SETS ((k), (v))", LIST_ORDER, KV_SCHEMA),
    "repeated_set": (
        G + "k, v GROUPING SETS ((k), (k), (v))",
        [
            (1, None, 1, 2),
            (1, None, 1, 2),
            (2, None, 1, 1),
            (2, None, 1, 1),
            (3, None, 1, 1),
            (3, None, 1, 1),
            (None, 10, 2, 2),
            (None, 20, 2, 2),
            (None, None, 1, 1),
            (None, None, 1, 1),
            (None, None, 2, 1),
        ],
        KV_SCHEMA,
    ),
    "empty_input": (
        "SELECT k, count(*) AS n FROM t3 GROUP BY k GROUPING SETS ((k), ())",
        [],
        [["k", "int", True], ["n", "bigint", False]],
    ),
}

ALIKE_READS = {
    "commuted_set_key": "SELECT k + 1 AS a, v, count(*) AS n FROM u "
    "GROUP BY k + 1, v GROUPING SETS ((k + 1), (v), (1 + k))",
    "commuted_list_keys": "SELECT k + v AS s, grouping_id() AS g, count(*) AS n FROM u "
    "GROUP BY k + v, v + k GROUPING SETS ((k + v), (v + k))",
    "mod_beside_remainder": "SELECT k % 2 AS a, v, count(*) AS n FROM u "
    "GROUP BY k % 2, v GROUPING SETS ((k % 2), (v), (mod(k, 2)))",
    "nvl_beside_coalesce": "SELECT nvl(k, 0) AS a, v, grouping_id() AS g, count(*) AS n FROM u "
    "GROUP BY nvl(k, 0), v GROUPING SETS ((nvl(k, 0)), (v), (coalesce(k, 0)))",
}
ALIAS_READ = (
    "SELECT k AS a, v, grouping_id() AS g, count(*) AS n FROM u "
    "GROUP BY k, v GROUPING SETS ((k), (v), (a))"
)
REFUSED_WRITES = {
    "unset": ("INSERT INTO t2 SELECT k, v FROM u GROUP BY k, v GROUPING SETS ((k))", UNSET),
    "alike": (
        "INSERT INTO t2 SELECT k % 2, v FROM u GROUP BY k % 2, v "
        "GROUPING SETS ((k % 2), (v), (mod(k, 2)))",
        ALIKE,
    ),
    "alias": (
        "INSERT INTO t2 SELECT k AS a, v FROM u GROUP BY k, v GROUPING SETS ((k), (v), (a))",
        ALIAS,
    ),
}

WRITES = {
    "insert": (
        "INSERT INTO t2 SELECT k, v FROM u GROUP BY k, v GROUPING SETS ((k), (v))",
        "t2",
        [
            (1, None),
            (2, None),
            (3, None),
            (8, 8),
            (None, 10),
            (None, 20),
            (None, None),
            (None, None),
        ],
    ),
    "create_table_as_select": (
        "CREATE TABLE t4 USING iceberg AS SELECT k, v, grouping_id() AS g FROM u "
        "GROUP BY v, k GROUPING SETS ((k), (v))",
        "t4",
        [
            (1, None, 2),
            (2, None, 2),
            (3, None, 2),
            (None, 10, 1),
            (None, 20, 1),
            (None, None, 1),
            (None, None, 2),
        ],
    ),
    "merge_source": (
        "MERGE INTO t USING (SELECT k, count(*) AS v FROM u GROUP BY k GROUPING SETS ((k), ())) s "
        "ON t.k = s.k WHEN MATCHED THEN UPDATE SET v = s.v "
        "WHEN NOT MATCHED THEN INSERT (k, v) VALUES (s.k, s.v)",
        "t",
        [(1, 2), (2, 1), (3, 1), (None, 100), (None, 1), (None, 5)],
    ),
}


@pytest.fixture
def warehouse(tmp_path: Path) -> Path:
    return tmp_path / "wh"


@pytest.fixture
def session(warehouse: Path) -> Iterator[Any]:
    spark = (
        ReparkSession.builder.appName("hive-grouping-sets-exact")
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
        "INSERT INTO u VALUES (1, 10), (1, 20), (NULL, 10), (2, 20), (3, NULL)",
        f"CREATE TABLE t (k INT, v BIGINT) USING iceberg{props}",
        "INSERT INTO t VALUES (1, 100), (NULL, 100), (3, 300)",
        f"CREATE TABLE t2 (k INT, v INT) USING iceberg{props}",
        "INSERT INTO t2 VALUES (8, 8)",
        "CREATE TABLE t3 (k INT, v INT) USING iceberg",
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


def schema_of(frame: Any) -> list[list[Any]]:
    return [
        [field.name, field.dataType.simpleString(), field.nullable] for field in frame.schema.fields
    ]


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
def test_a_hive_grouping_sets_read_answers_sparks_rows_names_and_types(
    session: Any, key: str, ansi: str
) -> None:
    sql, spark_rows, spark_schema = READS[key]
    seed(session, "copy-on-write")
    session.conf.set("spark.sql.ansi.enabled", ansi)
    frame = session.sql(sql)
    assert ordered(frame.collect()) == ordered(spark_rows)
    assert schema_of(frame) == spark_schema


@pytest.mark.parametrize("ansi", ANSI)
@pytest.mark.parametrize("key", sorted(ALIKE_READS))
def test_keys_spark_may_match_as_one_key_are_refused(session: Any, key: str, ansi: str) -> None:
    seed(session, "copy-on-write")
    session.conf.set("spark.sql.ansi.enabled", ansi)
    with pytest.raises(Exception, match=ALIKE):
        session.sql(ALIKE_READS[key]).collect()


@pytest.mark.parametrize("ansi", ANSI)
def test_a_key_that_names_a_select_alias_is_refused(session: Any, ansi: str) -> None:
    seed(session, "copy-on-write")
    session.conf.set("spark.sql.ansi.enabled", ansi)
    with pytest.raises(Exception, match=ALIAS):
        session.sql(ALIAS_READ).collect()


@pytest.mark.parametrize("ansi", ANSI)
@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("key", sorted(WRITES))
def test_a_hive_grouping_sets_write_stores_sparks_rows(
    session: Any, key: str, mode: str, ansi: str
) -> None:
    sql, target, spark_rows = WRITES[key]
    seed(session, mode, with_t4=key != "create_table_as_select")
    session.conf.set("spark.sql.ansi.enabled", ansi)
    session.sql(sql).collect()
    assert stored(session, target) == ordered(spark_rows)


def test_a_create_table_as_select_stores_grouping_id_as_bigint(session: Any) -> None:
    seed(session, "copy-on-write", with_t4=False)
    session.sql(WRITES["create_table_as_select"][0]).collect()
    assert schema_of(session.sql("SELECT * FROM hc.ns.t4")) == [
        ["k", "int", True],
        ["v", "int", True],
        ["g", "bigint", True],
    ]


@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("key", sorted(REFUSED_WRITES))
def test_a_refused_hive_grouping_sets_write_keeps_rows_snapshot_and_metadata(
    session: Any, warehouse: Path, mode: str, key: str
) -> None:
    sql, refusal = REFUSED_WRITES[key]
    seed(session, mode)
    rows_before = stored(session, "t2")
    state_before = metadata_state(warehouse, "t2")
    assert state_before is not None
    assert state_before[1] is not None
    with pytest.raises(Exception, match=refusal):
        session.sql(sql).collect()
    assert stored(session, "t2") == rows_before
    assert metadata_state(warehouse, "t2") == state_before


def test_a_refused_hive_grouping_sets_create_table_as_select_leaves_no_table(
    session: Any, warehouse: Path
) -> None:
    seed(session, "copy-on-write")
    with pytest.raises(Exception, match=UNORDERED):
        session.sql(
            "CREATE TABLE t5 USING iceberg AS SELECT k, grouping_id() AS g FROM u "
            "GROUP BY k, v, k + v GROUPING SETS ((k, k + v), (v))"
        ).collect()
    assert not session.catalog.tableExists("hc.ns.t5")
    assert metadata_state(warehouse, "t5") is None


def test_a_temporary_view_body_answers_sparks_rows(session: Any) -> None:
    seed(session, "copy-on-write")
    session.sql(f"CREATE OR REPLACE TEMPORARY VIEW tv AS {KEYS}").collect()
    assert ordered(session.sql("SELECT * FROM tv").collect()) == ordered(
        [(1, 2), (2, 2), (3, 2), (None, 1), (None, 1), (None, 1), (None, 2)]
    )


def test_a_string_filter_answers_sparks_rows_or_is_refused(session: Any) -> None:
    seed(session, "copy-on-write")
    kept = session.table("t").filter(f"k IN (SELECT k {ROW_SETS})")
    assert ordered(kept.collect()) == [(1, 100), (3, 300)]
    with pytest.raises(Exception, match=UNORDERED):
        session.table("t").filter(f"k IN ({UNORDERED_KEYS})").collect()


def test_select_expr_answers_sparks_rows_or_is_refused(session: Any) -> None:
    seed(session, "copy-on-write")
    frame = session.table("t").selectExpr(
        "k", f"(SELECT count(*) FROM (SELECT k {ROW_SETS}) x) AS m"
    )
    assert ordered(frame.collect()) == ordered([(1, 7), (3, 7), (None, 7)])
    unset = (
        f"(SELECT count(*) FROM (SELECT k FROM {ROWS} GROUP BY k, v GROUPING SETS ((k))) x) AS c"
    )
    with pytest.raises(Exception, match=UNSET):
        session.table("t").selectExpr("k", unset).collect()


def test_fexpr_answers_sparks_rows_or_is_refused(session: Any) -> None:
    seed(session, "copy-on-write")
    counted = f"(SELECT count(*) FROM (SELECT k, v {ROW_SETS}) x WHERE k IS NULL)"
    frame = session.table("t").select("k", functions.expr(counted).alias("m"))
    assert ordered(frame.collect()) == ordered([(1, 4), (3, 4), (None, 4)])
    refused = f"(SELECT count(*) FROM ({UNORDERED_KEYS}) x)"
    with pytest.raises(Exception, match=UNORDERED):
        session.table("t").select("k", functions.expr(refused).alias("m")).collect()


def test_the_native_door_answers_sparks_rows_and_refuses_before_writing(tmp_path: Path) -> None:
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
            "INSERT INTO hc.ns.u VALUES (1, 10), (1, 20), (NULL, 10), (2, 20), (3, NULL)",
            "CREATE TABLE hc.ns.t2 (k INT, v INT)",
            "INSERT INTO hc.ns.t2 VALUES (8, 8)",
        ):
            repark.sql(statement).collect()
        read = repark.sql(
            "SELECT k, v, count(*) AS n FROM hc.ns.u GROUP BY v, k GROUPING SETS ((k), (v))"
        ).collect()
        assert ordered(read) == ordered(
            [
                (1, None, 2),
                (2, None, 1),
                (3, None, 1),
                (None, 10, 2),
                (None, 20, 2),
                (None, None, 1),
                (None, None, 1),
            ]
        )
        repark.sql(
            "INSERT INTO hc.ns.t2 SELECT k, v FROM hc.ns.u GROUP BY k, v GROUPING SETS ((k), (v))"
        ).collect()
        inserted = ordered(WRITES["insert"][2])
        assert ordered(repark.sql("SELECT * FROM hc.ns.t2").collect()) == inserted
        with pytest.raises(Exception, match=UNSET):
            repark.sql(
                "INSERT INTO hc.ns.t2 SELECT k, v FROM hc.ns.u GROUP BY k, v GROUPING SETS ((k))"
            ).collect()
        assert ordered(repark.sql("SELECT * FROM hc.ns.t2").collect()) == inserted
    finally:
        repark._ANSI_NATIVE = previous
