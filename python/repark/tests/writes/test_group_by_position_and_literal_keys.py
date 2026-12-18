from __future__ import annotations

import json
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from repark import functions
from repark.spark import SparkSession as ReparkSession

POSITION = "GROUP BY with a position"
ORDINAL = "spark.sql.groupByOrdinal"
MODES = ["copy-on-write", "merge-on-read"]
ANSI = ["true", "false"]
K_ROLLUP = [(1, 2), (2, 1), (3, 1), (None, 1), (None, 5)]
KV_ROLLUP = [
    (1, 10, 1),
    (1, 20, 1),
    (1, None, 2),
    (2, 20, 1),
    (2, None, 1),
    (3, None, 1),
    (3, None, 1),
    (None, 10, 1),
    (None, None, 1),
    (None, None, 5),
]
VALS = "VALUES (1), (2), (CAST(NULL AS INT)) AS x(k)"
SUB_POSITION = f"(SELECT count(*) FROM (SELECT k FROM {VALS} GROUP BY ROLLUP (1)) y)"
SUB_MODIFIER = f"(SELECT count(*) FROM (SELECT k FROM {VALS} GROUP BY 1 WITH CUBE) y)"
SUB_LITERAL = f"(SELECT count(*) FROM (SELECT 5 AS a FROM {VALS} GROUP BY ROLLUP (1)) y)"
FILTER_POSITION = f"k IN (SELECT k FROM {VALS} GROUP BY ROLLUP (1))"
COUNTS = [(1, 4), (3, 4), (None, 4)]
MERGE = (
    "MERGE INTO t USING ({src}) s ON t.k = s.k WHEN MATCHED THEN UPDATE SET v = s.v "
    "WHEN NOT MATCHED THEN INSERT (k, v) VALUES (s.k, s.v)"
)

READS = {
    "position_with_rollup": ("SELECT k, count(*) AS n FROM u GROUP BY 1 WITH ROLLUP", K_ROLLUP),
    "alias_ignored": ("SELECT k AS kk, count(*) AS n FROM u GROUP BY 1 WITH ROLLUP", K_ROLLUP),
    "qualified_item": ("SELECT u.k, count(*) AS n FROM u GROUP BY 1 WITH ROLLUP", K_ROLLUP),
    "beside_a_name": ("SELECT k, v, count(*) AS n FROM u GROUP BY k, 2 WITH ROLLUP", KV_ROLLUP),
    "reversed_with_cube": (
        "SELECT k, v, grouping_id() AS g, count(*) AS n FROM u GROUP BY 2, 1 WITH CUBE",
        [
            (1, 10, 0, 1),
            (1, 20, 0, 1),
            (1, None, 2, 2),
            (2, 20, 0, 1),
            (2, None, 2, 1),
            (3, None, 0, 1),
            (3, None, 2, 1),
            (None, 10, 0, 1),
            (None, 10, 1, 2),
            (None, 20, 1, 2),
            (None, None, 1, 1),
            (None, None, 2, 1),
            (None, None, 3, 5),
        ],
    ),
    "standard_rollup": ("SELECT k, count(*) AS n FROM u GROUP BY ROLLUP (1)", K_ROLLUP),
    "standard_rollup_two": ("SELECT k, v, count(*) AS n FROM u GROUP BY ROLLUP (1, 2)", KV_ROLLUP),
    "standard_cube": ("SELECT k, count(*) AS n FROM u GROUP BY CUBE (1)", K_ROLLUP),
    "standard_sets": (
        "SELECT k, count(*) AS n FROM u GROUP BY GROUPING SETS ((1), ())",
        K_ROLLUP,
    ),
    "standard_one_set": (
        "SELECT k, count(*) AS n FROM u GROUP BY GROUPING SETS ((1))",
        [(1, 2), (2, 1), (3, 1), (None, 1)],
    ),
}

REFUSED_READS = {
    "integer_literal_item": "SELECT 5 AS a, count(*) AS n FROM u GROUP BY ROLLUP (1)",
    "star_at_the_position": "SELECT *, count(*) AS n FROM u GROUP BY 1, 2 WITH ROLLUP",
    "aggregate_item": "SELECT count(*) AS n FROM u GROUP BY ROLLUP (1)",
    "out_of_range": "SELECT k, count(*) AS n FROM u GROUP BY 3 WITH ROLLUP",
}

PARITY_ROWS = [(0, 1), (1, 3), (None, 1), (None, 5)]
PARITY_SETS = [
    (0, None, 1),
    (1, None, 3),
    (None, 10, 2),
    (None, 20, 2),
    (None, None, 1),
    (None, None, 1),
]
LITERAL_KEYS = {
    "k % 2": ("int", PARITY_ROWS, PARITY_SETS),
    "k / 2": (
        "double",
        [(0.5, 2), (1.0, 1), (1.5, 1), (None, 1), (None, 5)],
        [
            (0.5, None, 2),
            (1.0, None, 1),
            (1.5, None, 1),
            (None, 10, 2),
            (None, 20, 2),
            (None, None, 1),
            (None, None, 1),
        ],
    ),
    "pmod(k, 2)": ("int", PARITY_ROWS, PARITY_SETS),
    "coalesce(k, 0)": (
        "int",
        [(0, 1), (1, 2), (2, 1), (3, 1), (None, 5)],
        [
            (0, None, 1),
            (1, None, 2),
            (2, None, 1),
            (3, None, 1),
            (None, 10, 2),
            (None, 20, 2),
            (None, None, 1),
        ],
    ),
    "CASE WHEN k > 1 THEN 1 ELSE 0 END": (
        "int",
        [(0, 3), (1, 2), (None, 5)],
        [(0, None, 3), (1, None, 2), (None, 10, 2), (None, 20, 2), (None, None, 1)],
    ),
}
LITERAL_SPELLINGS = {
    "rollup": ("", "ROLLUP ({key})", 1),
    "cube": ("", "CUBE ({key})", 1),
    "grouping_sets": (", v", "GROUPING SETS (({key}), (v))", 2),
}

WRITES = {
    "insert": (
        "INSERT INTO t4 SELECT k, count(*) FROM u GROUP BY 1 WITH ROLLUP",
        "t4",
        [(1, 2), (2, 1), (3, 1), (7, 7), (None, 1), (None, 5)],
    ),
    "insert_overwrite": (
        "INSERT OVERWRITE t2 SELECT k, v FROM u GROUP BY 1, 2 WITH CUBE",
        "t2",
        [
            (1, 10),
            (1, 20),
            (1, None),
            (2, 20),
            (2, None),
            (3, None),
            (3, None),
            (None, 10),
            (None, 10),
            (None, 20),
            (None, None),
            (None, None),
            (None, None),
        ],
    ),
    "merge_source": (
        MERGE.format(src="SELECT k, count(*) AS v FROM u GROUP BY 1 WITH ROLLUP"),
        "t",
        [(1, 2), (2, 1), (3, 1), (None, 100), (None, 1), (None, 5)],
    ),
    "literal_key_insert": (
        "INSERT INTO t4 SELECT k % 2, count(*) FROM u GROUP BY ROLLUP (k % 2)",
        "t4",
        [(0, 1), (1, 3), (7, 7), (None, 1), (None, 5)],
    ),
}


@pytest.fixture
def warehouse(tmp_path: Path) -> Path:
    return tmp_path / "wh"


def build(warehouse: Path, extra: dict[str, str] | None = None) -> Any:
    builder = (
        ReparkSession.builder.appName("group-by-position-and-literal-keys")
        .config("spark.sql.catalog.hc", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.hc.type", "hadoop")
        .config("spark.sql.catalog.hc.warehouse", str(warehouse))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.ansi.enabled", "true")
    )
    for key, value in (extra or {}).items():
        builder = builder.config(key, value)
    spark = builder.getOrCreate()
    spark.sql("CREATE NAMESPACE IF NOT EXISTS hc.ns").collect()
    spark.sql("USE hc.ns").collect()
    return spark


@pytest.fixture
def session(warehouse: Path) -> Iterator[Any]:
    spark = build(warehouse)
    yield spark
    spark.stop()


def seed(spark: Any, mode: str) -> None:
    props = (
        " TBLPROPERTIES ('format-version' = '2', "
        f"'write.delete.mode' = '{mode}', 'write.update.mode' = '{mode}', "
        f"'write.merge.mode' = '{mode}')"
    )
    for statement in (
        "CREATE TABLE u (k INT, v INT) USING iceberg",
        "INSERT INTO u VALUES (1, 10), (1, 20), (NULL, 10), (2, 20), (3, NULL)",
        f"CREATE TABLE t (k INT, v BIGINT) USING iceberg{props}",
        "INSERT INTO t VALUES (1, 100), (NULL, 100), (3, 300)",
        f"CREATE TABLE t2 (k INT, v INT) USING iceberg{props}",
        "INSERT INTO t2 VALUES (8, 8)",
        f"CREATE TABLE t4 (k INT, v BIGINT) USING iceberg{props}",
        "INSERT INTO t4 VALUES (7, 7)",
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
    return location.name, json.loads(location.read_text()).get("current-snapshot-id")


@pytest.mark.parametrize("ansi", ANSI)
@pytest.mark.parametrize("key", sorted(READS))
def test_a_position_read_answers_sparks_rows(session: Any, key: str, ansi: str) -> None:
    sql, spark_rows = READS[key]
    seed(session, "copy-on-write")
    session.conf.set("spark.sql.ansi.enabled", ansi)
    assert ordered(session.sql(sql).collect()) == ordered(spark_rows)


@pytest.mark.parametrize("key", sorted(REFUSED_READS))
def test_a_position_that_names_no_plain_item_is_refused(session: Any, key: str) -> None:
    seed(session, "copy-on-write")
    with pytest.raises(Exception, match=POSITION):
        session.sql(REFUSED_READS[key]).collect()


@pytest.mark.parametrize("ansi", ANSI)
@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("key", sorted(WRITES))
def test_a_position_write_stores_sparks_rows(session: Any, key: str, mode: str, ansi: str) -> None:
    sql, target, spark_rows = WRITES[key]
    seed(session, mode)
    session.conf.set("spark.sql.ansi.enabled", ansi)
    session.sql(sql).collect()
    assert stored(session, target) == ordered(spark_rows)


@pytest.mark.parametrize("ansi", ANSI)
@pytest.mark.parametrize("spelling", sorted(LITERAL_SPELLINGS))
@pytest.mark.parametrize("key", sorted(LITERAL_KEYS))
def test_an_integer_literal_inside_a_grouping_set_key_answers_sparks_rows_and_type(
    session: Any, key: str, spelling: str, ansi: str
) -> None:
    extra, group_by, slot = LITERAL_SPELLINGS[spelling]
    data_type = LITERAL_KEYS[key][0]
    spark_rows = LITERAL_KEYS[key][slot]
    seed(session, "copy-on-write")
    session.conf.set("spark.sql.ansi.enabled", ansi)
    frame = session.sql(
        f"SELECT {key} AS m{extra}, count(*) AS n FROM u GROUP BY {group_by.format(key=key)}"
    )
    assert dict(frame.dtypes)["m"] == data_type
    assert ordered(frame.collect()) == ordered(spark_rows)


@pytest.mark.parametrize("ansi", ANSI)
def test_an_integer_literal_key_with_rollup_answers_sparks_rows_and_type(
    session: Any, ansi: str
) -> None:
    seed(session, "copy-on-write")
    session.conf.set("spark.sql.ansi.enabled", ansi)
    frame = session.sql("SELECT k % 2 AS m, count(*) AS n FROM u GROUP BY k % 2 WITH ROLLUP")
    assert dict(frame.dtypes)["m"] == "int"
    assert ordered(frame.collect()) == ordered(PARITY_ROWS)


@pytest.mark.parametrize("mode", MODES)
def test_a_refused_position_write_keeps_rows_snapshot_and_metadata(
    session: Any, warehouse: Path, mode: str
) -> None:
    seed(session, mode)
    rows_before = stored(session, "t4")
    state_before = metadata_state(warehouse, "t4")
    assert state_before is not None
    assert state_before[1] is not None
    with pytest.raises(Exception, match=POSITION):
        session.sql("INSERT INTO t4 SELECT 5, count(*) FROM u GROUP BY ROLLUP (1)").collect()
    assert stored(session, "t4") == rows_before
    assert metadata_state(warehouse, "t4") == state_before


def test_the_setting_off_keeps_positions_refused_and_unset_restores_them(session: Any) -> None:
    seed(session, "copy-on-write")
    session.conf.set(ORDINAL, "false")
    for sql in (
        "SELECT k, count(*) AS n FROM u GROUP BY 1 WITH ROLLUP",
        "SELECT k, count(*) AS n FROM u GROUP BY ROLLUP (1)",
    ):
        with pytest.raises(Exception, match=POSITION):
            session.sql(sql).collect()
    session.conf.unset(ORDINAL)
    rows = session.sql("SELECT k, count(*) AS n FROM u GROUP BY ROLLUP (1)").collect()
    assert ordered(rows) == ordered(K_ROLLUP)


def test_the_setting_off_at_build_keeps_positions_refused(warehouse: Path) -> None:
    spark = build(warehouse, {ORDINAL: "false"})
    try:
        seed(spark, "copy-on-write")
        with pytest.raises(Exception, match=POSITION):
            spark.sql("SELECT k, count(*) AS n FROM u GROUP BY ROLLUP (1)").collect()
    finally:
        spark.stop()


def test_a_temporary_view_body_names_the_item(session: Any) -> None:
    seed(session, "copy-on-write")
    session.sql(
        "CREATE OR REPLACE TEMPORARY VIEW w AS SELECT k, count(*) AS n FROM u GROUP BY ROLLUP (1)"
    ).collect()
    assert ordered(session.sql("SELECT * FROM w").collect()) == ordered(K_ROLLUP)


def test_expression_strings_answer_where_the_seat_reads_the_session(session: Any) -> None:
    seed(session, "copy-on-write")
    table = session.table("t")
    assert ordered(table.selectExpr("k", f"{SUB_POSITION} AS n").collect()) == COUNTS
    assert ordered(table.filter(FILTER_POSITION).collect()) == [(1, 100)]
    with pytest.raises(Exception, match=POSITION):
        table.selectExpr("k", f"{SUB_LITERAL} AS n").collect()
    with pytest.raises(Exception, match=POSITION):
        table.select("k", functions.expr(SUB_MODIFIER).alias("n")).collect()


def test_the_native_door_names_the_item(tmp_path: Path) -> None:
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
        ):
            repark.sql(statement).collect()
        read = repark.sql("SELECT k, count(*) AS n FROM hc.ns.u GROUP BY ROLLUP (1)").collect()
        assert ordered(read) == ordered(K_ROLLUP)
        with pytest.raises(Exception, match=POSITION):
            repark.sql("SELECT 5 AS a, count(*) AS n FROM hc.ns.u GROUP BY ROLLUP (1)").collect()
    finally:
        repark._ANSI_NATIVE = previous


FRAME_KEYS = {
    "aliased_expression": ("m", PARITY_ROWS),
    "expression": ("(k + v)", [(11, 1), (21, 1), (22, 1), (None, 2), (None, 5)]),
    "aliased_column": ("m", K_ROLLUP),
}
FRAME_ROWS = [
    (0, 20, 1),
    (0, None, 1),
    (1, 10, 1),
    (1, 20, 1),
    (1, None, 1),
    (1, None, 3),
    (None, 10, 1),
    (None, None, 1),
    (None, None, 5),
]


FRAME_GROUPINGS = ["rollup", "cube", "groupingSets"]
FRAME_CASES = [(key, grouping) for key in sorted(FRAME_KEYS) for grouping in FRAME_GROUPINGS]
SPARK_NULL_KEYS = [("aliased_column", "groupingSets"), ("aliased_expression", "groupingSets")]
FRAME_ROW_CASES = [case for case in FRAME_CASES if case not in SPARK_NULL_KEYS]


def frame_key(key: str) -> Any:
    k, v = functions.col("k"), functions.col("v")
    keys = {"aliased_expression": (k % 2).alias("m"), "expression": k + v}
    return keys.get(key, k.alias("m"))


@pytest.mark.parametrize(("key", "grouping"), FRAME_CASES)
def test_a_frame_grouping_set_key_is_named_as_spark_names_it(
    session: Any, key: str, grouping: str
) -> None:
    seed(session, "copy-on-write")
    frame = getattr(session.table("u"), grouping)(frame_key(key)).count()
    expected = [(FRAME_KEYS[key][0], "int"), ("count", "bigint")]
    assert [tuple(field) for field in frame.dtypes] == expected


@pytest.mark.parametrize(("key", "grouping"), FRAME_ROW_CASES)
def test_a_frame_grouping_set_key_answers_sparks_rows(
    session: Any, key: str, grouping: str
) -> None:
    seed(session, "copy-on-write")
    frame = getattr(session.table("u"), grouping)(frame_key(key)).count()
    assert ordered(frame.collect()) == ordered(FRAME_KEYS[key][1])


def test_a_saved_frame_grouping_set_stores_sparks_names(session: Any) -> None:
    seed(session, "copy-on-write")
    frame = session.table("u").rollup((functions.col("k") % 2).alias("m"), "v").count()
    frame.write.format("iceberg").mode("overwrite").saveAsTable("hc.ns.t3")
    assert session.table("hc.ns.t3").columns == ["m", "v", "count"]
    assert stored(session, "t3") == ordered(FRAME_ROWS)


def test_a_frame_grouping_set_key_name_selects_downstream(session: Any) -> None:
    seed(session, "copy-on-write")
    frame = session.table("u").rollup((functions.col("k") % 2).alias("m")).count().select("m")
    assert frame.columns == ["m"]
    assert ordered(frame.collect()) == ordered([(0,), (1,), (None,), (None,)])
