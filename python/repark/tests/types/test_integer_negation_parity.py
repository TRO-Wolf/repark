from __future__ import annotations

import pytest

from repark import ReparkSession
from repark.spark import functions

TYPED = (
    "(SELECT id, CAST(a AS TINYINT) AS a, CAST(b AS SMALLINT) AS b, k, x FROM mem.ns.s) q"
)
WIDTHS = [
    ("a", "tinyint", "byte", "-128"),
    ("b", "smallint", "short", "-32768"),
    ("k", "int", "integer", "-2147483648"),
    ("x", "bigint", "long", "-9223372036854775808"),
]
IDENTITIES = [
    ("(-a) & a", [1, 2, 1, 4, 1, 0]),
    ("(-a) | a", [-1, -2, -1, -4, -1, 0]),
    ("(-a) ^ a", [-2, -4, -2, -8, -2, 0]),
    ("-(a & b)", [0, 0, -2, -4, -1, 0]),
]


def _seeded(spark: ReparkSession, ansi: str) -> ReparkSession:
    spark.conf.set("spark.sql.ansi.enabled", ansi)
    spark.sql("CREATE TABLE mem.ns.u (id INT NOT NULL, a INT NOT NULL, b INT NOT NULL)")
    spark.sql(
        "INSERT INTO mem.ns.u VALUES (1, 1, 0), (2, 2, 1), (3, 3, 2), (4, 4, 5), (5, -7, 3), (6, 0, 6)"
    )
    spark.sql("CREATE TABLE mem.ns.s (id INT, a INT, b INT, k INT, x BIGINT)")
    spark.sql(
        "INSERT INTO mem.ns.s VALUES (1, -128, -32768, -2147483648, -9223372036854775808), "
        "(2, 127, 32767, 2147483647, 9223372036854775807), (3, NULL, NULL, NULL, NULL)"
    )
    return spark


@pytest.mark.parametrize("ansi", ["true", "false"])
@pytest.mark.parametrize(("shape", "spark_values"), IDENTITIES)
def test_negation_identities_over_not_null_columns_answer_spark_rows(
    spark_with_warehouse, ansi: str, shape: str, spark_values: list[int]
) -> None:
    spark = _seeded(spark_with_warehouse, ansi)
    rows = spark.sql(f"SELECT id, {shape} FROM mem.ns.u").collect()
    assert sorted((row[0], row[1]) for row in rows) == list(
        zip(range(1, 7), spark_values, strict=True)
    )


@pytest.mark.parametrize(("column", "type_name", "kind", "minimum"), WIDTHS)
def test_the_minimum_raises_spark_overflow_under_ansi(
    spark_with_warehouse, column: str, type_name: str, kind: str, minimum: str
) -> None:
    spark = _seeded(spark_with_warehouse, "true")
    with pytest.raises(Exception, match=rf"\[ARITHMETIC_OVERFLOW\] {kind} overflow"):
        spark.sql(f"SELECT id, -{column} FROM {TYPED} WHERE id = 1").collect()


@pytest.mark.parametrize(("column", "type_name", "kind", "minimum"), WIDTHS)
def test_the_minimum_wraps_and_keeps_its_type_without_ansi(
    spark_with_warehouse, column: str, type_name: str, kind: str, minimum: str
) -> None:
    spark = _seeded(spark_with_warehouse, "false")
    frame = spark.sql(f"SELECT id, -{column} FROM {TYPED} WHERE id <> 2")
    assert frame.schema.fields[1].dataType.simpleString() == type_name
    assert frame.schema.fields[1].nullable
    assert sorted((row[0], row[1]) for row in frame.collect()) == [(1, int(minimum)), (3, None)]


@pytest.mark.parametrize(
    "negate",
    [
        lambda: -functions.col("k"),
        lambda: functions.negative("k"),
        lambda: functions.negate(functions.col("k")),
    ],
)
def test_dataframe_negations_follow_ansi(spark_with_warehouse, negate) -> None:
    spark = _seeded(spark_with_warehouse, "true")
    frame = spark.table("mem.ns.s").where("id = 1").select(negate())
    assert frame.columns == ["negative(k)"]
    with pytest.raises(Exception, match=r"\[ARITHMETIC_OVERFLOW\] integer overflow"):
        frame.collect()
    spark.conf.set("spark.sql.ansi.enabled", "false")
    wrapped = spark.table("mem.ns.s").where("id = 1").select(negate())
    assert [row[0] for row in wrapped.collect()] == [-2147483648]


@pytest.mark.parametrize(
    ("sql", "minimum"),
    [
        ("SELECT -a FROM (SELECT -2147483648 AS a)", -2147483648),
        ("SELECT -a FROM (SELECT -9223372036854775808 AS a)", -9223372036854775808),
        ("SELECT -a FROM (SELECT CAST(-128 AS TINYINT) AS a)", -128),
        ("SELECT -(-2147483648)", -2147483648),
    ],
)
def test_a_folded_minimum_wraps_without_ansi_and_raises_under_it(
    spark_with_warehouse, sql: str, minimum: int
) -> None:
    spark = _seeded(spark_with_warehouse, "false")
    assert [row[0] for row in spark.sql(sql).collect()] == [minimum]
    spark.conf.set("spark.sql.ansi.enabled", "true")
    with pytest.raises(Exception, match="ARITHMETIC_OVERFLOW"):
        spark.sql(sql).collect()


def test_negation_identities_reach_spark_rows_in_the_dataframe_api(spark_with_warehouse) -> None:
    spark = _seeded(spark_with_warehouse, "true")
    a = functions.col("a")
    rows = spark.table("mem.ns.u").select("id", (-a).bitwiseAND(a)).collect()
    assert sorted((row[0], row[1]) for row in rows) == list(
        zip(range(1, 7), IDENTITIES[0][1], strict=True)
    )


def test_a_refused_insert_changes_nothing(spark_with_warehouse) -> None:
    spark = _seeded(spark_with_warehouse, "true")
    spark.sql("CREATE TABLE mem.ns.t3 (id INT, v INT)")
    spark.sql("INSERT INTO mem.ns.t3 VALUES (9, 9)")
    with pytest.raises(Exception, match=r"\[ARITHMETIC_OVERFLOW\] integer overflow"):
        spark.sql("INSERT INTO mem.ns.t3 SELECT id, -k FROM mem.ns.s").collect()
    assert [tuple(row) for row in spark.table("mem.ns.t3").collect()] == [(9, 9)]


def test_unaliased_names_do_not_show_the_internal_function(spark_with_warehouse) -> None:
    spark = _seeded(spark_with_warehouse, "true")
    columns = spark.sql("SELECT -a, -(a + b), abs(-a) FROM mem.ns.u").columns
    columns += spark.table("mem.ns.u").selectExpr("-a", "-(a + b)", "- a").columns
    columns += spark.table("mem.ns.u").select(functions.expr("-a")).columns
    assert len(columns) == 7
    assert all("__repark_spark_int_" not in name for name in columns)
