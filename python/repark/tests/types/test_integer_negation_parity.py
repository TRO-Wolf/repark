from __future__ import annotations

import pytest

from repark import ReparkSession
from repark.spark import functions

TYPED = "(SELECT id, CAST(a AS TINYINT) AS a, CAST(b AS SMALLINT) AS b, k, x FROM mem.ns.s) q"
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
        "INSERT INTO mem.ns.u VALUES (1, 1, 0), (2, 2, 1), (3, 3, 2), "
        "(4, 4, 5), (5, -7, 3), (6, 0, 6)"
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
    columns += spark.table("mem.ns.u").selectExpr("-a", "-(a + b)").columns
    columns += spark.table("mem.ns.u").select(functions.expr("-a")).columns
    assert len(columns) == 6
    assert all("__repark_spark_int_" not in name for name in columns)


SEVEN = "(1, 1, 0), (2, 2, 1), (3, 3, 2), (4, 4, 5), (5, -7, 3), (6, 0, 6), (7, 12, 10)"
ROLLED = [(-12, 1), (-4, 1), (-3, 1), (-2, 1), (-1, 1), (0, 1), (7, 1), (None, 7)]


def _src(spark: ReparkSession) -> ReparkSession:
    spark.conf.set("spark.sql.ansi.enabled", "true")
    spark.sql("CREATE TABLE mem.ns.src (id INT NOT NULL, a INT NOT NULL, b INT NOT NULL)")
    spark.sql(f"INSERT INTO mem.ns.src VALUES {SEVEN}")
    return spark


def _ordered(rows) -> list[tuple]:
    return sorted(
        (tuple(row) for row in rows),
        key=lambda row: [(value is None, 0 if value is None else value) for value in row],
    )


@pytest.mark.parametrize(("column", "type_name", "kind", "minimum"), WIDTHS)
def test_the_negative_function_raises_spark_overflow_at_the_minimum(
    spark_with_warehouse, column: str, type_name: str, kind: str, minimum: str
) -> None:
    spark = _seeded(spark_with_warehouse, "true")
    with pytest.raises(Exception, match=rf"\[ARITHMETIC_OVERFLOW\] {kind} overflow"):
        spark.sql(f"SELECT id, negative({column}) FROM {TYPED} WHERE id = 1").collect()


@pytest.mark.parametrize(
    "select",
    [
        lambda frame: frame.select(functions.expr("negative(k)")),
        lambda frame: frame.selectExpr("negative(x)"),
    ],
)
def test_negative_in_dataframe_text_raises_spark_overflow(spark_with_warehouse, select) -> None:
    spark = _seeded(spark_with_warehouse, "true")
    with pytest.raises(Exception, match=r"\[ARITHMETIC_OVERFLOW\] (integer|long) overflow"):
        select(spark.table("mem.ns.s").where("id = 1")).collect()


def test_the_negative_function_wraps_without_ansi(spark_with_warehouse) -> None:
    spark = _seeded(spark_with_warehouse, "false")
    row = spark.sql("SELECT negative(k), negative(x) FROM mem.ns.s WHERE id = 1").collect()[0]
    assert (row[0], row[1]) == (-2147483648, -9223372036854775808)


@pytest.mark.parametrize("grouping", ["ROLLUP(-a)", "CUBE(-a)", "-a WITH ROLLUP"])
def test_a_grouping_set_over_a_negation_answers_spark_rows(
    spark_with_warehouse, grouping: str
) -> None:
    frame = _src(spark_with_warehouse).sql(
        f"SELECT -a, count(*) FROM mem.ns.src GROUP BY {grouping}"
    )
    assert all("__repark_spark_int_" not in name for name in frame.columns)
    assert _ordered(frame.collect()) == ROLLED


def test_grouping_sets_union_and_the_dataframe_rollup_answer_spark_rows(
    spark_with_warehouse,
) -> None:
    spark = _src(spark_with_warehouse)
    sets = spark.sql(
        "SELECT -a, b, count(*) FROM mem.ns.src GROUP BY GROUPING SETS ((-a, b), (-a), ())"
    ).collect()
    pairs = [(-1, 0), (-12, 10), (-2, 1), (-3, 2), (-4, 5), (0, 6), (7, 3)]
    expected = [(a, b, 1) for a, b in pairs] + [(a, None, 1) for a, _ in pairs] + [(None, None, 7)]
    assert _ordered(sets) == _ordered(expected)
    rolled = spark.table("mem.ns.src").rollup(-functions.col("a")).count().collect()
    assert _ordered(rolled) == ROLLED
    union = spark.sql("SELECT -a FROM mem.ns.src UNION SELECT -b FROM mem.ns.src").collect()
    assert sorted(row[0] for row in union) == [-12, -10, -6, -5, -4, -3, -2, -1, 0, 7]


LAMBDA_ROWS = (
    "(1, 1, 0, 3, array(1, 2), array(1, NULL)), (2, -7, 5, 6, array(-7, 0, 4), array(NULL, -3)), "
    "(3, 4, 2, NULL, NULL, array(4))"
)
LAMBDA_SQL = [
    ("transform(array(a, b), y -> (-y) & y)", [(1, [1, 0]), (2, [1, 1]), (3, [4, 2])]),
    ("transform(array(a, b), y -> (-y) | y)", [(1, [-1, 0]), (2, [-1, -1]), (3, [-4, -2])]),
    ("transform(array(a, b), y -> (-y) ^ y)", [(1, [-2, 0]), (2, [-2, -2]), (3, [-8, -4])]),
    ("transform(array(a, b), y -> -(y & z))", [(1, [-1, 0]), (2, [0, -4]), (3, [None, None])]),
    ("transform(array(a, b), y -> -(y | z))", [(1, [-3, -3]), (2, [1, -7]), (3, [None, None])]),
    ("zip_with(arr, arr, (y, z) -> -(y & z))", [(1, [-1, -2]), (2, [7, 0, -4]), (3, None)]),
]


def _lambda_source(spark: ReparkSession) -> ReparkSession:
    spark.conf.set("spark.sql.ansi.enabled", "true")
    spark.sql(
        "CREATE TABLE mem.ns.w (id INT, a INT NOT NULL, b INT NOT NULL, z INT, arr ARRAY<INT>, "
        "arrn ARRAY<INT>)"
    )
    spark.sql(f"INSERT INTO mem.ns.w VALUES {LAMBDA_ROWS}")
    return spark


def _lists(rows) -> list[tuple]:
    return sorted((row[0], None if row[1] is None else list(row[1])) for row in rows)


@pytest.mark.parametrize(("call", "spark_rows"), LAMBDA_SQL)
def test_a_lambda_identity_the_simplifier_rewrites_answers_spark_rows(
    spark_with_warehouse, call: str, spark_rows: list[tuple]
) -> None:
    spark = _lambda_source(spark_with_warehouse)
    assert _lists(spark.sql(f"SELECT id, {call} FROM mem.ns.w").collect()) == spark_rows


def test_a_dataframe_lambda_identity_answers_spark_rows_over_any_array(
    spark_with_warehouse,
) -> None:
    spark = _lambda_source(spark_with_warehouse)
    frame = spark.table("mem.ns.w")
    nullable = frame.select("id", functions.transform("arr", lambda y: (-y).bitwiseAND(y)))
    assert _lists(nullable.collect()) == [(1, [1, 2]), (2, [1, 0, 4]), (3, None)]
    holes = frame.select("id", functions.transform("arrn", lambda y: (-y).bitwiseXOR(y)))
    assert _lists(holes.collect()) == [(1, [-2, None]), (2, [None, -2]), (3, [-8])]
    kept = frame.select(
        "id", functions.filter(functions.array("a", "b"), lambda y: (-y).bitwiseAND(y) != 0)
    )
    assert _lists(kept.collect()) == [(1, [1]), (2, [-7, 5]), (3, [4, 2])]
    folded = frame.select(
        "id",
        functions.aggregate(
            functions.array("a", "b"),
            functions.lit(0),
            lambda acc, y: acc + (-(y.bitwiseOR(functions.col("z")))),
        ),
    )
    assert sorted(tuple(row) for row in folded.collect()) == [(1, -6), (2, -6), (3, None)]


def test_the_negative_function_keeps_its_name_on_every_door(spark_with_warehouse) -> None:
    spark = _seeded(spark_with_warehouse, "true")
    frame = spark.table("mem.ns.u")
    assert frame.selectExpr("negative(a)", "NEGATIVE(b)", "negative(-a)").columns == [
        "negative(a)",
        "negative(b)",
        "negative((- a))",
    ]
    assert frame.select(functions.negative(functions.col("a"))).columns == ["negative(a)"]
    assert frame.select(-functions.col("a")).columns == ["negative(a)"]


def test_a_plain_lambda_negation_and_an_outer_operand_answer_spark_rows(
    spark_with_warehouse,
) -> None:
    spark = _src(spark_with_warehouse)
    plain = spark.sql("SELECT id, transform(array(a), y -> -y) FROM mem.ns.src").collect()
    assert sorted((row[0], list(row[1])) for row in plain) == [
        (1, [-1]),
        (2, [-2]),
        (3, [-3]),
        (4, [-4]),
        (5, [7]),
        (6, [0]),
        (7, [-12]),
    ]
    outer = spark.sql("SELECT id, transform(array(a), y -> (-a) & a) FROM mem.ns.src").collect()
    assert sorted((row[0], list(row[1])) for row in outer) == [
        (1, [1]),
        (2, [2]),
        (3, [1]),
        (4, [4]),
        (5, [1]),
        (6, [0]),
        (7, [4]),
    ]


@pytest.mark.parametrize(("column", "type_name", "kind", "minimum"), WIDTHS)
@pytest.mark.parametrize("body", ["-y", "negative(y)"])
def test_lambda_negation_obeys_ansi_on_reads_and_writes(
    spark_with_warehouse: ReparkSession,
    column: str,
    type_name: str,
    kind: str,
    minimum: str,
    body: str,
) -> None:
    spark = _seeded(spark_with_warehouse, "true")
    query = f"SELECT id, element_at(transform(array({column}), y -> {body}), 1) AS v FROM {TYPED}"
    spark.sql("CREATE TABLE mem.ns.target (id INT, v BIGINT)").collect()
    spark.sql("INSERT INTO mem.ns.target VALUES (9, 99)").collect()
    for statement in (
        query,
        f"INSERT INTO mem.ns.target {query}",
        f"INSERT OVERWRITE mem.ns.target {query}",
    ):
        with pytest.raises(Exception, match=rf"\[ARITHMETIC_OVERFLOW\] {kind} overflow"):
            spark.sql(statement).collect()
        assert [tuple(row) for row in spark.table("mem.ns.target").collect()] == [(9, 99)]
    spark.conf.set("spark.sql.ansi.enabled", "false")
    result = spark.sql(query)
    assert result.schema.fields[1].dataType.simpleString() == type_name
    expected = [(1, int(minimum)), (2, int(minimum) + 1), (3, None)]
    assert sorted(map(tuple, result.collect())) == expected
    spark.sql(f"INSERT INTO mem.ns.target {query}").collect()
    assert sorted(map(tuple, spark.table("mem.ns.target").collect())) == [*expected, (9, 99)]


@pytest.mark.parametrize("body", ["(-y) & y", "-(y | 0)", "-(-y)"])
def test_lambda_bitwise_and_nested_negations_keep_overflow(
    spark_with_warehouse: ReparkSession, body: str
) -> None:
    spark = _seeded(spark_with_warehouse, "true")
    query = f"SELECT transform(array(k), y -> {body}) FROM mem.ns.s WHERE id = 1"
    with pytest.raises(Exception, match=r"\[ARITHMETIC_OVERFLOW\] integer overflow"):
        spark.sql(query).collect()
    spark.conf.set("spark.sql.ansi.enabled", "false")
    assert list(spark.sql(query).collect()[0][0]) == [-2147483648]


def test_dataframe_lambda_negation_obeys_ansi(spark_with_warehouse: ReparkSession) -> None:
    spark = _seeded(spark_with_warehouse, "true")
    data = spark.table("mem.ns.s").where("id = 1")
    for negate in (lambda x: -x, functions.negative):
        spark.conf.set("spark.sql.ansi.enabled", "true")
        with pytest.raises(Exception, match=r"\[ARITHMETIC_OVERFLOW\] integer overflow"):
            data.select(functions.transform(functions.array("k"), negate)).collect()
        spark.conf.set("spark.sql.ansi.enabled", "false")
        wrapped = data.select(functions.transform(functions.array("k"), negate))
        assert list(wrapped.collect()[0][0]) == [-2147483648]


@pytest.mark.parametrize(("start", "end"), [("true", "false"), ("false", "true")])
def test_writer_negates_only_the_outer_column_projection_in_writer_mode(
    spark_with_warehouse: ReparkSession, start: str, end: str
) -> None:
    spark = _seeded(spark_with_warehouse, start)
    source = spark.table("mem.ns.s").where("id = 1")
    early = source.select((-functions.col("k")).alias("v"))
    array = functions.transform(functions.array("k"), lambda x: -x)
    transformed = source.select(functions.element_at(array, 1).alias("v"))
    sql = spark.sql("SELECT -k AS v FROM mem.ns.s WHERE id = 1")
    parsed = source.select(functions.expr("-k").alias("v"))
    named = spark.sql("SELECT negative(k) AS v FROM mem.ns.s WHERE id = 1")
    composed = source.select((-functions.expr("-k")).alias("v"))
    column = source.select((-functions.expr("k")).alias("v"))
    inner = early.select("v")
    spark.conf.set("spark.sql.ansi.enabled", end)
    late = source.select(functions.negative("k").alias("v"))
    for label, frame, mode in [
        ("early", early, end),
        ("late", late, end),
        ("transformed", transformed, end),
        ("parsed", parsed, start),
        ("named", named, end),
        ("composed", composed, "true"),
        ("column", column, end),
        ("inner", inner, start),
        ("sql", sql, start),
    ]:
        table = f"mem.ns.result_{label}"
        spark.sql(f"CREATE TABLE {table} (v INT)").collect()
        spark.sql(f"INSERT INTO {table} VALUES (99)").collect()
        if mode == "true":
            with pytest.raises(Exception, match=r"\[ARITHMETIC_OVERFLOW\] integer overflow"):
                frame.writeTo(table).append()
            expected = [99]
        else:
            frame.writeTo(table).append()
            expected = [-2147483648, 99]
        assert sorted(row[0] for row in spark.table(table).collect()) == expected, label
    if start == "true":
        with pytest.raises(Exception, match=r"\[ARITHMETIC_OVERFLOW\] integer overflow"):
            early.collect()
        assert late.collect()[0][0] == -2147483648
    else:
        assert early.collect()[0][0] == -2147483648
        with pytest.raises(Exception, match=r"\[ARITHMETIC_OVERFLOW\] integer overflow"):
            late.collect()


@pytest.mark.parametrize(("start", "end"), [("true", "false"), ("false", "true")])
def test_filter_negation_captures_new_mode_without_changing_the_input(
    spark_with_warehouse: ReparkSession, start: str, end: str
) -> None:
    spark = _seeded(spark_with_warehouse, start)
    source = spark.sql("SELECT k FROM mem.ns.s WHERE id = 1")
    early = source.where(-functions.col("k") < 0)
    spark.conf.set("spark.sql.ansi.enabled", end)
    late = source.where(-functions.col("k") < 0)
    for frame, mode in [(early, start), (late, end)]:
        if mode == "true":
            with pytest.raises(Exception, match=r"\[ARITHMETIC_OVERFLOW\] integer overflow"):
                frame.collect()
        else:
            assert [row[0] for row in frame.collect()] == [-2147483648]
    spark.sql("CREATE TABLE mem.ns.filtered (k INT)").collect()
    if end == "true":
        with pytest.raises(Exception, match=r"\[ARITHMETIC_OVERFLOW\] integer overflow"):
            early.writeTo("mem.ns.filtered").append()
        assert spark.table("mem.ns.filtered").collect() == []
    else:
        early.writeTo("mem.ns.filtered").append()
        assert [row[0] for row in spark.table("mem.ns.filtered").collect()] == [-2147483648]
