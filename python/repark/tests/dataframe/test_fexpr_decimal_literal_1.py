from __future__ import annotations

import json
from collections.abc import Iterator
from decimal import Decimal
from pathlib import Path
from typing import Any

import _fexpr_decimal_literal_1_cells as cells
import pyarrow as pa
import pytest

import repark
from repark import ReparkSession
from repark import functions as sf
from repark._native import PyReparkSession
from repark.spark.session import _reset_active_session_for_tests

ORACLE = json.loads(
    Path(__file__).with_name("fexpr_decimal_literal_1_spark_oracle.json").read_text()
)
MODES = ("true", "false")


@pytest.fixture(params=MODES)
def door(request: pytest.FixtureRequest, tmp_path: Path) -> Iterator[tuple[str, Any, str]]:
    path = cells.write_frame(tmp_path / "frame.parquet")
    _reset_active_session_for_tests()
    session = (
        ReparkSession.builder.appName("test-fexpr-decimal-literal-1")
        .config("spark.sql.ansi.enabled", request.param)
        .getOrCreate()
    )
    session.read.parquet(path).createOrReplaceTempView("fexpr_decimal")
    yield request.param, session, path
    session.stop()
    _reset_active_session_for_tests()


def differences(found: dict[str, Any], want: dict[str, Any]) -> list[tuple[str, Any, Any]]:
    out = []
    for key, expected in want.items():
        answer = found[key]
        same = "error" in answer if "error" in expected else answer == expected
        if not same:
            out.append((key, answer, expected))
    return out


def test_the_oracle_holds_every_cell_in_both_modes() -> None:
    expected = {f"{kind}/{text}" for kind, items in cells.texts().items() for text in items}
    expected |= {f"filter/{text}" for text in cells.texts()["predicate"]}
    assert ORACLE["spark"] == "4.1.2"
    for mode in MODES:
        assert set(ORACLE["cells"][mode]) == expected


def test_expression_text_answers_as_spark(door: tuple[str, Any, str]) -> None:
    mode, session, path = door
    assert differences(cells.measure(session, sf, path), ORACLE["cells"][mode]) == []


def test_generated_literals_answer_as_the_sql_door(door: tuple[str, Any, str]) -> None:
    _, session, _ = door
    texts = cells.generated()
    assert len(texts) > 500
    unlike = []
    for start in range(0, len(texts), 48):
        chunk = texts[start : start + 48]
        columns = [sf.expr(text).alias(f"c{index}") for index, text in enumerate(chunk)]
        listed = ", ".join(f"{text} AS c{index}" for index, text in enumerate(chunk))
        mine = session.range(1).select(*columns).toArrow()
        theirs = session.sql(f"SELECT {listed}").toArrow()
        for index, text in enumerate(chunk):
            left, right = mine.column(index), theirs.column(index)
            if left.type != right.type or repr(left.to_pylist()) != repr(right.to_pylist()):
                unlike.append((text, left.type, left.to_pylist(), right.type, right.to_pylist()))
    assert unlike == []


def test_the_arrow_path_exports_the_decimal_type(door: tuple[str, Any, str]) -> None:
    _, session, _ = door
    table = (
        session.table("fexpr_decimal")
        .select(
            sf.expr("1.25").alias("a"),
            sf.expr("d * 1.1").alias("b"),
            sf.expr("0.1 + 0.2").alias("c"),
            sf.expr("f * 1.1").alias("e"),
        )
        .toArrow()
    )
    assert table.schema.types == [
        pa.decimal128(3, 2),
        pa.decimal128(13, 3),
        pa.decimal128(2, 1),
        pa.float64(),
    ]
    assert table.column("b").to_pylist()[0] == Decimal("0.330")
    assert [field.metadata for field in table.schema] == [None] * 4
    frame = session.table("fexpr_decimal").select(sf.expr("1.25").alias("a"))
    assert frame.schema["a"].metadata == {}


def test_every_dataframe_seat_types_the_literal_alike(
    door: tuple[str, Any, str],
) -> None:
    _, session, _ = door
    source = session.table("fexpr_decimal")
    condition = sf.expr("d = 0.1 + 0.2")
    assert [row["id"] for row in source.filter(condition).collect()] == [1]
    assert [row["id"] for row in source.where(sf.expr("db = 0.1 + 0.2")).collect()] == [1]
    assert [row["id"] for row in source.filter("d = 0.1 + 0.2").collect()] == [1]
    assert [row["id"] for row in source.filter("db = 0.1 + 0.2").collect()] == [1]
    joined = source.alias("l").join(source.alias("r"), sf.expr("l.d = r.d + 0.2"))
    assert [row[0] for row in joined.select("l.id").collect()] == [1]
    frames = {
        "withColumn": source.select("d").withColumn("v", sf.expr("d * 1.1")),
        "selectExpr": source.selectExpr("d * 1.1 AS v"),
        "operator": source.select((sf.col("d") * sf.expr("1.1")).alias("v")),
        "groupBy": source.groupBy(sf.expr("d * 1.1").alias("v")).count().select("v"),
        "agg": source.agg(sf.max(sf.expr("d * 1.1")).alias("v")),
        "aggregate text": source.agg(sf.expr("max(d * 1.1)").alias("v")),
        "union": source.select(sf.expr("d * 1.1").alias("v")).union(source.selectExpr("d * 1.1")),
    }
    types = {name: frame.schema["v"].dataType.simpleString() for name, frame in frames.items()}
    assert set(types.values()) == {"decimal(13,3)"}, types
    ordered = source.orderBy(sf.expr("abs(d - 0.25)").desc()).select("id").collect()
    assert [row["id"] for row in ordered][:2] == [4, 3]


NATIVE_ROWS = (
    "SELECT * FROM (VALUES (1, CAST(0.3 AS DOUBLE), CAST(0.3 AS DECIMAL(10,2)), '0.3'), "
    "(2, CAST('0.30000000000000004' AS DOUBLE), CAST(0.1 AS DECIMAL(10,2)), '0.30')) "
    "AS t(id, db, d, s)"
)
NATIVE_TEXTS = (
    "1.25",
    "0.1 + 0.2",
    "1.0 / 3",
    "db = 0.3",
    "db = 0.1 + 0.2",
    "db IN (0.1, 0.3)",
    "db BETWEEN 0.1 AND 0.3",
    "CASE db WHEN 0.3 THEN 'a' ELSE 'b' END",
    "coalesce(db, 0.5)",
    "d * 1.1",
    "s = 0.3",
    "db IN (SELECT 0.1 + 0.2)",
    "(SELECT max(v) FROM (VALUES (1.5), (2.25)) AS t(v))",
)


@pytest.fixture
def native() -> Iterator[Any]:
    previous = getattr(repark, "_ANSI_NATIVE", None)
    repark._ANSI_NATIVE = PyReparkSession.native()
    try:
        yield repark
    finally:
        repark._ANSI_NATIVE = previous


@pytest.mark.parametrize("text", NATIVE_TEXTS)
def test_a_native_frame_reads_the_text_as_the_native_sql_does(native: Any, text: str) -> None:
    if " IN (SELECT" in text:
        mine = native.sql(NATIVE_ROWS).filter(sf.expr(text)).select("id").toArrow()
        theirs = native.sql(f"SELECT id FROM ({NATIVE_ROWS}) q WHERE {text}").toArrow()
    else:
        mine = native.sql(NATIVE_ROWS).select(sf.expr(text).alias("v")).toArrow()
        theirs = native.sql(f"SELECT {text} AS v FROM ({NATIVE_ROWS}) q").toArrow()
    assert mine.schema.types == theirs.schema.types
    assert repr(mine.column(0).to_pylist()) == repr(theirs.column(0).to_pylist())


def test_one_column_serves_both_doors(door: tuple[str, Any, str], native: Any) -> None:
    _, session, _ = door
    kept = sf.expr("db = 0.3")
    scaled = (sf.col("d") * sf.expr("1.1")).alias("v")
    rows = NATIVE_ROWS.replace("SELECT * FROM", "SELECT id, db, d FROM")
    spark_frame, native_frame = session.sql(rows), native.sql(rows)
    for frame in (spark_frame, native_frame, spark_frame):
        assert [row["id"] for row in frame.filter(kept).collect()] == [1]
    assert spark_frame.select(scaled).schema["v"].dataType.simpleString() == "decimal(13,3)"
    assert native_frame.select(scaled).schema["v"].dataType.simpleString() == "double"
