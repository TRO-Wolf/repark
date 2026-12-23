from __future__ import annotations

from datetime import UTC, date, datetime
from decimal import Decimal
from typing import Any, NamedTuple

import pyarrow as pa

REFERENCE_REPOSITORY = "TRO-Wolf/repark-dotnet"
REFERENCE_COMMIT = "6b02c65fe311aa1312b0126fbeed490499bb05f1"
REFERENCE_FILES = (
    "python/qengine/_display.py",
    "python/qengine/dataframe.py",
    "python/qengine/spark/sql/dataframe.py",
    "python/qengine/spark/sql/row.py",
    "python/qengine/spark/sql/types.py",
)
PROOF_CASES = (
    "spark_strings",
    "spark_integers",
    "spark_doubles",
    "spark_timestamps",
    "spark_nested",
    "spark_nulls",
    "spark_rows_25",
    "spark_error",
    "native_structs",
    "native_timestamps",
)


class Case(NamedTuple):
    name: str
    door: str
    query: str
    schema: list[pa.Field]
    rows: list[tuple[Any, ...]]
    types: list[str] | None = None
    drop: tuple[str, ...] = ()
    builder: tuple[tuple[str, str], ...] = ()
    error: str | None = None
    closed: bool = False


def _field(name: str, dtype: pa.DataType, nullable: bool = False) -> pa.Field:
    return pa.field(name, dtype, nullable)


def _list(dtype: pa.DataType, name: str = "element") -> pa.DataType:
    return pa.list_(pa.field(name, dtype, True))


def _map(key: pa.DataType, value: pa.DataType) -> pa.DataType:
    return pa.map_(key, pa.field("value", value, True))


def _struct(*fields: tuple[str, pa.DataType]) -> pa.DataType:
    return pa.struct([pa.field(name, dtype, True) for name, dtype in fields])


def no_columns(count: int) -> pa.Table:
    empty = pa.array([{} for _ in range(count)], type=pa.struct([]))
    return pa.Table.from_batches([pa.RecordBatch.from_struct_array(empty)])


def table(case: Case) -> pa.Table:
    if not case.schema:
        return no_columns(len(case.rows))
    schema = pa.schema(case.schema)
    records = [dict(zip(schema.names, row, strict=True)) for row in case.rows]
    return pa.Table.from_pylist(records, schema=schema)


_STRING_NAMES = ("s", "html", "quote", "long_text", "twenty", "twenty_one", "unicode", "empty")
_STRING_VALUES = (
    "plain",
    '<b>Tom & "Jerry"</b>',
    "it's",
    "abcdefghijklmnopqrstuvwxyz0123456789",
    "exactly twenty chars",
    "abcdefghijklmnopqrstu",
    "héllo wörld ✓ ünïcödé ok",
    "",
)
_STRING_SELECT = (
    "SELECT 'plain' AS s, '<b>Tom & \"Jerry\"</b>' AS html, {quote} AS quote, "
    "'abcdefghijklmnopqrstuvwxyz0123456789' AS long_text, 'exactly twenty chars' AS twenty, "
    "'abcdefghijklmnopqrstu' AS twenty_one, 'héllo wörld ✓ ünïcödé ok' AS unicode, '' AS empty"
)
_SPARK_STRINGS = _STRING_SELECT.format(quote='"it\'s"') + ", 'a\\nb' AS newline"
_SPARK_STRING_SCHEMA = [_field(name, pa.string()) for name in (*_STRING_NAMES, "newline")]
_SPARK_STRING_ROWS = [(*_STRING_VALUES, "a\nb")]
_SPARK_STRING_TYPES = ["string"] * 9
_LTZ = pa.timestamp("us", "UTC")
_NTZ = pa.timestamp("us")
_INT_PAIR = _struct(("a", pa.int32()), ("b", pa.string()))
_LONG_PAIR = _struct(("a", pa.int64()), ("b", pa.string()))
_DIVIDE_BY_ZERO = (
    "Execution error: [DIVIDE_BY_ZERO] Division by zero. Use try_divide to tolerate divisor "
    'being 0 and return NULL instead. If necessary set "spark.sql.ansi.enabled" to "false" to '
    "bypass this error. (ArithmeticException)"
)


def _ids(door: str, count: int) -> Case:
    query = f"SELECT id FROM range({count})" if door == "spark" else f"SELECT * FROM range({count})"
    return Case(
        name=f"{door}_rows_{count}",
        door=door,
        query=query,
        schema=[_field("id", pa.int64())],
        rows=[(index,) for index in range(count)],
        types=["bigint"] if door == "spark" else None,
    )


def _wide(door: str) -> Case:
    dtype = pa.int32() if door == "spark" else pa.int64()
    return Case(
        name=f"{door}_columns_30",
        door=door,
        query="SELECT " + ", ".join(f"{index} AS c{index}" for index in range(30)),
        schema=[_field(f"c{index}", dtype) for index in range(30)],
        rows=[tuple(range(30))],
        types=["int"] * 30 if door == "spark" else None,
    )


def _spark_strings(name: str, builder: tuple[tuple[str, str], ...] = ()) -> Case:
    return Case(
        name=name,
        door="spark",
        query=_SPARK_STRINGS,
        schema=_SPARK_STRING_SCHEMA,
        rows=_SPARK_STRING_ROWS,
        types=_SPARK_STRING_TYPES,
        builder=builder,
    )


def _spark_ids(name: str, count: int, builder: tuple[tuple[str, str], ...]) -> Case:
    return _ids("spark", count)._replace(name=name, builder=builder)


SPARK_CASES: tuple[Case, ...] = (
    _spark_strings("spark_strings"),
    Case(
        name="spark_html_names",
        door="spark",
        query='SELECT 1 AS `<a&b>`, 2 AS `"quoted"`, 3 AS `it\'s`',
        schema=[
            _field("<a&b>", pa.int32()),
            _field('"quoted"', pa.int32()),
            _field("it's", pa.int32()),
        ],
        rows=[(1, 2, 3)],
        types=["int", "int", "int"],
    ),
    Case(
        name="spark_integers",
        door="spark",
        query=(
            "SELECT CAST(-128 AS TINYINT) AS tiny, CAST(-32768 AS SMALLINT) AS small, "
            "CAST(-2147483648 AS INT) AS regular, 9223372036854775807 AS big"
        ),
        schema=[
            _field("tiny", pa.int8()),
            _field("small", pa.int16()),
            _field("regular", pa.int32()),
            _field("big", pa.int64()),
        ],
        rows=[(-128, -32768, -2147483648, 9223372036854775807)],
        types=["tinyint", "smallint", "int", "bigint"],
    ),
    Case(
        name="spark_decimals",
        door="spark",
        query=(
            "SELECT CAST(1.5 AS DECIMAL(10,2)) AS d, CAST(-0.001 AS DECIMAL(5,3)) AS small, "
            "CAST('12345678901234567890.123456789' AS DECIMAL(38,9)) AS wide, "
            "CAST(0 AS DECIMAL(10,0)) AS zero, 1.5 AS lit"
        ),
        schema=[
            _field("d", pa.decimal128(10, 2)),
            _field("small", pa.decimal128(5, 3)),
            _field("wide", pa.decimal128(38, 9), True),
            _field("zero", pa.decimal128(10, 0)),
            _field("lit", pa.decimal128(2, 1)),
        ],
        rows=[
            (
                Decimal("1.50"),
                Decimal("-0.001"),
                Decimal("12345678901234567890.123456789"),
                Decimal("0"),
                Decimal("1.5"),
            )
        ],
        types=["decimal(10,2)", "decimal(5,3)", "decimal(38,9)", "decimal(10,0)", "decimal(2,1)"],
    ),
    Case(
        name="spark_doubles",
        door="spark",
        query=(
            "SELECT CAST(1.5 AS DOUBLE) AS d, CAST('NaN' AS DOUBLE) AS nan, "
            "CAST('Infinity' AS DOUBLE) AS inf, CAST('-Infinity' AS DOUBLE) AS ninf, "
            "-0.0D AS nzero, 1e20D AS big, 1e-7D AS tiny, 0.1D + 0.2D AS sum, "
            "123456789012.5D AS wide"
        ),
        schema=[
            _field("d", pa.float64()),
            _field("nan", pa.float64(), True),
            _field("inf", pa.float64(), True),
            _field("ninf", pa.float64(), True),
            _field("nzero", pa.float64()),
            _field("big", pa.float64()),
            _field("tiny", pa.float64()),
            _field("sum", pa.float64()),
            _field("wide", pa.float64()),
        ],
        rows=[
            (
                1.5,
                float("nan"),
                float("inf"),
                float("-inf"),
                -0.0,
                1e20,
                1e-07,
                0.30000000000000004,
                123456789012.5,
            )
        ],
        types=["double"] * 9,
    ),
    Case(
        name="spark_floats",
        door="spark",
        query=(
            "SELECT CAST(1.1 AS FLOAT) AS f, CAST('NaN' AS FLOAT) AS nan, "
            "CAST('Infinity' AS FLOAT) AS inf, CAST('-Infinity' AS FLOAT) AS ninf, "
            "CAST(1e20 AS FLOAT) AS big, CAST(0.5 AS FLOAT) AS half"
        ),
        schema=[
            _field("f", pa.float32()),
            _field("nan", pa.float32(), True),
            _field("inf", pa.float32(), True),
            _field("ninf", pa.float32(), True),
            _field("big", pa.float32()),
            _field("half", pa.float32()),
        ],
        rows=[(1.1, float("nan"), float("inf"), float("-inf"), 1e20, 0.5)],
        types=["float"] * 6,
    ),
    Case(
        name="spark_booleans",
        door="spark",
        query="SELECT true AS t, false AS f",
        schema=[_field("t", pa.bool_()), _field("f", pa.bool_())],
        rows=[(True, False)],
        types=["boolean", "boolean"],
    ),
    Case(
        name="spark_dates",
        door="spark",
        query=(
            "SELECT DATE '2024-01-02' AS d, DATE '0001-01-01' AS first, DATE '9999-12-31' AS last"
        ),
        schema=[
            _field("d", pa.date32()),
            _field("first", pa.date32()),
            _field("last", pa.date32()),
        ],
        rows=[(date(2024, 1, 2), date(1, 1, 1), date(9999, 12, 31))],
        types=["date", "date", "date"],
    ),
    Case(
        name="spark_timestamps",
        door="spark",
        query=(
            "SELECT TIMESTAMP '2024-01-02 03:04:05' AS ltz, "
            "TIMESTAMP '2024-01-02 03:04:05.123456' AS ltz_us, "
            "TIMESTAMP_NTZ '2024-01-02 03:04:05' AS ntz, "
            "TIMESTAMP_NTZ '2024-01-02 03:04:05.5' AS ntz_frac"
        ),
        schema=[
            _field("ltz", _LTZ),
            _field("ltz_us", _LTZ),
            _field("ntz", _NTZ),
            _field("ntz_frac", _NTZ),
        ],
        rows=[
            (
                datetime(2024, 1, 2, 3, 4, 5, tzinfo=UTC),
                datetime(2024, 1, 2, 3, 4, 5, 123456, tzinfo=UTC),
                datetime(2024, 1, 2, 3, 4, 5),
                datetime(2024, 1, 2, 3, 4, 5, 500000),
            )
        ],
        types=["timestamp", "timestamp", "timestamp_ntz", "timestamp_ntz"],
    ),
    Case(
        name="spark_timestamps_new_york",
        door="spark",
        query=(
            "SELECT TIMESTAMP '2024-01-02 03:04:05' AS ltz, "
            "TIMESTAMP_NTZ '2024-01-02 03:04:05' AS ntz"
        ),
        schema=[_field("ltz", _LTZ), _field("ntz", _NTZ)],
        rows=[(datetime(2024, 1, 2, 8, 4, 5, tzinfo=UTC), datetime(2024, 1, 2, 3, 4, 5))],
        types=["timestamp", "timestamp_ntz"],
        builder=(("spark.sql.session.timeZone", "America/New_York"),),
    ),
    Case(
        name="spark_binary",
        door="spark",
        query="SELECT CAST('abc' AS BINARY) AS b, X'00FF' AS hex, CAST('' AS BINARY) AS empty",
        schema=[_field("b", pa.binary()), _field("hex", pa.binary()), _field("empty", pa.binary())],
        rows=[(b"abc", b"\x00\xff", b"")],
        types=["binary", "binary", "binary"],
    ),
    Case(
        name="spark_arrays",
        door="spark",
        query=(
            "SELECT array(1, 2, 3) AS ints, array('a', '<b>') AS strs, "
            "array(1, NULL) AS with_null, array() AS empty, "
            "array(array(1), array(2, 3)) AS nested"
        ),
        schema=[
            _field("ints", _list(pa.int32())),
            _field("strs", _list(pa.string())),
            _field("with_null", _list(pa.int32())),
            _field("empty", _list(pa.null())),
            _field("nested", _list(_list(pa.int32()))),
        ],
        rows=[([1, 2, 3], ["a", "<b>"], [1, None], [], [[1], [2, 3]])],
        types=["array<int>", "array<string>", "array<int>", "array<void>", "array<array<int>>"],
    ),
    Case(
        name="spark_maps",
        door="spark",
        query=(
            "SELECT map('a', 1, 'b', 2) AS m, map(1, 'x') AS int_key, "
            "map('k', CAST(NULL AS INT)) AS null_value"
        ),
        schema=[
            _field("m", _map(pa.string(), pa.int32())),
            _field("int_key", _map(pa.int32(), pa.string()), True),
            _field("null_value", _map(pa.string(), pa.int32()), True),
        ],
        rows=[([("a", 1), ("b", 2)], [(1, "x")], [("k", None)])],
        types=["map<string,int>", "map<int,string>", "map<string,int>"],
    ),
    Case(
        name="spark_structs",
        door="spark",
        query=(
            "SELECT named_struct('a', 1, 'b', 'x') AS s, "
            "named_struct('a', CAST(NULL AS INT), 'b', 'y') AS with_null"
        ),
        schema=[_field("s", _INT_PAIR), _field("with_null", _INT_PAIR, True)],
        rows=[({"a": 1, "b": "x"}, {"a": None, "b": "y"})],
        types=["struct<a:int,b:string>", "struct<a:int,b:string>"],
    ),
    Case(
        name="spark_nested",
        door="spark",
        query=(
            "SELECT array(named_struct('a', 1, 'b', 'x')) AS arr_struct, "
            "map('k', array(1, 2)) AS map_arr, "
            "named_struct('ts', TIMESTAMP '2024-01-02 03:04:05', 'd', CAST(1.5 AS DECIMAL(3,1)), "
            "'day', DATE '2024-01-02') AS typed, "
            "array(map('a', 1)) AS arr_map, map(named_struct('a', 1), 'x') AS struct_key"
        ),
        schema=[
            _field("arr_struct", _list(_INT_PAIR)),
            _field("map_arr", _map(pa.string(), _list(pa.int32())), True),
            _field(
                "typed",
                _struct(("ts", _LTZ), ("d", pa.decimal128(3, 1)), ("day", pa.date32())),
                True,
            ),
            _field("arr_map", _list(_map(pa.string(), pa.int32()))),
            _field("struct_key", _map(_struct(("a", pa.int32())), pa.string()), True),
        ],
        rows=[
            (
                [{"a": 1, "b": "x"}],
                [("k", [1, 2])],
                {
                    "ts": datetime(2024, 1, 2, 3, 4, 5, tzinfo=UTC),
                    "d": Decimal("1.5"),
                    "day": date(2024, 1, 2),
                },
                [[("a", 1)]],
                [({"a": 1}, "x")],
            )
        ],
        types=[
            "array<struct<a:int,b:string>>",
            "map<string,array<int>>",
            "struct<ts:timestamp,d:decimal(3,1),day:date>",
            "array<map<string,int>>",
            "map<struct<a:int>,string>",
        ],
    ),
    Case(
        name="spark_nulls",
        door="spark",
        query=(
            "SELECT CAST(NULL AS INT) AS i, CAST(NULL AS STRING) AS s, NULL AS v, "
            "CAST(NULL AS ARRAY<INT>) AS a, CAST(NULL AS MAP<STRING,INT>) AS m"
        ),
        schema=[
            _field("i", pa.int32(), True),
            _field("s", pa.string(), True),
            _field("v", pa.null(), True),
            _field("a", _list(pa.int32(), "item"), True),
            _field("m", _map(pa.string(), pa.int32()), True),
        ],
        rows=[(None, None, None, None, None)],
        types=["int", "string", "void", "array<int>", "map<string,int>"],
    ),
    Case(
        name="spark_empty",
        door="spark",
        query="SELECT id FROM range(5) WHERE id < 0",
        schema=[_field("id", pa.int64())],
        rows=[],
        types=["bigint"],
    ),
    Case(
        name="spark_no_columns",
        door="spark",
        query="SELECT id FROM range(3)",
        schema=[],
        rows=[(), (), ()],
        types=[],
        drop=("id",),
    ),
    _ids("spark", 1)._replace(name="spark_one_row"),
    _ids("spark", 20),
    _ids("spark", 21),
    _ids("spark", 25),
    _wide("spark"),
    Case(
        name="spark_array_key",
        door="spark",
        query="SELECT map(array(1), 'x') AS m",
        schema=[_field("m", _map(_list(pa.int32()), pa.string()))],
        rows=[([([1], "x")],)],
        types=["map<array<int>,string>"],
    ),
    Case(
        name="spark_error",
        door="spark",
        query="SELECT 1/0 AS x",
        schema=[],
        rows=[],
        error=_DIVIDE_BY_ZERO,
    ),
    _spark_ids("spark_closed", 3, ())._replace(closed=True),
    _spark_ids("spark_max_rows_5", 21, (("spark.sql.repl.eagerEval.maxNumRows", "5"),)),
    _spark_ids("spark_max_rows_1", 3, (("spark.sql.repl.eagerEval.maxNumRows", "1"),)),
    _spark_ids("spark_max_rows_25", 25, (("spark.sql.repl.eagerEval.maxNumRows", "25"),)),
    _spark_strings("spark_truncate_5", (("spark.sql.repl.eagerEval.truncate", "5"),)),
    _spark_strings("spark_truncate_2", (("spark.sql.repl.eagerEval.truncate", "2"),)),
    _spark_strings("spark_truncate_0", (("spark.sql.repl.eagerEval.truncate", "0"),)),
    _spark_strings("spark_truncate_40", (("spark.sql.repl.eagerEval.truncate", "40"),)),
    _spark_ids("spark_eager_true", 25, (("spark.sql.repl.eagerEval.enabled", "true"),)),
    _spark_ids("spark_eager_false", 25, (("spark.sql.repl.eagerEval.enabled", "false"),)),
    _spark_ids("spark_eager_false_upper", 25, (("spark.sql.repl.eagerEval.enabled", " FALSE "),)),
    _spark_strings("spark_duckdb_style", (("repark.display.style", "duckdb"),)),
)

NATIVE_CASES: tuple[Case, ...] = (
    Case(
        name="native_strings",
        door="native",
        query=_STRING_SELECT.format(quote="'it''s'"),
        schema=[_field(name, pa.string()) for name in _STRING_NAMES],
        rows=[_STRING_VALUES],
    ),
    Case(
        name="native_integers",
        door="native",
        query=(
            "SELECT CAST(-128 AS TINYINT) AS tiny, CAST(-32768 AS SMALLINT) AS small, "
            "CAST(-2147483648 AS INTEGER) AS regular, 9223372036854775807 AS big"
        ),
        schema=[
            _field("tiny", pa.int8()),
            _field("small", pa.int16()),
            _field("regular", pa.int32()),
            _field("big", pa.int64()),
        ],
        rows=[(-128, -32768, -2147483648, 9223372036854775807)],
    ),
    Case(
        name="native_decimals",
        door="native",
        query=(
            "SELECT CAST(1.5 AS DECIMAL(10,2)) AS d, CAST(-0.001 AS DECIMAL(5,3)) AS small, "
            "CAST(0 AS DECIMAL(10,0)) AS zero"
        ),
        schema=[
            _field("d", pa.decimal128(10, 2)),
            _field("small", pa.decimal128(5, 3)),
            _field("zero", pa.decimal128(10, 0)),
        ],
        rows=[(Decimal("1.50"), Decimal("-0.001"), Decimal("0"))],
    ),
    Case(
        name="native_doubles",
        door="native",
        query=(
            "SELECT 1.5 AS d, CAST('NaN' AS DOUBLE) AS nan, CAST('Infinity' AS DOUBLE) AS inf, "
            "CAST('-Infinity' AS DOUBLE) AS ninf, -0.0 AS nzero, 1e20 AS big, 1e-7 AS tiny"
        ),
        schema=[
            _field(name, pa.float64())
            for name in ("d", "nan", "inf", "ninf", "nzero", "big", "tiny")
        ],
        rows=[(1.5, float("nan"), float("inf"), float("-inf"), -0.0, 1e20, 1e-07)],
    ),
    Case(
        name="native_floats",
        door="native",
        query=(
            "SELECT CAST(1.1 AS REAL) AS f, CAST('NaN' AS REAL) AS nan, CAST(0.5 AS REAL) AS half"
        ),
        schema=[
            _field("f", pa.float32()),
            _field("nan", pa.float32()),
            _field("half", pa.float32()),
        ],
        rows=[(1.1, float("nan"), 0.5)],
    ),
    Case(
        name="native_booleans",
        door="native",
        query="SELECT true AS t, false AS f",
        schema=[_field("t", pa.bool_()), _field("f", pa.bool_())],
        rows=[(True, False)],
    ),
    Case(
        name="native_dates",
        door="native",
        query="SELECT DATE '2024-01-02' AS d",
        schema=[_field("d", pa.date32())],
        rows=[(date(2024, 1, 2),)],
    ),
    Case(
        name="native_timestamps",
        door="native",
        query=(
            "SELECT TIMESTAMP '2024-01-02 03:04:05' AS ts, "
            "TIMESTAMP '2024-01-02 03:04:05.123456' AS ts_us, "
            "arrow_cast(TIMESTAMP '2024-01-02 03:04:05', "
            "'Timestamp(Microsecond, Some(\"UTC\"))') AS utc"
        ),
        schema=[_field("ts", _NTZ), _field("ts_us", _NTZ), _field("utc", _LTZ)],
        rows=[
            (
                datetime(2024, 1, 2, 3, 4, 5),
                datetime(2024, 1, 2, 3, 4, 5, 123456),
                datetime(2024, 1, 2, 3, 4, 5, tzinfo=UTC),
            )
        ],
    ),
    Case(
        name="native_binary",
        door="native",
        query="SELECT X'616263' AS b, X'00FF' AS hex",
        schema=[_field("b", pa.binary()), _field("hex", pa.binary())],
        rows=[(b"abc", b"\x00\xff")],
    ),
    Case(
        name="native_arrays",
        door="native",
        query=(
            "SELECT ARRAY[1, 2, 3] AS ints, ARRAY['a', '<b>'] AS strs, ARRAY[1, NULL] AS with_null"
        ),
        schema=[
            _field("ints", _list(pa.int64(), "item"), True),
            _field("strs", _list(pa.string(), "item"), True),
            _field("with_null", _list(pa.int64(), "item"), True),
        ],
        rows=[([1, 2, 3], ["a", "<b>"], [1, None])],
    ),
    Case(
        name="native_maps",
        door="native",
        query="SELECT MAP {'a': 1, 'b': 2} AS m",
        schema=[_field("m", _map(pa.string(), pa.int64()), True)],
        rows=[([("a", 1), ("b", 2)],)],
    ),
    Case(
        name="native_structs",
        door="native",
        query="SELECT named_struct('a', 1, 'b', 'x') AS s, ROW(1, 'y') AS positional",
        schema=[
            _field("s", _LONG_PAIR, True),
            _field("positional", _struct(("c0", pa.int64()), ("c1", pa.string())), True),
        ],
        rows=[({"a": 1, "b": "x"}, {"c0": 1, "c1": "y"})],
    ),
    Case(
        name="native_nested",
        door="native",
        query=(
            "SELECT [named_struct('a', 1, 'b', 'x')] AS arr_struct, "
            "named_struct('inner', named_struct('x', 1), 'arr', ARRAY[1]) AS deep"
        ),
        schema=[
            _field("arr_struct", _list(_LONG_PAIR, "item"), True),
            _field(
                "deep",
                _struct(("inner", _struct(("x", pa.int64()))), ("arr", _list(pa.int64(), "item"))),
                True,
            ),
        ],
        rows=[([{"a": 1, "b": "x"}], {"inner": {"x": 1}, "arr": [1]})],
    ),
    Case(
        name="native_nulls",
        door="native",
        query="SELECT NULL AS v, CAST(NULL AS INTEGER) AS i, CAST(NULL AS VARCHAR) AS s",
        schema=[
            _field("v", pa.null(), True),
            _field("i", pa.int32(), True),
            _field("s", pa.string(), True),
        ],
        rows=[(None, None, None)],
    ),
    Case(
        name="native_empty",
        door="native",
        query="SELECT x FROM (VALUES (1)) AS t(x) WHERE x < 0",
        schema=[_field("x", pa.int64(), True)],
        rows=[],
    ),
    Case(
        name="native_no_columns",
        door="native",
        query="SELECT * FROM range(3)",
        schema=[],
        rows=[(), (), ()],
        drop=("id",),
    ),
    _ids("native", 1)._replace(name="native_one_row"),
    _ids("native", 20),
    _ids("native", 21),
    _ids("native", 25),
    _wide("native"),
    Case(
        name="native_error",
        door="native",
        query="SELECT 1/0 AS x",
        schema=[],
        rows=[],
        error="Arrow error: Divide by zero error",
    ),
)

CASES: tuple[Case, ...] = SPARK_CASES + NATIVE_CASES
