# A DataFrame in a notebook: the table of `TRO-Wolf/repark-dotnet`

Date: 2026-12-22, measured 2026-12-23. Base: `staging` at `83881e438`. Wheel: the `wheel-ci` artifact of
the `smoke` push run 51257129689 for that commit, `repark-1.5.13-cp312-abi3-manylinux_2_39_x86_64.whl`,
SHA-256 `cdf4460cd3decd6c9fc28f2aaca38cc94472a813c79da2cc319c33cc89cf405e`.

The owner, 2026-12-22: "I want it ours to look exactly like the reparkdotnet one when I look at a dataframe
in a jupyter notebook", and earlier the same day: "mostly I want that formatting as I absolutely love that."

The reference is the Python package of `TRO-Wolf/repark-dotnet` at commit
`6b02c65fe311aa1312b0126fbeed490499bb05f1`. Its five display files (`python/qengine/_display.py`,
`python/qengine/dataframe.py`, `python/qengine/spark/sql/dataframe.py`, `python/qengine/spark/sql/row.py`,
`python/qengine/spark/sql/types.py`) and its `spark/sql/session.py` are byte-identical at `32bbfad`, the commit
the request was read from.

## What "exactly" means here

For the same column names, type texts and rows, `DataFrame._repr_html_()` returns the bytes the reference's
`format_html_table` returns, and the same `format_html_notice` notices. The type text and the cell text are
what the reference passes in through the matching door:

- the Spark door (`repark.spark`, `session.sql`, the DataFrame API) follows the reference's PySpark-style
  module: type text `simpleString()`, cells `str(value)` after its `_row_converter` (a zoned timestamp
  becomes the UTC wall clock without a zone, a map a `dict`, a struct a `Row`), at most
  `spark.sql.repl.eagerEval.maxNumRows` rows (20) cut at `spark.sql.repl.eagerEval.truncate` (20);
- the native door (`repark.sql()`) follows the reference's own module: type text `str(field.type)`, cells
  `str(value)` of `to_pylist()`, 20 rows cut at 20, no setting.

## Design

1. **Where the HTML is built.** `python/repark/src/repark/spark/dataframe/notebook_html.py` holds the
   reference's formatting code and imports nothing from RePark. `display.py` reads the rows and chooses the
   door: `_notebook_html` (the body of `DataFrame._repr_html_`), `_native_notebook_html`,
   `_spark_notebook_html` and `_notebook_preview`.
2. **The doors.** A frame whose session token carries `display_style` is a Spark-door frame; the native door's
   token (`repark._ANSI_ALIVE`) carries none.
3. **`repark.display.style = spark`** calls the unchanged `display._repr_html`: PySpark's `<table border='1'>`
   when `spark.sql.repl.eagerEval.enabled` is on, `None` otherwise, and `RuntimeError` on a stopped session.
4. **`polars` (the default) and `duckdb`** show the reference table on the Spark door. `enabled` set to
   `false` (trimmed, any case, as the reference's `conf.set` normalises it) returns `None`; `true`, `auto` or no
   setting shows the table. `maxNumRows` and `truncate` are read by the existing `_eager_eval_limits`.
5. **How the 21 rows are read.** `_notebook_preview` is the read of the present eager preview:
   `_consume_map_in_arrow_batches(max_output_rows=21)` when `_use_bridge_peek` holds, otherwise
   `frame.limit(21).to_arrow()`. It sets no state on a plain frame: `_eager_shape` stays `None`, so `repr`
   stays the lazy header and the next action runs the plan again. A frame with `cache()` requested is filled
   by its first display, as the present eager preview and `show()` fill it; after that it reads the cache. A DML statement runs inside `sql()`; displaying its result frame reads the
   one-row answer and writes nothing.
6. **A failing plan** (`RuntimeError`, which every engine and bridge error of RePark is) shows the notice
   `DataFrame[<error>: <message>]`. A stopped Spark-door session shows `DataFrame[<closed session>]`. A
   `ValueError` while converting rows propagates, as in the reference.
7. **Spark-door type text** is `frame.dtypes`: RePark's `simpleString()`, which equals the reference's for
   every type the reference can name (measured below), and names the four it cannot (`tinyint`, `smallint`,
   `void`, `array<void>`).
8. **Text output does not move.** `show()`, `repr()`, `printSchema()` and `explain()` are untouched; only
   `_repr_html_` changes.

## Lines taken from the reference

At `6b02c65fe311aa1312b0126fbeed490499bb05f1`, into `notebook_html.py`:

| Reference | RePark | Change |
|---|---|---|
| `python/qengine/_display.py` 15–18 `_truncate` | `_truncate` | none |
| `python/qengine/_display.py` 99–138 `format_html_table` | `_format_html_table` | two literals moved to module constants and one split at a byte boundary to fit 100 columns; `zip(..., strict=False)` |
| `python/qengine/_display.py` 141–144 `format_html_notice` | `_format_html_notice` | literal split at a byte boundary |
| `python/qengine/spark/sql/dataframe.py` 36–89 `_row_converter` | `_converter`, `_utc_wall`, `_convert_list`, `_convert_map`, `_convert_struct` | inner functions became module functions bound with `functools.partial` (nested `def` is banned here) |
| `python/qengine/spark/sql/row.py` 22–26 `Row._named`, 72–76 `Row.__repr__` | `_named_row`, `_Row.__repr__` | the named branch only; a `_Row` is a `tuple`, so hashing and equality are the reference's |
| `python/qengine/spark/sql/dataframe.py` 606–627 `_preview`, 667–689 `_repr_html_` | `_spark_rows`, `display._spark_notebook_html` | rows from the result table; types from `frame.dtypes` |
| `python/qengine/dataframe.py` 782–797 `_repr_html_` | `_native_rows`, `display._native_notebook_html` | none in behaviour |

## Measurement

Method: each case is a query on one door. `_notebook_display_cases.py` declares the Arrow table RePark's engine
returns for it (the test checks the engine still returns exactly that table), and
`_record_notebook_display.py` runs the reference's own `_repr_html_`, `_preview`, `_row_converter`, `Row` and
`_display` from the named commit over that table through stand-ins for its session and engine, with pyarrow
27.0.0. "Before" is the base wheel: `_repr_html_()` returned `None` on both doors under the default style, so a
notebook showed the text `repr` (the lazy header on the Spark door, `DataFrame[...]` on the native door), and
`show()` printed the cells listed. `NULL*` is the italic `NULL` cell. `↵` is a newline inside the cell. A cell
cut at 20 keeps 17 characters and `...`. The native door's `show()` is the `spark` style.

| Case | Column | Reference: type · cell | RePark before: `_repr_html_` · show() cell (spark style · polars default) | RePark after: type · cell |
|---|---|---|---|---|
| spark_strings | `s` | `string` · `plain` | None · show() spark `plain` · polars `str` `plain` | ✓ `string` · `plain` |
| spark_strings | `html` | `string` · `<b>Tom & "Jerry"</b>` | None · show() spark `<b>Tom & "Jerry"</b>` · polars `str` `<b>Tom & "Jerry"</b>` | ✓ `string` · `<b>Tom & "Jerry"</b>` |
| spark_strings | `quote` | `string` · `it's` | None · show() spark `it's` · polars `str` `it's` | ✓ `string` · `it's` |
| spark_strings | `long_text` | `string` · `abcdefghijklmnopq...` | None · show() spark `abcdefghijklmnopq...` · polars `str` `abcdefghijklmnopqrstuvwxyz0123…` | ✓ `string` · `abcdefghijklmnopq...` |
| spark_strings | `twenty` | `string` · `exactly twenty chars` | None · show() spark `exactly twenty chars` · polars `str` `exactly twenty chars` | ✓ `string` · `exactly twenty chars` |
| spark_strings | `twenty_one` | `string` · `abcdefghijklmnopq...` | None · show() spark `abcdefghijklmnopq...` · polars `str` `abcdefghijklmnopqrstu` | ✓ `string` · `abcdefghijklmnopq...` |
| spark_strings | `unicode` | `string` · `héllo wörld ✓ ünï...` | None · show() spark `héllo wörld ✓ ünï...` · polars `str` `héllo wörld ✓ ünïcödé ok` | ✓ `string` · `héllo wörld ✓ ünï...` |
| spark_strings | `empty` | `string` · `` `` | None · show() spark `` `` · polars `str` `` `` | ✓ `string` · `` `` |
| spark_strings | `newline` | `string` · `a↵b` | None · show() spark `a↵b` · polars `str` `a↵b` | ✓ `string` · `a↵b` |
| spark_html_names | `<a&b>` | `int` · `1` | None · show() spark `1` · polars `i32` `1` | ✓ `int` · `1` |
| spark_html_names | `"quoted"` | `int` · `2` | None · show() spark `2` · polars `i32` `2` | ✓ `int` · `2` |
| spark_html_names | `it's` | `int` · `3` | None · show() spark `3` · polars `i32` `3` | ✓ `int` · `3` |
| spark_integers | `tiny` | `tinyint` · `-128` | None · show() spark `-128` · polars `i8` `-128` | ✓ `tinyint` · `-128` |
| spark_integers | `small` | `smallint` · `-32768` | None · show() spark `-32768` · polars `i16` `-32768` | ✓ `smallint` · `-32768` |
| spark_integers | `regular` | `int` · `-2147483648` | None · show() spark `-2147483648` · polars `i32` `-2147483648` | ✓ `int` · `-2147483648` |
| spark_integers | `big` | `bigint` · `9223372036854775807` | None · show() spark `9223372036854775807` · polars `i64` `9223372036854775807` | ✓ `bigint` · `9223372036854775807` |
| spark_decimals | `d` | `decimal(10,2)` · `1.50` | None · show() spark `1.50` · polars `decimal[10,2]` `1.50` | ✓ `decimal(10,2)` · `1.50` |
| spark_decimals | `small` | `decimal(5,3)` · `-0.001` | None · show() spark `-0.001` · polars `decimal[5,3]` `-0.001` | ✓ `decimal(5,3)` · `-0.001` |
| spark_decimals | `wide` | `decimal(38,9)` · `12345678901234567...` | None · show() spark `12345678901234567...` · polars `decimal[38,9]` `12345678901234567890.123456789` | ✓ `decimal(38,9)` · `12345678901234567...` |
| spark_decimals | `zero` | `decimal(10,0)` · `0` | None · show() spark `0` · polars `decimal[10,0]` `0` | ✓ `decimal(10,0)` · `0` |
| spark_decimals | `lit` | `decimal(2,1)` · `1.5` | None · show() spark `1.5` · polars `decimal[2,1]` `1.5` | ✓ `decimal(2,1)` · `1.5` |
| spark_doubles | `d` | `double` · `1.5` | None · show() spark `1.5` · polars `f64` `1.5` | ✓ `double` · `1.5` |
| spark_doubles | `nan` | `double` · `nan` | None · show() spark `nan` · polars `f64` `NaN` | ✓ `double` · `nan` |
| spark_doubles | `inf` | `double` · `inf` | None · show() spark `inf` · polars `f64` `inf` | ✓ `double` · `inf` |
| spark_doubles | `ninf` | `double` · `-inf` | None · show() spark `-inf` · polars `f64` `-inf` | ✓ `double` · `-inf` |
| spark_doubles | `nzero` | `double` · `-0.0` | None · show() spark `-0.0` · polars `f64` `-0.0` | ✓ `double` · `-0.0` |
| spark_doubles | `big` | `double` · `1e+20` | None · show() spark `1e+20` · polars `f64` `1.0000e20` | ✓ `double` · `1e+20` |
| spark_doubles | `tiny` | `double` · `1e-07` | None · show() spark `1e-07` · polars `f64` `0.0000001` | ✓ `double` · `1e-07` |
| spark_doubles | `sum` | `double` · `0.30000000000000004` | None · show() spark `0.30000000000000004` · polars `f64` `0.3` | ✓ `double` · `0.30000000000000004` |
| spark_doubles | `wide` | `double` · `123456789012.5` | None · show() spark `123456789012.5` · polars `f64` `1.2346e11` | ✓ `double` · `123456789012.5` |
| spark_floats | `f` | `float` · `1.100000023841858` | None · show() spark `1.100000023841858` · polars `f32` `1.1` | ✓ `float` · `1.100000023841858` |
| spark_floats | `nan` | `float` · `nan` | None · show() spark `nan` · polars `f32` `NaN` | ✓ `float` · `nan` |
| spark_floats | `inf` | `float` · `inf` | None · show() spark `inf` · polars `f32` `inf` | ✓ `float` · `inf` |
| spark_floats | `ninf` | `float` · `-inf` | None · show() spark `-inf` · polars `f32` `-inf` | ✓ `float` · `-inf` |
| spark_floats | `big` | `float` · `1.000000020040877...` | None · show() spark `1.000000020040877...` · polars `f32` `1.0000e20` | ✓ `float` · `1.000000020040877...` |
| spark_floats | `half` | `float` · `0.5` | None · show() spark `0.5` · polars `f32` `0.5` | ✓ `float` · `0.5` |
| spark_booleans | `t` | `boolean` · `True` | None · show() spark `true` · polars `bool` `true` | ✓ `boolean` · `True` |
| spark_booleans | `f` | `boolean` · `False` | None · show() spark `false` · polars `bool` `false` | ✓ `boolean` · `False` |
| spark_dates | `d` | `date` · `2024-01-02` | None · show() spark `2024-01-02` · polars `date` `2024-01-02` | ✓ `date` · `2024-01-02` |
| spark_dates | `first` | `date` · `0001-01-01` | None · show() spark `0001-01-01` · polars `date` `0001-01-01` | ✓ `date` · `0001-01-01` |
| spark_dates | `last` | `date` · `9999-12-31` | None · show() spark `9999-12-31` · polars `date` `9999-12-31` | ✓ `date` · `9999-12-31` |
| spark_timestamps | `ltz` | `timestamp` · `2024-01-02 03:04:05` | None · show() spark `2024-01-02 03:04:...` · polars `datetime[μs, UTC]` `2024-01-02 03:04:05+00:00` | ✓ `timestamp` · `2024-01-02 03:04:05` |
| spark_timestamps | `ltz_us` | `timestamp` · `2024-01-02 03:04:...` | None · show() spark `2024-01-02 03:04:...` · polars `datetime[μs, UTC]` `2024-01-02 03:04:05.123456+00:…` | ✓ `timestamp` · `2024-01-02 03:04:...` |
| spark_timestamps | `ntz` | `timestamp_ntz` · `2024-01-02 03:04:05` | None · show() spark `2024-01-02 03:04:05` · polars `datetime[μs]` `2024-01-02 03:04:05` | ✓ `timestamp_ntz` · `2024-01-02 03:04:05` |
| spark_timestamps | `ntz_frac` | `timestamp_ntz` · `2024-01-02 03:04:...` | None · show() spark `2024-01-02 03:04:...` · polars `datetime[μs]` `2024-01-02 03:04:05.500000` | ✓ `timestamp_ntz` · `2024-01-02 03:04:...` |
| spark_timestamps_new_york | `ltz` | `timestamp` · `2024-01-02 08:04:05` | None · show() spark `2024-01-02 08:04:...` · polars `datetime[μs, UTC]` `2024-01-02 08:04:05+00:00` | ✓ `timestamp` · `2024-01-02 08:04:05` |
| spark_timestamps_new_york | `ntz` | `timestamp_ntz` · `2024-01-02 03:04:05` | None · show() spark `2024-01-02 03:04:05` · polars `datetime[μs]` `2024-01-02 03:04:05` | ✓ `timestamp_ntz` · `2024-01-02 03:04:05` |
| spark_binary | `b` | `binary` · `b'abc'` | None · show() spark `b'abc'` · polars `binary` `b'abc'` | ✓ `binary` · `b'abc'` |
| spark_binary | `hex` | `binary` · `b'\x00\xff'` | None · show() spark `b'\x00\xff'` · polars `binary` `b'\x00\xff'` | ✓ `binary` · `b'\x00\xff'` |
| spark_binary | `empty` | `binary` · `b''` | None · show() spark `b''` · polars `binary` `b''` | ✓ `binary` · `b''` |
| spark_arrays | `ints` | `array<int>` · `[1, 2, 3]` | None · show() spark `[1, 2, 3]` · polars `list[i32]` `[1, 2, 3]` | ✓ `array<int>` · `[1, 2, 3]` |
| spark_arrays | `strs` | `array<string>` · `['a', '<b>']` | None · show() spark `['a', '<b>']` · polars `list[str]` `["a", "<b>"]` | ✓ `array<string>` · `['a', '<b>']` |
| spark_arrays | `with_null` | `array<int>` · `[1, None]` | None · show() spark `[1, None]` · polars `list[i32]` `[1, null]` | ✓ `array<int>` · `[1, None]` |
| spark_arrays | `empty` | `array<void>` · `[]` | None · show() spark `[]` · polars `list[null]` `[]` | ✓ `array<void>` · `[]` |
| spark_arrays | `nested` | `array<array<int>>` · `[[1], [2, 3]]` | None · show() spark `[[1], [2, 3]]` · polars `list[list[i32]]` `[[1], [2, 3]]` | ✓ `array<array<int>>` · `[[1], [2, 3]]` |
| spark_maps | `m` | `map<string,int>` · `{'a': 1, 'b': 2}` | None · show() spark `[('a', 1), ('b', 2)]` · polars `map<string, int32>` `[('a', 1), ('b', 2)]` | ✓ `map<string,int>` · `{'a': 1, 'b': 2}` |
| spark_maps | `int_key` | `map<int,string>` · `{1: 'x'}` | None · show() spark `[(1, 'x')]` · polars `map<int32, string>` `[(1, 'x')]` | ✓ `map<int,string>` · `{1: 'x'}` |
| spark_maps | `null_value` | `map<string,int>` · `{'k': None}` | None · show() spark `[('k', None)]` · polars `map<string, int32>` `[('k', None)]` | ✓ `map<string,int>` · `{'k': None}` |
| spark_structs | `s` | `struct<a:int,b:string>` · `Row(a=1, b='x')` | None · show() spark `{'a': 1, 'b': 'x'}` · polars `struct[2]` `{1,"x"}` | ✓ `struct<a:int,b:string>` · `Row(a=1, b='x')` |
| spark_structs | `with_null` | `struct<a:int,b:string>` · `Row(a=None, b='y')` | None · show() spark `{'a': None, 'b': ...` · polars `struct[2]` `{null,"y"}` | ✓ `struct<a:int,b:string>` · `Row(a=None, b='y')` |
| spark_nested | `arr_struct` | `array<struct<a:int,b:string>>` · `[Row(a=1, b='x')]` | None · show() spark `[{'a': 1, 'b': 'x'}]` · polars `list[struct[2]]` `[{1,"x"}]` | ✓ `array<struct<a:int,b:string>>` · `[Row(a=1, b='x')]` |
| spark_nested | `map_arr` | `map<string,array<int>>` · `{'k': [1, 2]}` | None · show() spark `[('k', [1, 2])]` · polars `map<string, list<element: int32>>` `[('k', [1, 2])]` | ✓ `map<string,array<int>>` · `{'k': [1, 2]}` |
| spark_nested | `typed` | `struct<ts:timestamp,d:decimal(3,1),day:date>` · `Row(ts=datetime.d...` | None · show() spark `{'ts': datetime.d...` · polars `struct[3]` `{2024-01-02 03:04:05+00:00,1.5…` | ✓ `struct<ts:timestamp,d:decimal(3,1),day:date>` · `Row(ts=datetime.d...` |
| spark_nested | `arr_map` | `array<map<string,int>>` · `[{'a': 1}]` | None · show() spark `[[('a', 1)]]` · polars `list[map<string, int32>]` `[[('a', 1)]]` | ✓ `array<map<string,int>>` · `[{'a': 1}]` |
| spark_nested | `struct_key` | `map<struct<a:int>,string>` · `{Row(a=1): 'x'}` | None · show() spark `[({'a': 1}, 'x')]` · polars `map<struct<a: int32>, string>` `[({'a': 1}, 'x')]` | ✓ `map<struct<a:int>,string>` · `{Row(a=1): 'x'}` |
| spark_nulls | `i` | `int` · `NULL*` | None · show() spark `NULL` · polars `i32` `null` | ✓ `int` · `NULL*` |
| spark_nulls | `s` | `string` · `NULL*` | None · show() spark `NULL` · polars `str` `null` | ✓ `string` · `NULL*` |
| spark_nulls | `v` | `void` · `NULL*` | None · show() spark `NULL` · polars `null` `null` | ✓ `void` · `NULL*` |
| spark_nulls | `a` | `array<int>` · `NULL*` | None · show() spark `NULL` · polars `list[i32]` `null` | ✓ `array<int>` · `NULL*` |
| spark_nulls | `m` | `map<string,int>` · `NULL*` | None · show() spark `NULL` · polars `map<string, int32>` `null` | ✓ `map<string,int>` · `NULL*` |
| spark_empty | `id` | `bigint` · `(no row)` | None · show() spark `(no row)` · polars `i64` `(no row)` | ✓ `bigint` · `(no row)` |
| spark_empty | footer | `0 rows` | None | ✓ `0 rows` |
| spark_no_columns | 0 columns | footer `0 rows`, 0 body rows | `_repr_html_`: None | ✓ footer `0 rows` |
| spark_one_row | `id` | `bigint` · `0` | None · show() spark `0` · polars `i64` `0` | ✓ `bigint` · `0` |
| spark_one_row | footer | `1 row` | None | ✓ `1 row` |
| spark_rows_20 | `id` | `bigint` · `0` | None · show() spark `0` · polars `i64` `0` | ✓ `bigint` · `0` |
| spark_rows_20 | footer | `20 rows` | None | ✓ `20 rows` |
| spark_rows_21 | `id` | `bigint` · `0` | None · show() spark `0` · polars `i64` `0` | ✓ `bigint` · `0` |
| spark_rows_21 | footer | `only showing top 20 rows` | None | ✓ `only showing top 20 rows` |
| spark_rows_25 | `id` | `bigint` · `0` | None · show() spark `0` · polars `i64` `0` | ✓ `bigint` · `0` |
| spark_rows_25 | footer | `only showing top 20 rows` | None | ✓ `only showing top 20 rows` |
| spark_columns_30 | 30 columns | footer `1 row`, 1 body rows | `_repr_html_`: None | ✓ footer `1 row` |
| spark_array_key | `m` | `map<array<int>,string>` · raises `ValueError: Spark map conversion requires hashable keys; use toArrow() to preserve entries` | None · show() spark `[([1], 'x')]` | raises the same `ValueError` |
| spark_error | — | notice `DataFrame[<error>: Execution error: [DIVIDE_BY_ZERO] Division by zero. Use try_divide to tolerate divisor being 0 and return NULL instead. If necessary set "spark.sql.ansi.enabled" to "false" to bypass this error. (ArithmeticException)]` | `_repr_html_`: None | same notice |
| spark_closed | — | notice `DataFrame[<closed session>]` | `_repr_html_`: None (closed: raises RuntimeError) | same notice |
| native_strings | `s` | `string` · `plain` | None · show() spark `plain` · polars `str` `plain` | ✓ `string` · `plain` |
| native_strings | `html` | `string` · `<b>Tom & "Jerry"</b>` | None · show() spark `<b>Tom & "Jerry"</b>` · polars `str` `<b>Tom & "Jerry"</b>` | ✓ `string` · `<b>Tom & "Jerry"</b>` |
| native_strings | `quote` | `string` · `it's` | None · show() spark `it's` · polars `str` `it's` | ✓ `string` · `it's` |
| native_strings | `long_text` | `string` · `abcdefghijklmnopq...` | None · show() spark `abcdefghijklmnopq...` · polars `str` `abcdefghijklmnopqrstuvwxyz0123…` | ✓ `string` · `abcdefghijklmnopq...` |
| native_strings | `twenty` | `string` · `exactly twenty chars` | None · show() spark `exactly twenty chars` · polars `str` `exactly twenty chars` | ✓ `string` · `exactly twenty chars` |
| native_strings | `twenty_one` | `string` · `abcdefghijklmnopq...` | None · show() spark `abcdefghijklmnopq...` · polars `str` `abcdefghijklmnopqrstu` | ✓ `string` · `abcdefghijklmnopq...` |
| native_strings | `unicode` | `string` · `héllo wörld ✓ ünï...` | None · show() spark `héllo wörld ✓ ünï...` · polars `str` `héllo wörld ✓ ünïcödé ok` | ✓ `string` · `héllo wörld ✓ ünï...` |
| native_strings | `empty` | `string` · `` `` | None · show() spark `` `` · polars `str` `` `` | ✓ `string` · `` `` |
| native_integers | `tiny` | `int8` · `-128` | None · show() spark `-128` · polars `i8` `-128` | ✓ `int8` · `-128` |
| native_integers | `small` | `int16` · `-32768` | None · show() spark `-32768` · polars `i16` `-32768` | ✓ `int16` · `-32768` |
| native_integers | `regular` | `int32` · `-2147483648` | None · show() spark `-2147483648` · polars `i32` `-2147483648` | ✓ `int32` · `-2147483648` |
| native_integers | `big` | `int64` · `9223372036854775807` | None · show() spark `9223372036854775807` · polars `i64` `9223372036854775807` | ✓ `int64` · `9223372036854775807` |
| native_decimals | `d` | `decimal128(10, 2)` · `1.50` | None · show() spark `1.50` · polars `decimal[10,2]` `1.50` | ✓ `decimal128(10, 2)` · `1.50` |
| native_decimals | `small` | `decimal128(5, 3)` · `-0.001` | None · show() spark `-0.001` · polars `decimal[5,3]` `-0.001` | ✓ `decimal128(5, 3)` · `-0.001` |
| native_decimals | `zero` | `decimal128(10, 0)` · `0` | None · show() spark `0` · polars `decimal[10,0]` `0` | ✓ `decimal128(10, 0)` · `0` |
| native_doubles | `d` | `double` · `1.5` | None · show() spark `1.5` · polars `f64` `1.5` | ✓ `double` · `1.5` |
| native_doubles | `nan` | `double` · `nan` | None · show() spark `nan` · polars `f64` `NaN` | ✓ `double` · `nan` |
| native_doubles | `inf` | `double` · `inf` | None · show() spark `inf` · polars `f64` `inf` | ✓ `double` · `inf` |
| native_doubles | `ninf` | `double` · `-inf` | None · show() spark `-inf` · polars `f64` `-inf` | ✓ `double` · `-inf` |
| native_doubles | `nzero` | `double` · `-0.0` | None · show() spark `-0.0` · polars `f64` `-0.0` | ✓ `double` · `-0.0` |
| native_doubles | `big` | `double` · `1e+20` | None · show() spark `1e+20` · polars `f64` `1.0000e20` | ✓ `double` · `1e+20` |
| native_doubles | `tiny` | `double` · `1e-07` | None · show() spark `1e-07` · polars `f64` `0.0000001` | ✓ `double` · `1e-07` |
| native_floats | `f` | `float` · `1.100000023841858` | None · show() spark `1.100000023841858` · polars `f32` `1.1` | ✓ `float` · `1.100000023841858` |
| native_floats | `nan` | `float` · `nan` | None · show() spark `nan` · polars `f32` `NaN` | ✓ `float` · `nan` |
| native_floats | `half` | `float` · `0.5` | None · show() spark `0.5` · polars `f32` `0.5` | ✓ `float` · `0.5` |
| native_booleans | `t` | `bool` · `True` | None · show() spark `true` · polars `bool` `true` | ✓ `bool` · `True` |
| native_booleans | `f` | `bool` · `False` | None · show() spark `false` · polars `bool` `false` | ✓ `bool` · `False` |
| native_dates | `d` | `date32[day]` · `2024-01-02` | None · show() spark `2024-01-02` · polars `date` `2024-01-02` | ✓ `date32[day]` · `2024-01-02` |
| native_timestamps | `ts` | `timestamp[us]` · `2024-01-02 03:04:05` | None · show() spark `2024-01-02 03:04:05` · polars `datetime[μs]` `2024-01-02 03:04:05` | ✓ `timestamp[us]` · `2024-01-02 03:04:05` |
| native_timestamps | `ts_us` | `timestamp[us]` · `2024-01-02 03:04:...` | None · show() spark `2024-01-02 03:04:...` · polars `datetime[μs]` `2024-01-02 03:04:05.123456` | ✓ `timestamp[us]` · `2024-01-02 03:04:...` |
| native_timestamps | `utc` | `timestamp[us, tz=UTC]` · `2024-01-02 03:04:...` | None · show() spark `2024-01-02 03:04:...` · polars `datetime[μs, UTC]` `2024-01-02 03:04:05+00:00` | ✓ `timestamp[us, tz=UTC]` · `2024-01-02 03:04:...` |
| native_binary | `b` | `binary` · `b'abc'` | None · show() spark `b'abc'` · polars `binary` `b'abc'` | ✓ `binary` · `b'abc'` |
| native_binary | `hex` | `binary` · `b'\x00\xff'` | None · show() spark `b'\x00\xff'` · polars `binary` `b'\x00\xff'` | ✓ `binary` · `b'\x00\xff'` |
| native_arrays | `ints` | `list<item: int64>` · `[1, 2, 3]` | None · show() spark `[1, 2, 3]` · polars `list[i64]` `[1, 2, 3]` | ✓ `list<item: int64>` · `[1, 2, 3]` |
| native_arrays | `strs` | `list<item: string>` · `['a', '<b>']` | None · show() spark `['a', '<b>']` · polars `list[str]` `["a", "<b>"]` | ✓ `list<item: string>` · `['a', '<b>']` |
| native_arrays | `with_null` | `list<item: int64>` · `[1, None]` | None · show() spark `[1, None]` · polars `list[i64]` `[1, null]` | ✓ `list<item: int64>` · `[1, None]` |
| native_maps | `m` | `map<string, int64>` · `[('a', 1), ('b', 2)]` | None · show() spark `[('a', 1), ('b', 2)]` · polars `map<string, int64>` `[('a', 1), ('b', 2)]` | ✓ `map<string, int64>` · `[('a', 1), ('b', 2)]` |
| native_structs | `s` | `struct<a: int64, b: string>` · `{'a': 1, 'b': 'x'}` | None · show() spark `{'a': 1, 'b': 'x'}` · polars `struct[2]` `{1,"x"}` | ✓ `struct<a: int64, b: string>` · `{'a': 1, 'b': 'x'}` |
| native_structs | `positional` | `struct<c0: int64, c1: string>` · `{'c0': 1, 'c1': 'y'}` | None · show() spark `{'c0': 1, 'c1': 'y'}` · polars `struct[2]` `{1,"y"}` | ✓ `struct<c0: int64, c1: string>` · `{'c0': 1, 'c1': 'y'}` |
| native_nested | `arr_struct` | `list<item: struct<a: int64, b: string>>` · `[{'a': 1, 'b': 'x'}]` | None · show() spark `[{'a': 1, 'b': 'x'}]` · polars `list[struct[2]]` `[{1,"x"}]` | ✓ `list<item: struct<a: int64, b: string>>` · `[{'a': 1, 'b': 'x'}]` |
| native_nested | `deep` | `struct<inner: struct<x: int64>, arr: list<item: int64>>` · `{'inner': {'x': 1...` | None · show() spark `{'inner': {'x': 1...` · polars `struct[2]` `{{1},[1]}` | ✓ `struct<inner: struct<x: int64>, arr: list<item: int64>>` · `{'inner': {'x': 1...` |
| native_nulls | `v` | `null` · `NULL*` | None · show() spark `NULL` · polars `null` `null` | ✓ `null` · `NULL*` |
| native_nulls | `i` | `int32` · `NULL*` | None · show() spark `NULL` · polars `i32` `null` | ✓ `int32` · `NULL*` |
| native_nulls | `s` | `string` · `NULL*` | None · show() spark `NULL` · polars `str` `null` | ✓ `string` · `NULL*` |
| native_empty | `x` | `int64` · `(no row)` | None · show() spark `(no row)` · polars `i64` `(no row)` | ✓ `int64` · `(no row)` |
| native_empty | footer | `0 rows` | None | ✓ `0 rows` |
| native_no_columns | 0 columns | footer `20 rows`, 20 body rows | `_repr_html_`: None | ✓ footer `20 rows` |
| native_one_row | `id` | `int64` · `0` | None · show() spark `0` · polars `i64` `0` | ✓ `int64` · `0` |
| native_one_row | footer | `1 row` | None | ✓ `1 row` |
| native_rows_20 | `id` | `int64` · `0` | None · show() spark `0` · polars `i64` `0` | ✓ `int64` · `0` |
| native_rows_20 | footer | `20 rows` | None | ✓ `20 rows` |
| native_rows_21 | `id` | `int64` · `0` | None · show() spark `0` · polars `i64` `0` | ✓ `int64` · `0` |
| native_rows_21 | footer | `only showing top 20 rows` | None | ✓ `only showing top 20 rows` |
| native_rows_25 | `id` | `int64` · `0` | None · show() spark `0` · polars `i64` `0` | ✓ `int64` · `0` |
| native_rows_25 | footer | `only showing top 20 rows` | None | ✓ `only showing top 20 rows` |
| native_columns_30 | 30 columns | footer `1 row`, 1 body rows | `_repr_html_`: None | ✓ footer `1 row` |
| native_error | — | notice `DataFrame[<error>: Arrow error: Divide by zero error]` | `_repr_html_`: None | same notice |

The switches, measured the same way (`spark_max_rows_*`, `spark_truncate_*`, `spark_eager_*`,
`spark_duckdb_style`, `spark_closed`, `spark_error`, `native_error`): every recorded answer is equal, including
`None` for `enabled = false` and `" FALSE "`.

## Where the notebook table and `show()` now differ

The notebook follows the reference; `show()` does not change. Spark door, against `show()` under `spark` and under
the default `polars`:

1. Booleans: `True` / `False`; `show()` prints `true` / `false`.
2. Maps: `{'a': 1, 'b': 2}`; `show()` prints `[('a', 1), ('b', 2)]`.
3. Structs: `Row(a=1, b='x')`; `show()` prints `{'a': 1, 'b': 'x'}` (`spark`) or `{1,"x"}` (`polars`). The same
   holds inside arrays and maps: `[Row(a=1, b='x')]`, `{Row(a=1): 'x'}`, `[{'a': 1}]`.
4. A zoned timestamp: `2024-01-02 03:04:05`, the UTC wall clock without a zone; `show()` prints
   `2024-01-02 03:04:05+00:00` (cut to `2024-01-02 03:04:...` at 20 under `spark`).
5. A value inside a struct keeps Python's `repr`: `Row(ts=datetime.datetime(2024, 1, 2, 3, 4, 5), d=Decimal('1.5'),
   day=datetime.date(2024, 1, 2))`; `show()` prints the `dict` with the same reprs.
6. Against `polars` only: `nan` (`NaN`), `1e+20` (`1.0000e20`), `1e-07` (`0.0000001`), `0.30000000000000004`
   (`0.3`), `1.100000023841858` for a FLOAT 1.1 (`1.1`), `['a', '<b>']` (`["a", "<b>"]`), `[1, None]`
   (`[1, null]`), `NULL` (`null`), a cut at 20 with `...` (30 with `…`), and the type text `bigint`, `string`,
   `decimal(10,2)` (`i64`, `str`, `decimal[10,2]`; `duckdb` prints `int64`, `varchar`).

Native door, against its `show()` (the `spark` style): booleans `True` / `False` against `true` / `false`; the type
text is Arrow's (`int64`, `date32[day]`, `list<item: int64>`, `decimal128(10, 2)`, `timestamp[us, tz=UTC]`), which
`show()` does not print. Every other measured cell is the same text.

## Questions about the reference

The notebook follows the reference in each case; the owner decides whether the reference should change.

1. **Types its Spark module cannot name.** `_from_arrow` raises `TypeError` for `int8`, `int16`, `null` and a list of
   `null`, and `_repr_html_` does not catch it, so its notebook shows a traceback and the text repr. Its engine never
   produces these; RePark's does (`CAST(x AS TINYINT)`, `SMALLINT`, `NULL AS v`, `array()`). RePark shows the table
   with its own `simpleString()`: `tinyint`, `smallint`, `void`, `array<void>`. The record marks these columns
   (`types_the_reference_cannot_name`).
2. **A map whose keys are arrays** (`map(array(1), 'x')`): the reference's `_row_converter` raises `ValueError: Spark
   map conversion requires hashable keys; use toArrow() to preserve entries` out of `_repr_html_`. RePark raises the
   same. A struct with two fields of one name fails the same way inside pyarrow's `to_pylist`.
3. **A frame with no columns.** The Spark module shows `0 rows` and no body rows for a three-row frame (it zips
   no columns). The native module shows twenty empty rows and `20 rows`, because pyarrow's `Table.slice(0, 20)` of a
   zero-column table answers twenty rows.
4. **Zoned timestamps** show the UTC wall clock whatever `spark.sql.session.timeZone` says: `TIMESTAMP '2024-01-02
   03:04:05'` in a New York session shows `2024-01-02 08:04:05` without a zone. Spark shows `03:04:05`.
5. **Cut below four characters**: `truncate = 2` shows `..` and `3` shows `...` for every longer value; Spark keeps
   the first two or three characters.
6. **Python text for values**: `True`, `b'abc'`, `b'\x00\xff'`, `nan`, `inf`, `1e+20`, `1.100000023841858` for a
   FLOAT 1.1, `[1, None]`, `['a', '<b>']`, `{'a': 1}`, `Row(a=1, b='x')`, `datetime.datetime(...)` and `Decimal('1.5')`
   inside structs. Spark prints `true`, `[61 62 63]`, `NaN`, `Infinity`, `1.0E20`, `1.1`, `[1, NULL]`, `[a, <b>]`,
   `{a -> 1}`, `{1, x}`.
7. **The native module's** structs are `dict` text (`{'a': 1, 'b': 'x'}`), its maps lists of pairs
   (`[('a', 1), ('b', 2)]`), and its type text Arrow's (`int64`, `list<item: int64>`), unlike its Spark module.
8. **The native module has no switch.** Neither `repark.display.style`, `REPARK_DISPLAY_STYLE` nor the eagerEval keys
   reach `repark.sql()` frames, so displaying one always runs its plan for 21 rows.

## Where the switches differ from the reference's

The reference validates the three keys in `conf.set`: `enabled` must be `true`, `false` or `auto`, `maxNumRows` a
positive integer and `truncate` a non-negative integer; anything else raises. RePark accepts any value at
`conf.set`, as before, and reads them as its `spark` style already does: a `maxNumRows` of 0 shows no rows and
`only showing top 0 rows` for a non-empty frame, a negative one counts as 0, and a value that is not an integer
counts as 20. Any `enabled` other than `false` shows the table.

## Deliberate difference from Spark

PySpark returns no HTML unless `spark.sql.repl.eagerEval.enabled` is on, and a lazy frame's notebook cell then
shows `DataFrame[...]` without running the plan. RePark now shows the table by default and runs the plan for 21
rows. Registered as [FA-7](../spark-sql-iceberg-parity.md#fa-7--a-notebook-shows-the-repark-table-by-default-pyspark-shows-no-html-until-eagereval-is-on);
`repark.display.style = spark` restores PySpark's answer.

## Tests and re-recording

- `python/repark/tests/dataframe/test_notebook_display.py`: byte equality for every case, both doors; the input
  table and the Spark type text each case is measured on; the switches set at run time; the `spark` style;
  writes nothing (files and snapshots of an Iceberg table, the result of an `INSERT`); a lazy frame stays lazy; a
  requested cache fills once; the bounded bridge peek; the error notices; `show()`, `repr()`, `printSchema()` and
  `explain()` unchanged by a display.
- Re-record from a checkout of the reference (pyarrow is the only package it needs):
  `python python/repark/tests/dataframe/_record_notebook_display.py <checkout of TRO-Wolf/repark-dotnet> <commit>
  python/repark/tests/dataframe/notebook_display_reference.json`. Moving to a new commit means changing
  `REFERENCE_COMMIT` in `_notebook_display_cases.py` as well.
- The side-by-side page of ten cases:
  `python python/repark/tests/dataframe/_write_notebook_display_proof.py <out.html>` with RePark installed.

## Pins retired by this change

- `test_display_polars_default.py::test_styled_repr_html_is_none` pinned `None` under `polars` and `duckdb`. Its
  `polars` and `duckdb` legs went red on purpose and live on as
  `test_notebook_display.py::test_styled_repr_html_follows_eager_eval_enabled`; its `spark` leg moved unchanged to
  `test_notebook_display.py::test_spark_style_keeps_pyspark_table`.
- `test_display_lazy_1.py::test_spark_door_and_str_and_html_unchanged` now asserts `_repr_html_() is None` under
  `spark` only; its `str`, `repr` and zero-UDF-call assertions are unchanged.
