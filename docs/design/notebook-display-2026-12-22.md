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

Since 2026-12-23 the type text is no longer the reference's: under each name the table prints the display
style's name for the type, the label `show()` prints ([the type line follows the display style](#2026-12-23-the-type-line-follows-the-display-style)).
Everything else is still the reference's bytes.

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
7. **Type text** is, since 2026-12-23, the display style's name for the type: the labels of
   `_display_type_labels_from_arrow`, the function `show()` uses ([the type line follows the display
   style](#2026-12-23-the-type-line-follows-the-display-style)). Until then the Spark door printed `frame.dtypes`, RePark's `simpleString()`, which equals
   the reference's for every type the reference can name (measured below) and names the four it cannot
   (`tinyint`, `smallint`, `void`, `array<void>`); the native door printed Arrow's `str(field.type)`.
8. **Text output does not move**, with one exception from 2026-12-23: under `polars` and `duckdb` the type row of
   `show()` and of a lazy `repr()` prints the corrected labels. `printSchema()` and `explain()` are untouched, and
   so is every text under `spark`.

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
   (`[1, null]`), `NULL` (`null`), and a cut at 20 with `...` (30 with `…`). Until 2026-12-23 the type text
   differed too (`bigint`, `string`, `decimal(10,2)` against `i64`, `str`, `decimal[10,2]`); it is now the
   label `show()` prints ([the type line follows the display style](#2026-12-23-the-type-line-follows-the-display-style)).

Native door, against its `show()` (the `spark` style): booleans `True` / `False` against `true` / `false`. Its
type line was Arrow's text until 2026-12-23 (`int64`, `date32[day]`, `list<item: int64>`); it is now the Polars
names (`i64`, `date`, `list[i64]`). Every other measured cell is the same text.

## Questions about the reference

The notebook follows the reference in each case; the owner decides whether the reference should change.

1. **Types its Spark module cannot name.** `_from_arrow` raises `TypeError` for `int8`, `int16`, `null` and a list of
   `null`, and `_repr_html_` does not catch it, so its notebook shows a traceback and the text repr. Its engine never
   produces these; RePark's does (`CAST(x AS TINYINT)`, `SMALLINT`, `NULL AS v`, `array()`). RePark shows the table
   with its own `simpleString()`: `tinyint`, `smallint`, `void`, `array<void>`. The record marks these columns
   (`types_the_reference_cannot_name`). **Answered 2026-12-23** by the owner's word on the type line: RePark no
   longer prints Spark's names there; it prints the display style's (`i8`, `i16`, `null`, `list[null]` under
   `polars`; `int8`, `int16`, `"null"`, `"null"[]` under `duckdb`), so no type is left without a name
   ([the type line follows the display style](#2026-12-23-the-type-line-follows-the-display-style)).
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
   Since 2026-12-23 RePark's native door prints the Polars names on the type line instead; the cells are
   unchanged.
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

- `python/repark/tests/dataframe/test_notebook_display.py`: byte equality for every case, both doors, with the
  first round's type texts put back (since 2026-12-23), and the same page with the style's labels on its type line;
  the type line equal to the type row of `show()` per case and style; the input table and the Spark type text each
  case is measured on; the switches set at run time; the `spark` style;
  writes nothing (files and snapshots of an Iceberg table, the result of an `INSERT`); a lazy frame stays lazy; a
  requested cache fills once; the bounded bridge peek; the error notices; `show()`, `repr()`, `printSchema()` and
  `explain()` unchanged by a display.
- Re-record from a checkout of the reference (pyarrow is the only package it needs):
  `python python/repark/tests/dataframe/_record_notebook_display.py <checkout of TRO-Wolf/repark-dotnet> <commit>
  python/repark/tests/dataframe/notebook_display_reference.json`. Moving to a new commit means changing
  `REFERENCE_COMMIT` in `_notebook_display_cases.py` as well.
- `python/repark/tests/dataframe/test_display_type_labels.py`: every label of `type_labels_reference.json`, both
  styles, recorded from the real Polars and DuckDB by `_record_type_labels.py` over `_type_label_cases.py`
  (command in [How the labels were measured](#how-the-labels-were-measured)).
- The side-by-side page of ten cases:
  `python python/repark/tests/dataframe/_write_notebook_display_proof.py <out.html>` with RePark installed. Since
  2026-12-23 a heading reads `identical bytes but the type line, now …` when the page equals the reference's once
  the first round's type texts are put back, and names the new labels.

## Pins retired by this change

- `test_display_polars_default.py::test_styled_repr_html_is_none` pinned `None` under `polars` and `duckdb`. Its
  `polars` and `duckdb` legs went red on purpose and live on as
  `test_notebook_display.py::test_styled_repr_html_follows_eager_eval_enabled`; its `spark` leg moved unchanged to
  `test_notebook_display.py::test_spark_style_keeps_pyspark_table`.
- `test_display_lazy_1.py::test_spark_door_and_str_and_html_unchanged` now asserts `_repr_html_() is None` under
  `spark` only; its `str`, `repr` and zero-UDF-call assertions are unchanged.

## 2026-12-23: the type line follows the display style

The owner, 2026-12-23: "can we keep the styling and output of the dataframe but for the types, can we have
the types match or mimic polars and or duckdb? ie there wouldn't be void, it would be whatever the schema type
is?"

### The rule

1. The table keeps its look and its cells byte for byte: the HTML and its styles, `NULL` in italics, the cut at
   20 characters, the row limit, the footer, the notices, and a lazy frame stays lazy. Only the small type line
   under each column name changes.
2. The type line prints the display style's name for the type:
   - `repark.display.style = polars` (the default): the name Polars prints;
   - `repark.display.style = duckdb`: the name DuckDB prints;
   - `repark.display.style = spark`: nothing changes; PySpark's HTML has no type line;
   - a frame with no session style (the native door, `repark.sql()`): the Polars names.
3. The type line and the type row of `show()` print the same labels for one frame and one style, by
   construction: `_spark_notebook_html` and `_native_notebook_html` take the labels from
   `_display_type_labels_from_arrow` over the preview table, the function `show()` and a lazy `repr()` already use.
4. That function, through `polars_cells._arrow_pa_type_label`, now prints what Polars 2.2.0 and DuckDB 2.0.1
   print for every Arrow type shape it handles. A type the style's library does not have is named by the other
   library, else by Spark; never by Arrow's own text. A layout the library cannot import whose logical type it
   has is named as that type: a list view as a list, a `decimal256` of precision 38 or less as that decimal, and a
   struct holding a dictionary (Polars 2.2.0 panics importing it) as Polars's `struct[n]`.
5. Because the function is shared, the type row of `show()` and of a lazy `repr()` changes under `polars` and
   `duckdb` for exactly the types whose label was corrected. A `show()` column is as wide as its widest text, so a
   shorter or longer label moves that column's border and padding; no cell text changes. Nothing changes under
   `spark`: its `show()`, `repr()` and HTML print no type labels and do not call the function.

### How the labels were measured

`python/repark/tests/dataframe/_record_type_labels.py` loads a one-row column of each of the 192 Arrow types in
`_type_label_cases.py` into the real Polars (`pl.from_arrow`, header row at full width, checked against the
dtype's own text) and the real DuckDB (`duckdb.from_arrow(...).show(max_width=100000, max_col_width=100000)`, the
type row of its box), and writes `type_labels_reference.json` with both versions, pyarrow's, and DuckDB's
502 keywords. Where a library cannot load a type, the record says why (`error`), what it loaded instead
(`loaded_as`) and which leaf it could not hold (`holes`): that leaf is replaced by a stand-in
`decimal128(37, 20+i)`, the library prints the whole type around it, and the stand-in's text is replaced by the
other library's name for the leaf (DuckDB's top-level name, Polars's name) or, where neither has it, Spark's. Run:

```text
uv run --no-project --python 3.12 --with duckdb==2.0.1 --with polars==2.2.0 --with pyarrow==27.0.0 \
  python python/repark/tests/dataframe/_record_type_labels.py python/repark/tests/dataframe/type_labels_reference.json
```

The Arrow types RePark's engine returns were probed on both doors before choosing the list: the Spark door gives
`int8` to `int64`, `float`, `double`, `decimal128`, `string`, `binary`, `date32[day]`, `timestamp[us, tz=UTC]`,
`timestamp[us]`, `time64[ns]` (`TIME`), `month_day_nano_interval` (`INTERVAL '1' YEAR`, `INTERVAL '1' DAY`,
`make_interval`), `null`, and lists (`element`), maps and structs of them; the native door also gives `uint8` to
`uint64`, `halffloat`, `decimal32`, `decimal64`, `decimal256`, `large_string`, `large_binary`,
`fixed_size_binary[n]`, `date64[ms]`, `time32[s]`, `time64[us]`, timestamps of every unit and zone
(`arrow_cast`), `duration[s|ms|us|ns]`, dictionaries, `large_list`, `list_view`, `large_list_view` and
`fixed_size_list`. Neither door returns a year-month or day-time interval (`arrow_cast` to them is refused); both
carry intervals as `month_day_nano_interval`.

### The names each library prints

Polars 2.2.0: `i8` to `i64`, `u8` to `u64`, `f16`, `f32`, `f64`, `bool`, `null`, `decimal[p,s]`, `str` for every
string layout, `cat` for a dictionary of strings and the value's name for any other dictionary, `binary` for every
binary layout, `date`, `datetime[ms]` for a `date64`, `time` for every time unit, `datetime[unit]` and
`datetime[unit, zone]` with unit `ms` for seconds and milliseconds, `μs` for microseconds, `ns` for nanoseconds;
`duration[unit]` with the same units; `list[x]` for every variable-size list, `array[x, n]` for a fixed-size list
and `array[x, (n1, n2)]` for fixed-size lists inside fixed-size lists; `struct[n]` with the field count;
`map[k, v]`. A zone prints as given, except `+00:00` and `utc` (`UTC`), and a whole-hour offset `±HH:00` or
`±HH00` (`Etc/GMT∓h`, from `+14` to `-12`; `+0000` is `Etc/GMT-0`, `-00:00` is `Etc/GMT+0`).

DuckDB 2.0.1 names a type differently by position. At the top level and as the element of a list: `int8` to
`int64`, `uint8` to `uint64`. Inside a struct, a map or a fixed-size list: `tinyint`, `smallint`, `integer`,
`bigint`, `utinyint`, `usmallint`, `uinteger`, `ubigint`. Everywhere: `"null"`, `boolean`, `float`, `double`,
`decimal(p,s)`, `varchar` for every string layout and a dictionary of strings, `blob` for every binary layout,
`date` (`date32` and `date64`), `time`, `time_ns` (nanoseconds), `timestamp_s`, `timestamp_ms`, `timestamp`,
`timestamp_ns`, `timestamp with time zone` for any zone and unit but nanoseconds, `timestamptz_ns`, `interval` for
every duration and interval; `x[]` for a list, `x[n]` for a fixed-size list (`bigint[3][2]` for two of three);
`struct(name type, …)` and `struct` with no fields; `map(k, v)`. A struct field name is written in double quotes
when it is empty, starts with a digit, holds a character outside ASCII letters, digits and `_`, or is one of
DuckDB's 502 keywords (`key`, `value`, `name`, `type`, `day`, …); a quote inside it is doubled; then ASCII
letters are lowercased (`Key` prints `"key"`, `Abc` prints `abc`, `É` stays).

### Where the style's library has no such type

| Style | Arrow type | Printed | From |
|---|---|---|---|
| `polars` | `month_day_nano_interval` (every interval RePark returns) | `interval` | DuckDB |
| `polars` | a timestamp whose zone is an offset that is not whole hours, or out of `+14` to `-12`, or malformed (`+05:30`, `+15:00`, `-13:00`, `+00`, `+5:00`) | `timestamp with time zone`, `timestamptz_ns` for nanoseconds | DuckDB |
| `polars` | a decimal of precision over 38 (`decimal256(50, 2)`) | `decimal(50,2)` | Spark |
| `duckdb` | `halffloat` | `f16` | Polars |
| `duckdb` | a decimal of precision over 38 | `decimal(50,2)` | Spark |

Inside a list, a struct or a map the same leaf takes the same name: `list[interval]`, `map[str, interval]`,
`f16[]`, `struct(h f16)`, `list[decimal(50,2)]`.

### What the function does not follow

- Polars refuses a zone it does not know (`america/new_york`, `Utc`, `Z`); RePark has no time-zone database at
  this point and prints such a zone as given. RePark's Spark door always returns `UTC`.
- DuckDB prints `tuple(integer)` for a struct whose fields all have empty names; RePark prints
  `struct("" integer)`. No RePark door makes such a struct: `named_struct` refuses an empty field name.
- DuckDB cuts a long type text in its own box to the terminal width; RePark prints it whole.
- Union, run-end-encoded and extension types: no RePark door returns them (`arrow_cast` refuses `Union` and
  `RunEndEncoded`); the function keeps its previous text for them.

### Labels per style

Generated from `type_labels_reference.json`. ¹ the library cannot load the type; the leaf it cannot hold is named
by the other library. ² as ¹, named by Spark. ³ the library cannot import this layout; named as the logical type.
"was" is the label before this change.

| Arrow type | `polars` | `duckdb` |
|---|---|---|
| `null` | `null` | `"null"` (was `null`) |
| `bool` | `bool` | `boolean` |
| `int8` | `i8` | `int8` |
| `int16` | `i16` | `int16` |
| `int32` | `i32` | `int32` |
| `int64` | `i64` | `int64` |
| `uint8` | `u8` | `uint8` |
| `uint16` | `u16` | `uint16` |
| `uint32` | `u32` | `uint32` |
| `uint64` | `u64` | `uint64` |
| `halffloat` | `f16` (was `f32`) | `f16` ¹ (was `float`) |
| `float` | `f32` | `float` |
| `double` | `f64` | `double` |
| `decimal32(5, 2)` | `decimal[5,2]` | `decimal(5,2)` |
| `decimal64(12, 2)` | `decimal[12,2]` | `decimal(12,2)` |
| `decimal128(1, 0)` | `decimal[1,0]` | `decimal(1,0)` |
| `decimal128(10, 2)` | `decimal[10,2]` | `decimal(10,2)` |
| `decimal128(38, 10)` | `decimal[38,10]` | `decimal(38,10)` |
| `decimal256(20, 2)` | `decimal[20,2]` ³ | `decimal(20,2)` ³ |
| `decimal256(38, 2)` | `decimal[38,2]` ³ | `decimal(38,2)` ³ |
| `decimal256(50, 2)` | `decimal(50,2)` ² (was `decimal[50,2]`) | `decimal(50,2)` ² |
| `decimal256(76, 10)` | `decimal(76,10)` ² (was `decimal[76,10]`) | `decimal(76,10)` ² |
| `string` | `str` | `varchar` |
| `large_string` | `str` | `varchar` |
| `string_view` | `str` | `varchar` |
| `binary` | `binary` | `blob` (was `binary`) |
| `large_binary` | `binary` (was `large_binary`) | `blob` (was `large_binary`) |
| `binary_view` | `binary` (was `binary_view`) | `blob` (was `binary_view`) |
| `fixed_size_binary[2]` | `binary` (was `fixed_size_binary[2]`) | `blob` (was `fixed_size_binary[2]`) |
| `fixed_size_binary[16]` | `binary` (was `fixed_size_binary[16]`) | `blob` (was `fixed_size_binary[16]`) |
| `date32[day]` | `date` | `date` |
| `date64[ms]` | `datetime[ms]` (was `date`) | `date` |
| `time32[s]` | `time` | `time` (was `time32[s]`) |
| `time32[ms]` | `time` | `time` (was `time32[ms]`) |
| `time64[us]` | `time` | `time` (was `time64[us]`) |
| `time64[ns]` | `time` | `time_ns` (was `time64[ns]`) |
| `timestamp[s]` | `datetime[ms]` | `timestamp_s` (was `timestamp`) |
| `timestamp[ms]` | `datetime[ms]` | `timestamp_ms` (was `timestamp`) |
| `timestamp[us]` | `datetime[μs]` | `timestamp` |
| `timestamp[ns]` | `datetime[ns]` | `timestamp_ns` (was `timestamp`) |
| `timestamp[s, tz=UTC]` | `datetime[ms, UTC]` | `timestamp with time zone` (was `timestamp`) |
| `timestamp[ms, tz=UTC]` | `datetime[ms, UTC]` | `timestamp with time zone` (was `timestamp`) |
| `timestamp[us, tz=UTC]` | `datetime[μs, UTC]` | `timestamp with time zone` (was `timestamp`) |
| `timestamp[ns, tz=UTC]` | `datetime[ns, UTC]` | `timestamptz_ns` (was `timestamp`) |
| `timestamp[us, tz=utc]` | `datetime[μs, UTC]` (was `datetime[μs, utc]`) | `timestamp with time zone` (was `timestamp`) |
| `timestamp[us, tz=+00:00]` | `datetime[μs, UTC]` (was `datetime[μs, +00:00]`) | `timestamp with time zone` (was `timestamp`) |
| `timestamp[us, tz=-00:00]` | `datetime[μs, Etc/GMT+0]` (was `datetime[μs, -00:00]`) | `timestamp with time zone` (was `timestamp`) |
| `timestamp[us, tz=+0000]` | `datetime[μs, Etc/GMT-0]` (was `datetime[μs, +0000]`) | `timestamp with time zone` (was `timestamp`) |
| `timestamp[us, tz=+05:00]` | `datetime[μs, Etc/GMT-5]` (was `datetime[μs, +05:00]`) | `timestamp with time zone` (was `timestamp`) |
| `timestamp[us, tz=+0500]` | `datetime[μs, Etc/GMT-5]` (was `datetime[μs, +0500]`) | `timestamp with time zone` (was `timestamp`) |
| `timestamp[us, tz=-08:00]` | `datetime[μs, Etc/GMT+8]` (was `datetime[μs, -08:00]`) | `timestamp with time zone` (was `timestamp`) |
| `timestamp[us, tz=+14:00]` | `datetime[μs, Etc/GMT-14]` (was `datetime[μs, +14:00]`) | `timestamp with time zone` (was `timestamp`) |
| `timestamp[us, tz=-12:00]` | `datetime[μs, Etc/GMT+12]` (was `datetime[μs, -12:00]`) | `timestamp with time zone` (was `timestamp`) |
| `timestamp[us, tz=+15:00]` | `timestamp with time zone` ¹ (was `datetime[μs, +15:00]`) | `timestamp with time zone` (was `timestamp`) |
| `timestamp[us, tz=-13:00]` | `timestamp with time zone` ¹ (was `datetime[μs, -13:00]`) | `timestamp with time zone` (was `timestamp`) |
| `timestamp[us, tz=+05:30]` | `timestamp with time zone` ¹ (was `datetime[μs, +05:30]`) | `timestamp with time zone` (was `timestamp`) |
| `timestamp[ns, tz=+05:30]` | `timestamptz_ns` ¹ (was `datetime[ns, +05:30]`) | `timestamptz_ns` (was `timestamp`) |
| `timestamp[us, tz=+00]` | `timestamp with time zone` ¹ (was `datetime[μs, +00]`) | `timestamp with time zone` (was `timestamp`) |
| `timestamp[us, tz=+5:00]` | `timestamp with time zone` ¹ (was `datetime[μs, +5:00]`) | `timestamp with time zone` (was `timestamp`) |
| `timestamp[us, tz=America/New_York]` | `datetime[μs, America/New_York]` | `timestamp with time zone` (was `timestamp`) |
| `timestamp[ns, tz=America/New_York]` | `datetime[ns, America/New_York]` | `timestamptz_ns` (was `timestamp`) |
| `timestamp[ms, tz=Europe/London]` | `datetime[ms, Europe/London]` | `timestamp with time zone` (was `timestamp`) |
| `timestamp[us, tz=Etc/UTC]` | `datetime[μs, Etc/UTC]` | `timestamp with time zone` (was `timestamp`) |
| `timestamp[us, tz=GMT]` | `datetime[μs, GMT]` | `timestamp with time zone` (was `timestamp`) |
| `duration[s]` | `duration[ms]` (was `duration[s]`) | `interval` (was `duration[s]`) |
| `duration[ms]` | `duration[ms]` | `interval` (was `duration[ms]`) |
| `duration[us]` | `duration[μs]` (was `duration[us]`) | `interval` (was `duration[us]`) |
| `duration[ns]` | `duration[ns]` | `interval` (was `duration[ns]`) |
| `month_day_nano_interval` | `interval` ¹ (was `month_day_nano_interval`) | `interval` (was `month_day_nano_interval`) |
| `dictionary<values=string, indices=int32, ordered=0>` | `cat` (was `dictionary<values=string, indices=int32, ordered=0>`) | `varchar` (was `dictionary<values=string, indices=int32, ordered=0>`) |
| `dictionary<values=large_string, indices=int8, ordered=0>` | `cat` (was `dictionary<values=large_string, indices=int8, ordered=0>`) | `varchar` (was `dictionary<values=large_string, indices=int8, ordered=0>`) |
| `dictionary<values=string, indices=uint8, ordered=0>` | `cat` (was `dictionary<values=string, indices=uint8, ordered=0>`) | `varchar` (was `dictionary<values=string, indices=uint8, ordered=0>`) |
| `dictionary<values=string, indices=int32, ordered=1>` | `cat` (was `dictionary<values=string, indices=int32, ordered=1>`) | `varchar` (was `dictionary<values=string, indices=int32, ordered=1>`) |
| `dictionary<values=int32, indices=int32, ordered=0>` | `i32` (was `dictionary<values=int32, indices=int32, ordered=0>`) | `int32` (was `dictionary<values=int32, indices=int32, ordered=0>`) |
| `dictionary<values=int64, indices=int8, ordered=0>` | `i64` (was `dictionary<values=int64, indices=int8, ordered=0>`) | `int64` (was `dictionary<values=int64, indices=int8, ordered=0>`) |
| `dictionary<values=binary, indices=int16, ordered=0>` | `binary` (was `dictionary<values=binary, indices=int16, ordered=0>`) | `blob` (was `dictionary<values=binary, indices=int16, ordered=0>`) |
| `list<item: int32>` | `list[i32]` | `int32[]` (was `list<item: int32>`) |
| `list<element: int32>` | `list[i32]` | `int32[]` (was `list<element: int32>`) |
| `list<item: int64>` | `list[i64]` | `int64[]` (was `list<item: int64>`) |
| `list<item: int8>` | `list[i8]` | `int8[]` (was `list<item: int8>`) |
| `list<item: int16>` | `list[i16]` | `int16[]` (was `list<item: int16>`) |
| `list<item: uint8>` | `list[u8]` | `uint8[]` (was `list<item: uint8>`) |
| `list<item: uint64>` | `list[u64]` | `uint64[]` (was `list<item: uint64>`) |
| `list<item: halffloat>` | `list[f16]` (was `list[f32]`) | `f16[]` ¹ (was `list<item: halffloat>`) |
| `list<item: float>` | `list[f32]` | `float[]` (was `list<item: float>`) |
| `list<item: double>` | `list[f64]` | `double[]` (was `list<item: double>`) |
| `list<item: bool>` | `list[bool]` | `boolean[]` (was `list<item: bool>`) |
| `list<item: string>` | `list[str]` | `varchar[]` (was `list<item: string>`) |
| `list<item: large_string>` | `list[str]` | `varchar[]` (was `list<item: large_string>`) |
| `list<item: binary>` | `list[binary]` | `blob[]` (was `list<item: binary>`) |
| `list<item: fixed_size_binary[4]>` | `list[binary]` (was `list[fixed_size_binary[4]]`) | `blob[]` (was `list<item: fixed_size_binary[4]>`) |
| `list<item: null>` | `list[null]` | `"null"[]` (was `list<item: null>`) |
| `list<item: date32[day]>` | `list[date]` | `date[]` (was `list<item: date32[day]>`) |
| `list<item: date64[ms]>` | `list[datetime[ms]]` (was `list[date]`) | `date[]` (was `list<item: date64[ms]>`) |
| `list<item: time32[s]>` | `list[time]` | `time[]` (was `list<item: time32[s]>`) |
| `list<item: time64[ns]>` | `list[time]` | `time_ns[]` (was `list<item: time64[ns]>`) |
| `list<element: decimal128(10, 2)>` | `list[decimal[10,2]]` | `decimal(10,2)[]` (was `list<element: decimal128(10, 2)>`) |
| `list<item: decimal256(20, 2)>` | `list[decimal[20,2]]` ³ | `decimal(20,2)[]` ³ (was `list<item: decimal256(20, 2)>`) |
| `list<item: decimal256(50, 2)>` | `list[decimal(50,2)]` ² (was `list[decimal[50,2]]`) | `decimal(50,2)[]` ² (was `list<item: decimal256(50, 2)>`) |
| `list<item: timestamp[s]>` | `list[datetime[ms]]` | `timestamp_s[]` (was `list<item: timestamp[s]>`) |
| `list<element: timestamp[us]>` | `list[datetime[μs]]` | `timestamp[]` (was `list<element: timestamp[us]>`) |
| `list<item: timestamp[ns]>` | `list[datetime[ns]]` | `timestamp_ns[]` (was `list<item: timestamp[ns]>`) |
| `list<element: timestamp[us, tz=UTC]>` | `list[datetime[μs, UTC]]` | `timestamp with time zone[]` (was `list<element: timestamp[us, tz=utc]>`) |
| `list<item: timestamp[ns, tz=UTC]>` | `list[datetime[ns, UTC]]` | `timestamptz_ns[]` (was `list<item: timestamp[ns, tz=utc]>`) |
| `list<item: timestamp[us, tz=America/New_York]>` | `list[datetime[μs, America/New_York]]` | `timestamp with time zone[]` (was `list<item: timestamp[us, tz=america/new_york]>`) |
| `list<item: timestamp[us, tz=+05:00]>` | `list[datetime[μs, Etc/GMT-5]]` (was `list[datetime[μs, +05:00]]`) | `timestamp with time zone[]` (was `list<item: timestamp[us, tz=+05:00]>`) |
| `list<item: timestamp[us, tz=+05:30]>` | `list[timestamp with time zone]` ¹ (was `list[datetime[μs, +05:30]]`) | `timestamp with time zone[]` (was `list<item: timestamp[us, tz=+05:30]>`) |
| `list<item: duration[us]>` | `list[duration[μs]]` (was `list[duration[us]]`) | `interval[]` (was `list<item: duration[us]>`) |
| `list<item: duration[ns]>` | `list[duration[ns]]` | `interval[]` (was `list<item: duration[ns]>`) |
| `list<element: month_day_nano_interval>` | `list[interval]` ¹ (was `list[month_day_nano_interval]`) | `interval[]` (was `list<element: month_day_nano_interval>`) |
| `list<item: dictionary<values=string, indices=int32, ordered=0>>` | `list[cat]` (was `list[dictionary<values=string, indices=int32, ordered=0>]`) | `varchar[]` (was `list<item: dictionary<values=string, indices=int32, ordered=0>>`) |
| `list<element: list<element: int32>>` | `list[list[i32]]` | `int32[][]` (was `list<element: list<element: int32>>`) |
| `list<item: list<item: string>>` | `list[list[str]]` | `varchar[][]` (was `list<item: list<item: string>>`) |
| `list<item: list<item: decimal128(5, 1)>>` | `list[list[decimal[5,1]]]` | `decimal(5,1)[][]` (was `list<item: list<item: decimal128(5, 1)>>`) |
| `list<item: list<item: month_day_nano_interval>>` | `list[list[interval]]` ¹ (was `list[list[month_day_nano_interval]]`) | `interval[][]` (was `list<item: list<item: month_day_nano_interval>>`) |
| `list<item: struct<a: int64>>` | `list[struct[1]]` | `struct(a bigint)[]` (was `list<item: struct<a: int64>>`) |
| `list<element: struct<a: int32, b: string>>` | `list[struct[2]]` | `struct(a integer, b varchar)[]` (was `list<element: struct<a: int32, b: string>>`) |
| `list<item: struct<i: month_day_nano_interval>>` | `list[struct[1]]` ¹ | `struct(i interval)[]` (was `list<item: struct<i: month_day_nano_interval>>`) |
| `list<element: map<string, int32>>` | `list[map[str, i32]]` (was `list[map<string, int32>]`) | `map(varchar, integer)[]` (was `list<element: map<string, int32>>`) |
| `list<item: map<string, list<item: int64>>>` | `list[map[str, list[i64]]]` (was `list[map<string, list<item: int64>>]`) | `map(varchar, bigint[])[]` (was `list<item: map<string, list<item: int64>>>`) |
| `large_list<item: int64>` | `list[i64]` | `int64[]` (was `large_list<item: int64>`) |
| `large_list<item: string>` | `list[str]` | `varchar[]` (was `large_list<item: string>`) |
| `large_list<item: month_day_nano_interval>` | `list[interval]` ¹ (was `list[month_day_nano_interval]`) | `interval[]` (was `large_list<item: month_day_nano_interval>`) |
| `list_view<item: int64>` | `list[i64]` ³ (was `list_view<item: int64>`) | `int64[]` (was `list_view<item: int64>`) |
| `list_view<item: string>` | `list[str]` ³ (was `list_view<item: string>`) | `varchar[]` (was `list_view<item: string>`) |
| `list_view<item: month_day_nano_interval>` | `list[interval]` ¹ (was `list_view<item: month_day_nano_interval>`) | `interval[]` (was `list_view<item: month_day_nano_interval>`) |
| `large_list_view<item: int64>` | `list[i64]` ³ (was `large_list_view<item: int64>`) | `int64[]` (was `large_list_view<item: int64>`) |
| `list<item: list_view<item: int64>>` | `list[list[i64]]` ³ (was `list[list_view<item: int64>]`) | `int64[][]` (was `list<item: list_view<item: int64>>`) |
| `fixed_size_list<item: int64>[2]` | `array[i64, 2]` (was `list[i64]`) | `bigint[2]` (was `fixed_size_list<item: int64>[2]`) |
| `fixed_size_list<item: string>[3]` | `array[str, 3]` (was `list[str]`) | `varchar[3]` (was `fixed_size_list<item: string>[3]`) |
| `fixed_size_list<item: null>[1]` | `array[null, 1]` (was `list[null]`) | `"null"[1]` (was `fixed_size_list<item: null>[1]`) |
| `fixed_size_list<item: halffloat>[2]` | `array[f16, 2]` (was `list[f32]`) | `f16[2]` ¹ (was `fixed_size_list<item: halffloat>[2]`) |
| `fixed_size_list<item: decimal128(5, 1)>[2]` | `array[decimal[5,1], 2]` (was `list[decimal[5,1]]`) | `decimal(5,1)[2]` (was `fixed_size_list<item: decimal128(5, 1)>[2]`) |
| `fixed_size_list<item: month_day_nano_interval>[2]` | `array[interval, 2]` ¹ (was `list[month_day_nano_interval]`) | `interval[2]` (was `fixed_size_list<item: month_day_nano_interval>[2]`) |
| `fixed_size_list<item: struct<a: int64>>[2]` | `array[struct[1], 2]` (was `list[struct[1]]`) | `struct(a bigint)[2]` (was `fixed_size_list<item: struct<a: int64>>[2]`) |
| `fixed_size_list<item: list<item: int64>>[2]` | `array[list[i64], 2]` (was `list[list[i64]]`) | `bigint[][2]` (was `fixed_size_list<item: list<item: int64>>[2]`) |
| `fixed_size_list<item: fixed_size_list<item: int64>[3]>[2]` | `array[i64, (2, 3)]` (was `list[list[i64]]`) | `bigint[3][2]` (was `fixed_size_list<item: fixed_size_list<item: int64>[3]>[2]`) |
| `fixed_size_list<item: fixed_size_list<item: fixed_size_list<item: int64>[4]>[3]>[2]` | `array[i64, (2, 3, 4)]` (was `list[list[list[i64]]]`) | `bigint[4][3][2]` (was `fixed_size_list<item: fixed_size_list<item: fixed_size_list<item: int64>[4]>[3]>[2]`) |
| `list<item: fixed_size_list<item: int64>[2]>` | `list[array[i64, 2]]` (was `list[list[i64]]`) | `bigint[2][]` (was `list<item: fixed_size_list<item: int64>[2]>`) |
| `list<item: fixed_size_list<item: fixed_size_list<item: int64>[3]>[2]>` | `list[array[i64, (2, 3)]]` (was `list[list[list[i64]]]`) | `bigint[3][2][]` (was `list<item: fixed_size_list<item: fixed_size_list<item: int64>[3]>[2]>`) |
| `struct<>` | `struct[0]` | `struct` (was `struct<>`) |
| `struct<a: int32, b: string>` | `struct[2]` | `struct(a integer, b varchar)` (was `struct<a: int32, b: string>`) |
| `struct<a: int64, b: string>` | `struct[2]` | `struct(a bigint, b varchar)` (was `struct<a: int64, b: string>`) |
| `struct<c0: int64, c1: string>` | `struct[2]` | `struct(c0 bigint, c1 varchar)` (was `struct<c0: int64, c1: string>`) |
| `struct<a: int8, b: int16, c: int64, e: float, f: double, g: bool, h: date32[day], i: binary, j: uint8, k: uint16, l: uint32, m: uint64>` | `struct[12]` | `struct(a tinyint, b smallint, c bigint, e float, f double, g boolean, h date, i blob, j utinyint, k usmallint, l uinteger, m ubigint)` (was `struct<a: int8, b: int16, c: int64, e: float, f: double, g: bool, h: date32[day], i: binary, j: uint8, k: uint16, l: uint32, m: uint64>`) |
| `struct<t: timestamp[us, tz=UTC], n: timestamp[us], s: timestamp[s], ms: timestamp[ms], ns: timestamp[ns], z: timestamp[ns, tz=UTC], ny: timestamp[us, tz=America/New_York], p: timestamp[us, tz=+05:30], t32: time32[ms], t64: time64[ns], d64: date64[ms], du: duration[us], iv: month_day_nano_interval>` | `struct[13]` ¹ | `struct(t timestamp with time zone, n timestamp, s timestamp_s, ms timestamp_ms, ns timestamp_ns, z timestamptz_ns, ny timestamp with time zone, p timestamp with time zone, t32 time, t64 time_ns, d64 date, du interval, iv interval)` (was `struct<t: timestamp[us, tz=utc], n: timestamp[us], s: timestamp[s], ms: timestamp[ms], ns: timestamp[ns], z: timestamp[ns, tz=utc], ny: timestamp[us, tz=america/new_york], p: timestamp[us, tz=+05:30], t32: time32[ms], t64: time64[ns], d64: date64[ms], du: duration[us], iv: month_day_nano_interval>`) |
| `struct<ts: timestamp[us, tz=UTC], d: decimal128(3, 1), day: date32[day]>` | `struct[3]` | `struct(ts timestamp with time zone, d decimal(3,1), "day" date)` (was `struct<ts: timestamp[us, tz=utc], d: decimal128(3, 1), day: date32[day]>`) |
| `struct<s: string, ls: large_string, vs: string_view, lb: large_binary, vb: binary_view, fb: fixed_size_binary[2]>` | `struct[6]` | `struct(s varchar, ls varchar, vs varchar, lb blob, vb blob, fb blob)` (was `struct<s: string, ls: large_string, vs: string_view, lb: large_binary, vb: binary_view, fb: fixed_size_binary[2]>`) |
| `struct<n: null>` | `struct[1]` | `struct(n "null")` (was `struct<n: null>`) |
| `struct<h: halffloat>` | `struct[1]` | `struct(h f16)` ¹ (was `struct<h: halffloat>`) |
| `struct<x: decimal32(5, 2)>` | `struct[1]` | `struct(x decimal(5,2))` (was `struct<x: decimal32(5, 2)>`) |
| `struct<x: decimal256(20, 2)>` | `struct[1]` ³ | `struct(x decimal(20,2))` ³ (was `struct<x: decimal256(20, 2)>`) |
| `struct<x: decimal256(50, 2)>` | `struct[1]` ² | `struct(x decimal(50,2))` ² (was `struct<x: decimal256(50, 2)>`) |
| `struct<l: list<item: int32>>` | `struct[1]` | `struct(l integer[])` (was `struct<l: list<item: int32>>`) |
| `struct<l: list<item: null>>` | `struct[1]` | `struct(l "null"[])` (was `struct<l: list<item: null>>`) |
| `struct<l: list<item: list<item: string>>>` | `struct[1]` | `struct(l varchar[][])` (was `struct<l: list<item: list<item: string>>>`) |
| `struct<f: fixed_size_list<item: int64>[2]>` | `struct[1]` | `struct(f bigint[2])` (was `struct<f: fixed_size_list<item: int64>[2]>`) |
| `struct<v: list_view<item: int64>>` | `struct[1]` ³ | `struct(v bigint[])` (was `struct<v: list_view<item: int64>>`) |
| `struct<d: dictionary<values=string, indices=int32, ordered=0>>` | `struct[1]` ³ | `struct(d varchar)` (was `struct<d: dictionary<values=string, indices=int32, ordered=0>>`) |
| `struct<s: struct<x: int64>>` | `struct[1]` | `struct(s struct(x bigint))` (was `struct<s: struct<x: int64>>`) |
| `struct<inner: struct<x: int64>, arr: list<item: int64>>` | `struct[2]` | `struct("inner" struct(x bigint), arr bigint[])` (was `struct<inner: struct<x: int64>, arr: list<item: int64>>`) |
| `struct<m: map<string, list<item: int64>>>` | `struct[1]` | `struct(m map(varchar, bigint[]))` (was `struct<m: map<string, list<item: int64>>>`) |
| `struct<key: int32, value: int32, name: int32, type: int32, day: int32, dec: int32, select: int32, inner: int32, order: int32, map: int32, time: int32, year: int32, data: int32, text: int32, user: int32, json: int32, interval: int32>` | `struct[17]` | `struct("key" integer, "value" integer, "name" integer, "type" integer, "day" integer, "dec" integer, "select" integer, "inner" integer, "order" integer, "map" integer, "time" integer, "year" integer, "data" integer, "text" integer, "user" integer, "json" integer, "interval" integer)` (was `struct<key: int32, value: int32, name: int32, type: int32, day: int32, dec: int32, select: int32, inner: int32, order: int32, map: int32, time: int32, year: int32, data: int32, text: int32, user: int32, json: int32, interval: int32>`) |
| `struct<id: int32, ts: int32, x: int32, arr: int32, list: int32, date: int32, count: int32, sum: int32, _x: int32, _: int32, a1: int32, z_9: int32>` | `struct[12]` | `struct(id integer, ts integer, x integer, arr integer, list integer, date integer, count integer, sum integer, _x integer, _ integer, a1 integer, z_9 integer)` (was `struct<id: int32, ts: int32, x: int32, arr: int32, list: int32, date: int32, count: int32, sum: int32, _x: int32, _: int32, a1: int32, z_9: int32>`) |
| `struct<1a: int32, 1: int32, a-b: int32, a b: int32, a.b: int32, a$: int32, q"q: int32, É: int32, aé: int32, <a&b>: int32>` | `struct[10]` | `struct("1a" integer, "1" integer, "a-b" integer, "a b" integer, "a.b" integer, "a$" integer, "q""q" integer, "É" integer, "aé" integer, "<a&b>" integer)` (was `struct<1a: int32, 1: int32, a-b: int32, a b: int32, a.b: int32, a$: int32, q"q: int32, é: int32, aé: int32, <a&b>: int32>`) |
| `struct<A: int32, Abc: int32, MiXed_9: int32, Key: int32, SELECT: int32, A b: int32>` | `struct[6]` | `struct(a integer, abc integer, mixed_9 integer, "key" integer, "select" integer, "a b" integer)` (was `struct<a: int32, abc: int32, mixed_9: int32, key: int32, select: int32, a b: int32>`) |
| `struct<a: string, : int32>` | `struct[2]` | `struct(a varchar, "" integer)` (was `struct<a: string, : int32>`) |
| `map<string, int32>` | `map[str, i32]` (was `map<string, int32>`) | `map(varchar, integer)` (was `map<string, int32>`) |
| `map<string, int64>` | `map[str, i64]` (was `map<string, int64>`) | `map(varchar, bigint)` (was `map<string, int64>`) |
| `map<int32, string>` | `map[i32, str]` (was `map<int32, string>`) | `map(integer, varchar)` (was `map<int32, string>`) |
| `map<uint8, int8>` | `map[u8, i8]` (was `map<uint8, int8>`) | `map(utinyint, tinyint)` (was `map<uint8, int8>`) |
| `map<string, null>` | `map[str, null]` (was `map<string, null>`) | `map(varchar, "null")` (was `map<string, null>`) |
| `map<string, halffloat>` | `map[str, f16]` (was `map<string, halffloat>`) | `map(varchar, f16)` ¹ (was `map<string, halffloat>`) |
| `map<string, decimal128(10, 2)>` | `map[str, decimal[10,2]]` (was `map<string, decimal128(10, 2)>`) | `map(varchar, decimal(10,2))` (was `map<string, decimal128(10, 2)>`) |
| `map<string, decimal256(50, 2)>` | `map[str, decimal(50,2)]` ² (was `map<string, decimal256(50, 2)>`) | `map(varchar, decimal(50,2))` ² (was `map<string, decimal256(50, 2)>`) |
| `map<string, timestamp[us, tz=UTC]>` | `map[str, datetime[μs, UTC]]` (was `map<string, timestamp[us, tz=utc]>`) | `map(varchar, timestamp with time zone)` (was `map<string, timestamp[us, tz=utc]>`) |
| `map<string, timestamp[us, tz=+05:00]>` | `map[str, datetime[μs, Etc/GMT-5]]` (was `map<string, timestamp[us, tz=+05:00]>`) | `map(varchar, timestamp with time zone)` (was `map<string, timestamp[us, tz=+05:00]>`) |
| `map<string, timestamp[us, tz=+05:30]>` | `map[str, timestamp with time zone]` ¹ (was `map<string, timestamp[us, tz=+05:30]>`) | `map(varchar, timestamp with time zone)` (was `map<string, timestamp[us, tz=+05:30]>`) |
| `map<string, timestamp[ns]>` | `map[str, datetime[ns]]` (was `map<string, timestamp[ns]>`) | `map(varchar, timestamp_ns)` (was `map<string, timestamp[ns]>`) |
| `map<string, duration[ms]>` | `map[str, duration[ms]]` (was `map<string, duration[ms]>`) | `map(varchar, interval)` (was `map<string, duration[ms]>`) |
| `map<string, month_day_nano_interval>` | `map[str, interval]` ¹ (was `map<string, month_day_nano_interval>`) | `map(varchar, interval)` (was `map<string, month_day_nano_interval>`) |
| `map<string, dictionary<values=string, indices=int32, ordered=0>>` | `map[str, cat]` (was `map<string, dictionary<values=string, indices=int32, ordered=0>>`) | `map(varchar, varchar)` (was `map<string, dictionary<values=string, indices=int32, ordered=0>>`) |
| `map<string_view, binary_view>` | `map[str, binary]` (was `map<string_view, binary_view>`) | `map(varchar, blob)` (was `map<string_view, binary_view>`) |
| `map<large_string, large_binary>` | `map[str, binary]` (was `map<large_string, large_binary>`) | `map(varchar, blob)` (was `map<large_string, large_binary>`) |
| `map<string, fixed_size_binary[4]>` | `map[str, binary]` (was `map<string, fixed_size_binary[4]>`) | `map(varchar, blob)` (was `map<string, fixed_size_binary[4]>`) |
| `map<string, list<element: int32>>` | `map[str, list[i32]]` (was `map<string, list<element: int32>>`) | `map(varchar, integer[])` (was `map<string, list<element: int32>>`) |
| `map<string, list<item: list<item: int64>>>` | `map[str, list[list[i64]]]` (was `map<string, list<item: list<item: int64>>>`) | `map(varchar, bigint[][])` (was `map<string, list<item: list<item: int64>>>`) |
| `map<string, fixed_size_list<item: int64>[2]>` | `map[str, array[i64, 2]]` (was `map<string, fixed_size_list<item: int64>[2]>`) | `map(varchar, bigint[2])` (was `map<string, fixed_size_list<item: int64>[2]>`) |
| `map<string, struct<x: double>>` | `map[str, struct[1]]` (was `map<string, struct<x: double>>`) | `map(varchar, struct(x double))` (was `map<string, struct<x: double>>`) |
| `map<string, map<string, int64>>` | `map[str, map[str, i64]]` (was `map<string, map<string, int64>>`) | `map(varchar, map(varchar, bigint))` (was `map<string, map<string, int64>>`) |
| `map<struct<a: int32>, string>` | `map[struct[1], str]` (was `map<struct<a: int32>, string>`) | `map(struct(a integer), varchar)` (was `map<struct<a: int32>, string>`) |
| `map<list<element: int32>, string>` | `map[list[i32], str]` (was `map<list<element: int32>, string>`) | `map(integer[], varchar)` (was `map<list<element: int32>, string>`) |

### Pins changed by this section

Under `duckdb` and `polars` only; no pin under `spark` changed.

- `test_facade_5_display_goldens.py::test_display_goldens_match_committed_bytes` (`facade_5_display_goldens.json`,
  re-recorded with `REPARK_FACADE_5_RECORD_GOLDENS=1`), five cases, only the type row's text and the width of the
  column it sits in:
  - `duckdb_nested`: `struct<a: int32, b: string>` → `struct(a integer, b varchar)`, `list<item: int32>` →
    `int32[]`, `map<string, int32>` → `map(varchar, integer)`;
  - `duckdb_scalars`: `timestamp` → `timestamp with time zone`, `binary` → `blob`;
  - `polars_nested_true`, `polars_nested_trunc10`, `polars_nested_trunc2`: `map<string, int32>` → `map[str, i32]`.
- `test_notebook_display.py`: `test_the_notebook_table_is_the_reference_table` compares every recorded page twice,
  with the first round's type texts put back (the look, byte for byte) and with the style's labels on its type line;
  `test_a_fresh_session_shows_the_table_on_both_doors`, `test_runtime_settings_switch_the_table_as_builder_settings_do`,
  `test_styled_repr_html_follows_eager_eval_enabled` and
  `test_the_native_door_shows_the_table_under_every_style_setting` expect the recorded page with `i64` (`int64`
  under `duckdb`, `str` for the strings case) on its type line instead of `bigint`, `string` and `int64`.
  `notebook_display_reference.json` is unchanged.
