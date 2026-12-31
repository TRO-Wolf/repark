from __future__ import annotations

import argparse
import json
import math
import re
import struct
import sys
from collections.abc import Callable
from decimal import Decimal
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
from _spark_aggregate_frame_values_1_frames import (
    WRITE_SCHEMA,
    WRITE_SELECT,
    frame_cells,
    frame_tables,
)
from _spark_aggregate_frame_values_1_limits import limit_cells, limit_tables
from _spark_aggregate_frame_values_1_nan import nan_cells, nan_tables
from _spark_aggregate_frame_values_1_stat import stat_cells, stat_tables

FIXTURE = Path(__file__).resolve().parent / "spark_aggregate_frame_values_1_spark_oracle.json"
ANSI_MODES: tuple[str, ...] = ("true", "false")
CATALOG = "sw2aggcat"
NAN = float("nan")
SIGNED = [NAN, -0.0, 0.0, None, 2.0, NAN]
NUMERIC_TYPES: dict[str, pa.DataType] = {
    "tinyint": pa.int8(),
    "smallint": pa.int16(),
    "int": pa.int32(),
    "bigint": pa.int64(),
    "float": pa.float32(),
    "double": pa.float64(),
    "decimal": pa.decimal128(11, 2),
}
ARRANGEMENTS: dict[str, list[Any]] = {
    "nan-first": [NAN, 1.0, -0.0, 0.0, 3.0],
    "nan-middle": [1.0, -0.0, NAN, 0.0, 3.0],
    "nan-last": [1.0, -0.0, 0.0, 3.0, NAN],
    "zero-first": [0.0, -0.0, 1.0, None, 3.0],
    "negzero-first": [-0.0, 0.0, 1.0, None, 3.0],
    "zeros-last": [1.0, 3.0, None, -0.0, 0.0],
    "null-first": [None, 1.0, -0.0, 3.0, 0.0],
    "null-middle": [1.0, -0.0, None, 3.0, 0.0],
    "null-last": [1.0, -0.0, 3.0, 0.0, None],
    "all-null": [None, None, None, None, None],
    "one": [None, None, 4.0, None, None],
}
GROUPS = ["a", "a", "a", "b", "b"]
YS = [2.0, 1.0, 5.0, 4.0, 7.0]


def _typed(values: list[Any], data_type: pa.DataType) -> pa.Array:
    if pa.types.is_floating(data_type):
        return pa.array(values, data_type)
    converted: list[Any] = []
    for value in values:
        if value is None or math.isnan(value):
            converted.append(None)
        elif pa.types.is_decimal(data_type):
            converted.append(Decimal(str(abs(value) + 0.25)))
        else:
            converted.append(int(abs(value)))
    return pa.array(converted, data_type)


def tables() -> dict[str, pa.Table]:
    found: dict[str, pa.Table] = {
        "agg_nan": pa.table(
            {
                "x": pa.array(SIGNED, pa.float64()),
                "xf": pa.array(SIGNED, pa.float32()),
                "id": pa.array(range(6), pa.int32()),
                "y": pa.array([1, 2, None, 4, 5, 6], pa.int32()),
            }
        ),
        "agg_zero_first": pa.table({"x": pa.array([0.0, -0.0, None], pa.float64())}),
        "agg_negzero_first": pa.table({"x": pa.array([-0.0, 0.0, None], pa.float64())}),
        "agg_i32": pa.table(
            {"x": pa.array([2, 2, 4, None], pa.int32()), "y": pa.array([1, 2, None, 4], pa.int32())}
        ),
        "agg_dec": pa.table(
            {
                "x": pa.array(
                    [Decimal("2.00"), Decimal("2.00"), Decimal("4.00"), None], pa.decimal128(11, 2)
                ),
                "y": pa.array([1, 2, None, 4], pa.int32()),
            }
        ),
        "agg_allnull": pa.table({"x": pa.array([None, None], pa.int32())}),
        "agg_empty": pa.table({"x": pa.array([], pa.int32())}),
        "agg_array": pa.table(
            {"x": pa.array([[1, None], [1, None], [2], None], pa.list_(pa.int32()))}
        ),
        "audit": pa.table(
            {
                "i": pa.array([1, None, 3, 4, 5, 6], pa.int32()),
                "f": [1.0, NAN, None, -0.0, 0.0, 8.0],
                "j": [2, 3, 6, 8, None, 12],
                "txt": ["a", "b", None, "a", "b", "e"],
                "b": [True, False, None, True, False, None],
                "ff": pa.array([1.0, NAN, None, -0.0, 0.0, 8.0], pa.float32()),
            }
        ),
        "win": pa.table(
            {
                "id": pa.array(range(10), pa.int32()),
                "g": ["a", "a", "a", "a", "a", "a", "a", "b", "b", None],
                "k": pa.array([None, None, 0, 0, 1, 2, 4, 0, 1, 0], pa.int32()),
                "v": pa.array([None, 1, 2, 3, None, 4, 5, 10, None, 20], pa.int32()),
            }
        ),
        "ties": pa.table(
            {
                "i": pa.array(range(1, 9), pa.int32()),
                "g": ["a", "a", "a", "a", "a", "b", "b", "b"],
                "x": pa.array([0.0, -0.0, 5.0, NAN, -0.0, None, None, 3.0], pa.float64()),
                "y": pa.array([2.0, 1.0, 4.0, 3.0, 9.0, 0.7, 1.5, 2.5], pa.float64()),
            }
        ),
        "method": pa.table(
            {
                "k": pa.array([1, 2, 2, None], pa.int32()),
                "v": pa.array([3, 2, 2, 1], pa.int32()),
                "t": ["ABC", "ab", "ab", None],
            }
        ),
        "piv": pa.table(
            {
                "g": ["a", "a", "a", "a", "b", "b", "c", None],
                "p": ["u", "u", "v", None, "u", None, "v", "u"],
                "v": pa.array([1, None, 2, 3, None, 2, 4, 5], pa.int32()),
                "w": pa.array([1, 2, 3, 4, 5, 6, 7, 8], pa.int32()),
            }
        ),
        "jl": pa.table(
            {
                "k": pa.array([1, 1, 2, None, None], pa.int32()),
                "a": ["l1", "l2", "l3", "ln1", "ln2"],
                "same": [10, 11, 12, 13, 14],
            }
        ),
        "jr": pa.table(
            {
                "k": pa.array([1, 1, 3, None, None], pa.int32()),
                "b": ["r1", "r2", "r3", "rn1", "rn2"],
                "same": [20, 21, 22, 23, 24],
            }
        ),
        "ct_null": pa.table({"txt": ["x", "null", None], "b": [True, False, None]}),
        "ct_tick": pa.table({"c1": ["x", "y", None, "x"], "c2": ["a`b", "a`b", None, "c"]}),
    }
    for arrangement, values in ARRANGEMENTS.items():
        columns: dict[str, pa.Array] = {
            "i": pa.array(range(len(values)), pa.int32()),
            "g": pa.array(GROUPS, pa.string()),
            "y": pa.array(YS, pa.float64()),
        }
        for type_name, data_type in NUMERIC_TYPES.items():
            columns[f"x_{type_name}"] = _typed(values, data_type)
        found[f"grid_{arrangement.replace('-', '_')}"] = pa.table(columns)
    found.update(nan_tables())
    found.update(stat_tables())
    found.update(limit_tables())
    found.update(frame_tables())
    return found


def views(session: Any, root: Path) -> dict[str, Any]:
    frames: dict[str, Any] = {}
    root.mkdir(parents=True, exist_ok=True)
    for name, table in tables().items():
        path = root / f"{name}.parquet"
        pq.write_table(table, path)
        frame = session.read.parquet(str(path))
        frame.createOrReplaceTempView(name)
        frames[name] = frame
    return frames


def render(value: Any) -> Any:
    if isinstance(value, float):
        return "nan" if math.isnan(value) else value.hex()
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, (list, tuple)):
        return [render(item) for item in value]
    return value


def render_bits(value: Any) -> Any:
    if isinstance(value, float):
        return struct.pack(">d", value).hex()
    if isinstance(value, (list, tuple)):
        return [render_bits(item) for item in value]
    return render(value)


def _ordered(value: Any) -> Any:
    if isinstance(value, list):
        return sorted((_ordered(item) for item in value), key=json.dumps)
    return value


def outcome(error: Exception) -> str:
    condition = re.search(r"\[([A-Z][A-Z0-9_]+)\]", str(error))
    return f"{type(error).__name__}:{condition.group(1) if condition else '-'}"


def answer(build: Callable[[], Any], shape: str) -> dict[str, Any]:
    shown = render_bits if shape == "bits" else render
    try:
        result = build()
        if hasattr(result, "collect"):
            rows = [shown(list(row)) for row in result.collect()]
        else:
            rows = [[shown(result)]]
    except Exception as error:
        return {"error": outcome(error)}
    if shape in ("rows", "bits"):
        return {"value": rows}
    if shape == "rowset":
        return {"value": sorted(rows, key=json.dumps)}
    return {"value": sorted((_ordered(row) for row in rows), key=json.dumps)}


Cell = tuple[str, str, Callable[[Any, dict[str, Any], Any, Any], Any]]


def _kernel_cells() -> list[Cell]:
    cells: list[Cell] = []
    for table in ("agg_i32", "agg_nan", "agg_allnull", "agg_empty", "agg_array"):
        cells += [
            (
                f"array_agg/sql/{table}",
                "bag",
                lambda s, t, fn, w, n=table: s.sql(f"SELECT array_agg(x) AS z FROM {n}"),
            ),
            (
                f"collect_list/sql/{table}",
                "bag",
                lambda s, t, fn, w, n=table: s.sql(f"SELECT collect_list(x) AS z FROM {n}"),
            ),
            (
                f"array_agg-distinct/sql/{table}",
                "bag",
                lambda s, t, fn, w, n=table: s.sql(f"SELECT array_agg(DISTINCT x) AS z FROM {n}"),
            ),
            (
                f"array_agg/expr/{table}",
                "bag",
                lambda s, t, fn, w, n=table: t[n].agg(fn.expr("array_agg(x)").alias("z")),
            ),
            (
                f"array_agg/typed/{table}",
                "bag",
                lambda s, t, fn, w, n=table: t[n].agg(fn.array_agg("x").alias("z")),
            ),
        ]
    cells += [
        (
            "array_agg/sql-grouped/agg_i32",
            "bag",
            lambda s, t, fn, w: s.sql(
                "SELECT y IS NULL AS g, array_agg(x) AS z FROM agg_i32 GROUP BY y IS NULL"
            ),
        ),
        (
            "collect_list-distinct/sql/agg_nan",
            "bag",
            lambda s, t, fn, w: s.sql("SELECT collect_list(DISTINCT x) AS z FROM agg_nan"),
        ),
        (
            "array_agg/view/agg_nan",
            "bag",
            lambda s, t, fn, w: _view(s, "sw2_agg_view", "SELECT array_agg(x) AS z FROM agg_nan"),
        ),
        (
            "array_agg/cached/agg_nan",
            "bag",
            lambda s, t, fn, w: _cached(s, "SELECT array_agg(x) AS z FROM agg_nan"),
        ),
    ]
    for table, where in (
        ("agg_nan", ""),
        ("agg_nan", " WHERE isnan(x)"),
        ("agg_nan", " WHERE x = 0"),
        ("agg_zero_first", ""),
        ("agg_negzero_first", ""),
    ):
        tag = f"{table}{where.replace(' ', '_')}"
        cells += [
            (
                f"collect_set/sql/{tag}",
                "bag",
                lambda s, t, fn, w, n=table, cond=where: s.sql(
                    f"SELECT collect_set(x) AS z FROM {n}{cond}"
                ),
            ),
            (
                f"collect_set-distinct/sql/{tag}",
                "bag",
                lambda s, t, fn, w, n=table, cond=where: s.sql(
                    f"SELECT collect_set(DISTINCT x) AS z FROM {n}{cond}"
                ),
            ),
            (
                f"collect_set/expr/{tag}",
                "bag",
                lambda s, t, fn, w, n=table, cond=where: _where(t[n], cond).agg(
                    fn.expr("collect_set(x)").alias("z")
                ),
            ),
            (
                f"collect_set/typed/{tag}",
                "bag",
                lambda s, t, fn, w, n=table, cond=where: _where(t[n], cond).agg(
                    fn.collect_set("x").alias("z")
                ),
            ),
        ]
    cells += [
        (
            "collect_set/sql-float/agg_nan",
            "bag",
            lambda s, t, fn, w: s.sql("SELECT collect_set(xf) AS z FROM agg_nan"),
        ),
        (
            "collect_set/typed-float/agg_nan",
            "bag",
            lambda s, t, fn, w: t["agg_nan"].agg(fn.collect_set("xf").alias("z")),
        ),
        (
            "collect_set/typed-grouped/agg_nan",
            "bag",
            lambda s, t, fn, w: (
                t["agg_nan"]
                .groupBy((fn.col("id") % 2).alias("g"))
                .agg(fn.collect_set("x").alias("z"))
            ),
        ),
        (
            "collect_set/sql-sorted/agg_nan",
            "rows",
            lambda s, t, fn, w: s.sql("SELECT sort_array(collect_set(x)) AS z FROM agg_nan"),
        ),
    ]
    for table in ("agg_zero_first", "agg_negzero_first", "agg_nan"):
        cells += [
            (
                f"min-max/sql/{table}",
                "rows",
                lambda s, t, fn, w, n=table: s.sql(f"SELECT min(x) AS lo, max(x) AS hi FROM {n}"),
            ),
            (
                f"min-max-distinct/sql/{table}",
                "rows",
                lambda s, t, fn, w, n=table: s.sql(
                    f"SELECT min(DISTINCT x) AS lo, max(DISTINCT x) AS hi FROM {n}"
                ),
            ),
            (
                f"min-max/typed/{table}",
                "rows",
                lambda s, t, fn, w, n=table: t[n].agg(
                    fn.min("x").alias("lo"), fn.max("x").alias("hi")
                ),
            ),
            (
                f"min-max/expr/{table}",
                "rows",
                lambda s, t, fn, w, n=table: t[n].agg(
                    fn.expr("min(x)").alias("lo"), fn.expr("max(x)").alias("hi")
                ),
            ),
            (f"min-max/dict/{table}", "rows", lambda s, t, fn, w, n=table: t[n].agg({"x": "min"})),
        ]
    cells += [
        (
            "min-max/typed-float/agg_nan",
            "rows",
            lambda s, t, fn, w: t["agg_nan"].agg(
                fn.min("xf").alias("lo"), fn.max("xf").alias("hi")
            ),
        ),
        (
            "min-max/grouped/ties",
            "rowset",
            lambda s, t, fn, w: (
                t["ties"].groupBy("g").agg(fn.min("x").alias("lo"), fn.max("x").alias("hi"))
            ),
        ),
        (
            "min-max/grouped-sql/ties",
            "rowset",
            lambda s, t, fn, w: s.sql("SELECT g, min(x) AS lo, max(x) AS hi FROM ties GROUP BY g"),
        ),
        (
            "min-max/view/agg_negzero_first",
            "rows",
            lambda s, t, fn, w: _view(
                s, "sw2_minmax_view", "SELECT min(x) AS lo, max(x) AS hi FROM agg_negzero_first"
            ),
        ),
    ]
    for table, left, right in (
        ("agg_nan", "x", "y"),
        ("agg_i32", "x", "y"),
        ("agg_dec", "x", "y"),
        ("audit", "i", "j"),
    ):
        cells += [
            (
                f"corr/sql/{table}",
                "rows",
                lambda s, t, fn, w, n=table, a=left, b=right: s.sql(
                    f"SELECT corr({a}, {b}) AS c, regr_r2({a}, {b}) AS r FROM {n}"
                ),
            ),
            (
                f"corr/typed/{table}",
                "rows",
                lambda s, t, fn, w, n=table, a=left, b=right: t[n].agg(
                    fn.corr(a, b).alias("c"), fn.regr_r2(a, b).alias("r")
                ),
            ),
            (
                f"corr/expr/{table}",
                "rows",
                lambda s, t, fn, w, n=table, a=left, b=right: t[n].agg(
                    fn.expr(f"corr({a}, {b})").alias("c")
                ),
            ),
            (
                f"regr_r2/swapped/{table}",
                "rows",
                lambda s, t, fn, w, n=table, a=left, b=right: s.sql(
                    f"SELECT regr_r2({b}, {a}) AS r FROM {n}"
                ),
            ),
        ]
    cells += [
        (
            "corr/grouped/ties",
            "rowset",
            lambda s, t, fn, w: (
                t["ties"]
                .groupBy("g")
                .agg(fn.corr("x", "y").alias("c"), fn.regr_r2("y", "x").alias("r"))
            ),
        ),
    ]
    return cells


def _view(session: Any, name: str, sql: str) -> Any:
    session.sql(f"CREATE OR REPLACE TEMPORARY VIEW {name} AS {sql}")
    return session.table(name)


def _cached(session: Any, sql: str) -> Any:
    frame = session.sql(sql)
    frame.cache()
    return frame


def _where(frame: Any, where: str) -> Any:
    return frame.filter(where.replace(" WHERE ", "")) if where else frame


def _window_cells() -> list[Cell]:
    cells: list[Cell] = []
    for order in ("asc", "desc"):
        cells.append(
            (
                f"window-default/typed/{order}",
                "rowset",
                lambda s, t, fn, w, o=order: t["win"].select(
                    "id",
                    *[
                        getattr(fn, name)("v")
                        .over(
                            w.partitionBy("g").orderBy(getattr(fn.col("k"), f"{o}_nulls_first")())
                        )
                        .alias(name)
                        for name in ("sum", "count", "avg", "min", "max")
                    ],
                ),
            )
        )
    cells += [
        (
            "window-default/typed-last",
            "rowset",
            lambda s, t, fn, w: t["win"].select(
                "id",
                fn.last("v").over(w.partitionBy("g").orderBy("k")).alias("z"),
                fn.collect_list("v").over(w.partitionBy("g").orderBy("k")).alias("l"),
            ),
        ),
        (
            "window-default/typed-unpartitioned",
            "rowset",
            lambda s, t, fn, w: t["method"].select(
                "v", fn.sum("k").over(w.orderBy("v")).alias("x")
            ),
        ),
        (
            "window-default/typed-partitioned",
            "rowset",
            lambda s, t, fn, w: t["method"].select(
                "v", fn.sum("k").over(w.orderBy("v").partitionBy("k")).alias("x")
            ),
        ),
        (
            "window-default/sql",
            "rowset",
            lambda s, t, fn, w: s.sql(
                "SELECT id, sum(v) OVER (PARTITION BY g ORDER BY k) AS z FROM win"
            ),
        ),
        (
            "window-default/expr",
            "rowset",
            lambda s, t, fn, w: t["win"].select(
                "id", fn.expr("sum(v) OVER (PARTITION BY g ORDER BY k)").alias("z")
            ),
        ),
        (
            "window-rows-explicit/typed",
            "rowset",
            lambda s, t, fn, w: t["win"].select(
                "id",
                fn.sum("v")
                .over(
                    w.partitionBy("g").orderBy("k").rowsBetween(w.unboundedPreceding, w.currentRow)
                )
                .alias("z"),
            ),
        ),
        (
            "window-null-frame/typed",
            "rowset",
            lambda s, t, fn, w: t["win"].select(
                "id",
                fn.min("v").over(w.partitionBy("g").orderBy("id").rowsBetween(0, 0)).alias("lo"),
                fn.max("v").over(w.partitionBy("g").orderBy("id").rowsBetween(0, 0)).alias("hi"),
            ),
        ),
        (
            "window-null-frame/sql",
            "rowset",
            lambda s, t, fn, w: s.sql(
                "SELECT id, min(v) OVER (PARTITION BY g ORDER BY id ROWS BETWEEN CURRENT ROW AND "
                "CURRENT ROW) AS lo, max(v) OVER (PARTITION BY g ORDER BY id ROWS BETWEEN CURRENT "
                "ROW AND CURRENT ROW) AS hi FROM win"
            ),
        ),
        (
            "window-peer/sql",
            "rowset",
            lambda s, t, fn, w: s.sql(
                "SELECT id, min(v) OVER (PARTITION BY g ORDER BY k RANGE BETWEEN CURRENT ROW AND "
                "CURRENT ROW) AS z FROM win"
            ),
        ),
        (
            "window-ties/typed",
            "rowset",
            lambda s, t, fn, w: t["ties"].select(
                "i",
                fn.min("x").over(w.partitionBy("g").orderBy("i").rowsBetween(-1, 0)).alias("lo"),
                fn.max("x").over(w.partitionBy("g").orderBy("i").rowsBetween(-1, 0)).alias("hi"),
                fn.min("x").over(w.partitionBy("g").orderBy("i").rowsBetween(0, 1)).alias("ahead"),
            ),
        ),
        (
            "window-ties/sql",
            "rowset",
            lambda s, t, fn, w: s.sql(
                "SELECT i, min(x) OVER (PARTITION BY g ORDER BY i ROWS BETWEEN 1 PRECEDING AND "
                "CURRENT ROW) AS lo, max(x) OVER (PARTITION BY g ORDER BY i ROWS BETWEEN 1 "
                "PRECEDING AND CURRENT ROW) AS hi, min(x) OVER (PARTITION BY g ORDER BY i) AS run "
                "FROM ties"
            ),
        ),
        (
            "window-corr/sql",
            "rowset",
            lambda s, t, fn, w: s.sql(
                "SELECT i, corr(x, y) OVER (PARTITION BY g ORDER BY i ROWS BETWEEN 1 PRECEDING AND "
                "1 FOLLOWING) AS c, regr_r2(y, x) OVER (PARTITION BY g ORDER BY i ROWS BETWEEN 2 "
                "PRECEDING AND CURRENT ROW) AS r, corr(x, y) OVER (PARTITION BY g ORDER BY i) "
                "AS run FROM ties"
            ),
        ),
        (
            "window-corr/typed",
            "rowset",
            lambda s, t, fn, w: t["ties"].select(
                "i",
                fn.corr("x", "y")
                .over(w.partitionBy("g").orderBy("i").rowsBetween(-1, 1))
                .alias("c"),
                fn.corr("y", "i").over(w.partitionBy("g").orderBy("i")).alias("run"),
            ),
        ),
    ]
    return cells


def _facade_cells() -> list[Cell]:
    cells: list[Cell] = [
        ("stat.corr/i-f", "rows", lambda s, t, fn, w: t["audit"].stat.corr("i", "f")),
        ("stat.corr/i-j", "rows", lambda s, t, fn, w: t["audit"].stat.corr("i", "j")),
        ("stat.corr/j-ff", "rows", lambda s, t, fn, w: t["audit"].corr("j", "ff")),
        (
            "stat.corr/one",
            "rows",
            lambda s, t, fn, w: t["audit"].filter("i = 1").stat.corr("i", "j"),
        ),
        ("stat.cov/i-j", "rows", lambda s, t, fn, w: t["audit"].stat.cov("i", "j")),
        ("stat.cov/i-f", "rows", lambda s, t, fn, w: t["audit"].stat.cov("i", "f")),
        ("stat.cov/one", "rows", lambda s, t, fn, w: t["audit"].filter("i = 1").stat.cov("i", "j")),
        ("method.corr/k-v", "rows", lambda s, t, fn, w: t["method"].corr("k", "v")),
        ("method.cov/k-v", "rows", lambda s, t, fn, w: t["method"].cov("k", "v")),
        (
            "quantile/i-f",
            "rows",
            lambda s, t, fn, w: t["audit"].stat.approxQuantile(
                ["i", "f"], [0.0, 0.25, 0.5, 0.75, 1.0], 0.0
            ),
        ),
        (
            "quantile/ff",
            "rows",
            lambda s, t, fn, w: t["audit"].approxQuantile("ff", [0.0, 0.5, 1.0], 0.0),
        ),
        (
            "quantile/f-max",
            "rows",
            lambda s, t, fn, w: t["audit"].stat.approxQuantile("f", [1.0], 0.0),
        ),
        (
            "quantile/empty",
            "rows",
            lambda s, t, fn, w: t["audit"].filter("i IS NULL").stat.approxQuantile("i", [0.5], 0.0),
        ),
        (
            "quantile/nan-only",
            "rows",
            lambda s, t, fn, w: (
                t["audit"].filter("isnan(f)").stat.approxQuantile(["f", "i"], [0.5], 0.0)
            ),
        ),
        (
            "quantile/coarse",
            "rows",
            lambda s, t, fn, w: t["audit"].stat.approxQuantile(["j", "f"], [0.1, 0.5, 0.9], 0.3),
        ),
        (
            "crosstab/txt-b",
            "rowset",
            lambda s, t, fn, w: (
                t["audit"].stat.crosstab("txt", "b").select("txt_b", "false", "null", "true")
            ),
        ),
        (
            "crosstab/literal-null",
            "rowset",
            lambda s, t, fn, w: (
                t["ct_null"].stat.crosstab("txt", "b").select("txt_b", "false", "null", "true")
            ),
        ),
        ("crosstab/method", "rowset", lambda s, t, fn, w: t["method"].crosstab("k", "v")),
        ("crosstab/backtick", "rowset", lambda s, t, fn, w: t["ct_tick"].crosstab("c1", "c2")),
        ("na.fill/int", "rowset", lambda s, t, fn, w: t["audit"].na.fill(8)),
        (
            "na.fill/float-subset",
            "rowset",
            lambda s, t, fn, w: t["audit"].na.fill(8.5, ["f", "b", "txt"]),
        ),
        (
            "na.fill/dict",
            "rowset",
            lambda s, t, fn, w: t["audit"].na.fill({"f": 8.5, "i": 99, "txt": "w", "b": True}),
        ),
        ("na.fill/one", "rowset", lambda s, t, fn, w: t["audit"].na.fill(8, ["f"])),
        ("na.fill/fillna-float", "rowset", lambda s, t, fn, w: t["audit"].fillna(-1.5, "ff")),
        ("na.fill/bool", "rowset", lambda s, t, fn, w: t["audit"].na.fill(False)),
        ("na.drop/all", "rowset", lambda s, t, fn, w: t["audit"].na.drop("all", subset=["i", "f"])),
        (
            "na.drop/thresh",
            "rowset",
            lambda s, t, fn, w: t["audit"].na.drop(thresh=2, subset=["i", "f", "txt"]),
        ),
        ("na.drop/any", "rowset", lambda s, t, fn, w: t["audit"].na.drop()),
        ("na.drop/dropna-float", "rowset", lambda s, t, fn, w: t["audit"].dropna(subset="ff")),
        ("join/right", "rowset", lambda s, t, fn, w: t["jl"].join(t["jr"], "k", "right")),
        ("join/full", "rowset", lambda s, t, fn, w: t["jl"].join(t["jr"], "k", "full")),
        (
            "join/full-select",
            "rowset",
            lambda s, t, fn, w: t["jl"].join(t["jr"], ["k"], "outer").select("k", "a", "b"),
        ),
        (
            "join/right-outer",
            "rowset",
            lambda s, t, fn, w: t["jl"].join(t["jr"], ["k"], "right_outer").select("k", "a", "b"),
        ),
        ("join/left", "rowset", lambda s, t, fn, w: t["jl"].join(t["jr"], "k", "left")),
        ("join/inner", "rowset", lambda s, t, fn, w: t["jl"].join(t["jr"], "k")),
        (
            "pivot/count",
            "rowset",
            lambda s, t, fn, w: (
                t["piv"]
                .groupBy("g")
                .pivot("p", ["u", "v", None, "missing"])
                .agg(fn.count("v").alias("n"))
            ),
        ),
        (
            "pivot/multi",
            "rowset",
            lambda s, t, fn, w: (
                t["piv"]
                .groupBy("g")
                .pivot("p", ["u", "v", None, "missing"])
                .agg(fn.sum("v").alias("total"), fn.count("v").alias("n"))
            ),
        ),
        (
            "pivot/count-literal",
            "rowset",
            lambda s, t, fn, w: (
                t["piv"].groupBy("g").pivot("p", ["u", "missing"]).agg(fn.count(fn.lit(1)))
            ),
        ),
        (
            "pivot/count-shortcut",
            "rowset",
            lambda s, t, fn, w: t["piv"].groupBy("g").pivot("p", ["u", "v"]).count(),
        ),
        (
            "pivot/min-max",
            "rowset",
            lambda s, t, fn, w: (
                t["piv"]
                .groupBy("g")
                .pivot("p", ["u", "missing"])
                .agg(fn.min("w").alias("lo"), fn.max("v").alias("hi"))
            ),
        ),
        (
            "pivot/string-measure",
            "rowset",
            lambda s, t, fn, w: (
                t["piv"]
                .groupBy("g")
                .pivot("p", ["u", "missing"])
                .agg(fn.count("v").alias("n"), fn.max("p").alias("top"))
            ),
        ),
    ]
    return cells


def _grid_cells() -> list[Cell]:
    cells: list[Cell] = []
    for arrangement in ARRANGEMENTS:
        table = f"grid_{arrangement.replace('-', '_')}"
        for type_name in NUMERIC_TYPES:
            column = f"x_{type_name}"
            cells += [
                (
                    f"grid/{arrangement}/{type_name}/sql",
                    "bag",
                    lambda s, t, fn, w, n=table, c=column: s.sql(
                        f"SELECT min({c}) AS lo, max({c}) AS hi, collect_set({c}) AS cs, "
                        f"collect_list({c}) AS cl, array_agg({c}) AS aa, corr({c}, y) AS c, "
                        f"regr_r2({c}, y) AS r, regr_r2(y, {c}) AS rs FROM {n}"
                    ),
                ),
                (
                    f"grid/{arrangement}/{type_name}/typed-grouped",
                    "bag",
                    lambda s, t, fn, w, n=table, c=column: (
                        t[n]
                        .groupBy("g")
                        .agg(
                            fn.min(c).alias("lo"),
                            fn.max(c).alias("hi"),
                            fn.collect_set(c).alias("cs"),
                            fn.corr(c, "y").alias("c"),
                            fn.regr_r2(c, "y").alias("r"),
                        )
                    ),
                ),
                (
                    f"grid/{arrangement}/{type_name}/window",
                    "rowset",
                    lambda s, t, fn, w, n=table, c=column: t[n].select(
                        "i",
                        fn.min(c).over(w.orderBy("i").rowsBetween(-1, 0)).alias("lo"),
                        fn.max(c).over(w.orderBy("i").rowsBetween(0, 1)).alias("hi"),
                        fn.corr(c, "y").over(w.orderBy("i").rowsBetween(-2, 0)).alias("c"),
                        fn.min(c).over(w.orderBy("i")).alias("run"),
                        fn.max(c)
                        .over(w.orderBy("i").rowsBetween(w.currentRow, w.unboundedFollowing))
                        .alias("tail"),
                    ),
                ),
            ]
    return cells


def cells() -> list[Cell]:
    return (
        _kernel_cells()
        + _window_cells()
        + _facade_cells()
        + _grid_cells()
        + nan_cells()
        + stat_cells()
        + limit_cells()
        + frame_cells()
    )


WRITES: dict[str, tuple[str, str]] = {
    "collect_set": ("z ARRAY<DOUBLE>", "SELECT collect_set(x) FROM agg_nan"),
    "array_agg": (
        "src STRING, z ARRAY<INT>",
        "SELECT 'i32', array_agg(x) FROM agg_i32 UNION ALL SELECT 'allnull', array_agg(x) "
        "FROM agg_allnull UNION ALL SELECT 'empty', array_agg(x) FROM agg_empty",
    ),
    "corr": (
        "src STRING, c DOUBLE, r DOUBLE",
        "SELECT 'nan', corr(x, y), regr_r2(x, y) FROM agg_nan UNION ALL SELECT 'i32', "
        "corr(x, y), regr_r2(x, y) FROM agg_i32",
    ),
    "min_max": (
        "src STRING, lo DOUBLE, hi DOUBLE",
        "SELECT 'zero', min(x), max(x) FROM agg_zero_first UNION ALL SELECT 'negzero', "
        "min(x), max(x) FROM agg_negzero_first UNION ALL SELECT 'nan', min(DISTINCT x), "
        "max(x) FROM agg_nan",
    ),
    "window": ("id INT, s BIGINT, c BIGINT, lo INT, hi INT", "SELECT * FROM sw2_window_rows"),
    "pivot": ("g STRING, u BIGINT, missing BIGINT", "SELECT * FROM sw2_pivot_rows"),
    "na_fill": (
        "i INT, f DOUBLE, j BIGINT, txt STRING, b BOOLEAN, ff FLOAT",
        "SELECT * FROM sw2_fill_rows",
    ),
    "join": ("k INT, a STRING, b STRING", "SELECT * FROM sw2_join_rows"),
    "stat": ("c DOUBLE, v DOUBLE, q DOUBLE", "SELECT * FROM sw2_stat_rows"),
    "frame_gap": (WRITE_SCHEMA, WRITE_SELECT),
}


def _write_views(session: Any, frames: dict[str, Any], functions: Any, window: Any) -> None:
    spec = window.partitionBy("g").orderBy("k")
    frames["win"].select(
        "id",
        functions.sum("v").over(spec).alias("s"),
        functions.count("v").over(spec).alias("c"),
        functions.min("v")
        .over(window.partitionBy("g").orderBy("id").rowsBetween(0, 0))
        .alias("lo"),
        functions.max("v").over(spec).alias("hi"),
    ).createOrReplaceTempView("sw2_window_rows")
    frames["piv"].groupBy("g").pivot("p", ["u", "missing"]).agg(
        functions.count("v")
    ).createOrReplaceTempView("sw2_pivot_rows")
    frames["audit"].na.fill(8).createOrReplaceTempView("sw2_fill_rows")
    frames["jl"].join(frames["jr"], "k", "full").select("k", "a", "b").createOrReplaceTempView(
        "sw2_join_rows"
    )
    audit = frames["audit"]
    quantile = audit.stat.approxQuantile("f", [1.0], 0.0)
    session.createDataFrame(
        [(audit.stat.corr("i", "f"), audit.stat.cov("i", "j"), quantile[0])],
        "c DOUBLE, v DOUBLE, q DOUBLE",
    ).createOrReplaceTempView("sw2_stat_rows")


def stored(
    session: Any, frames: dict[str, Any], functions: Any, window: Any, ansi: str
) -> dict[str, Any]:
    _write_views(session, frames, functions, window)
    namespace = f"{CATALOG}.sw2_{ansi}"
    session.sql(f"CREATE NAMESPACE IF NOT EXISTS {namespace}")
    found: dict[str, Any] = {}
    for name, (schema, select) in WRITES.items():
        table = f"{namespace}.{name}"
        session.sql(f"CREATE TABLE {table} ({schema}) USING iceberg")
        statement = answer(lambda t=table, q=select: session.sql(f"INSERT INTO {t} {q}"), "bag")
        found[f"write/{name}"] = {
            "statement": "ok" if "value" in statement else statement["error"],
            "rows": answer(lambda t=table: session.table(t), "bag"),
        }
    return found


def measure(
    session: Any, functions: Any, window: Any, root: Path, ansi: str
) -> dict[str, dict[str, Any]]:
    session.conf.set("spark.sql.ansi.enabled", ansi)
    frames = views(session, root / f"inputs-{ansi}")
    found = {
        key: answer(lambda b=build: b(session, frames, functions, window), shape)
        for key, shape, build in cells()
    }
    found.update(stored(session, frames, functions, window, ansi))
    return found


def record(path: Path, scratch: Path, jar: str) -> None:
    from pyspark.sql import SparkSession, functions
    from pyspark.sql.window import Window

    session = (
        SparkSession.builder.master("local[1]")
        .config("spark.ui.enabled", "false")
        .config("spark.jars", jar)
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config(f"spark.sql.catalog.{CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{CATALOG}.type", "hadoop")
        .config(f"spark.sql.catalog.{CATALOG}.warehouse", str(scratch / "warehouse"))
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    document = {
        "spark": session.version,
        "recorded": "2026-12-30",
        "modes": {ansi: measure(session, functions, Window, scratch, ansi) for ansi in ANSI_MODES},
    }
    session.stop()
    path.write_text(json.dumps(document, indent=1, sort_keys=True) + "\n", encoding="utf-8")


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--out", type=Path, default=FIXTURE)
    parser.add_argument("--scratch", type=Path, required=True)
    parser.add_argument("--jar", required=True)
    arguments = parser.parse_args(argv)
    record(arguments.out, arguments.scratch, arguments.jar)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
