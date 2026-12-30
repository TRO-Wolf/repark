from __future__ import annotations

import datetime
import math
import re
from collections.abc import Callable
from decimal import Decimal
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

ANSI_MODES = ("false", "true")
VALUES = [1, 7, None, 7, 2, None, 2, None, 5, 7, None, 5]
SECOND = [3, None, None, 1, 2, None, 4, None, 0, 3, None, 2]
ORDER = [1, 1, 2, 3, 3, 3, 5, 6, 6, 8, 9, 9]
FLAGS = [True, False, False, True, True, False, False, True, True, True, False, False]
MOVING = "PARTITION BY g ORDER BY i ROWS BETWEEN 1 PRECEDING AND CURRENT ROW"
FRAMES = {
    "whole": "PARTITION BY g",
    "growing": "PARTITION BY g ORDER BY i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW",
    "moving": MOVING,
    "following": "ORDER BY i ROWS BETWEEN 2 FOLLOWING AND 3 FOLLOWING",
    "range": "PARTITION BY g ORDER BY o RANGE BETWEEN 1 PRECEDING AND CURRENT ROW",
}
CALLS = {
    "sum": "sum(DISTINCT {c})",
    "count": "count(DISTINCT {c})",
    "count_two": "count(DISTINCT {c}, w)",
    "max": "max(DISTINCT {c})",
    "min": "min(DISTINCT {c})",
    "avg": "avg(DISTINCT {c})",
    "collect_set": "collect_set(DISTINCT {c})",
    "approx_count_distinct": "approx_count_distinct(DISTINCT {c})",
    "first_value": "first_value(DISTINCT {c})",
}
TYPED = {"v": "BIGINT", "vd": "DOUBLE", "vdec": "DECIMAL(10,2)", "vts": "TIMESTAMP"}
EDGES = {
    "filter": f"SELECT i, sum(DISTINCT v) FILTER (WHERE fl) OVER ({MOVING}) AS r FROM t",
    "ignore_nulls": f"SELECT i, sum(DISTINCT v) IGNORE NULLS OVER ({MOVING}) AS r FROM t",
    "first_value_ignore_nulls": (
        f"SELECT i, first_value(DISTINCT v) IGNORE NULLS OVER ({MOVING}) AS r FROM t"
    ),
    "nth_value": f"SELECT i, nth_value(DISTINCT v, 2) OVER ({MOVING}) AS r FROM t",
    "lag": "SELECT i, lag(DISTINCT v) OVER (PARTITION BY g ORDER BY i) AS r FROM t",
    "named_window": f"SELECT i, sum(DISTINCT v) OVER w AS r FROM t WINDOW w AS ({MOVING})",
    "subquery": f"SELECT * FROM (SELECT i, count(DISTINCT v) OVER ({MOVING}) AS r FROM t) s",
    "scalar_subquery": (
        f"SELECT (SELECT max(r) FROM (SELECT min(DISTINCT v) OVER ({MOVING}) AS r FROM t) s) AS r"
    ),
    "cte": f"WITH c AS (SELECT i, max(DISTINCT v) OVER ({MOVING}) AS r FROM t) SELECT * FROM c",
    "in_expression": f"SELECT i, 1 + count(DISTINCT v) OVER ({MOVING}) AS r FROM t",
    "order_by": f"SELECT i FROM t ORDER BY sum(DISTINCT v) OVER ({MOVING}), i",
}
KEPT = {
    "plain_sum": f"SELECT i, sum(v) OVER ({MOVING}) AS r FROM t",
    "plain_min": f"SELECT i, min(v) OVER ({MOVING}) AS r FROM t",
    "approx_count_distinct": f"SELECT i, approx_count_distinct(v) OVER ({MOVING}) AS r FROM t",
    "collect_set": f"SELECT i, sort_array(collect_set(v) OVER ({MOVING})) AS r FROM t",
    "size_collect_set": f"SELECT i, size(collect_set(v) OVER ({MOVING})) AS r FROM t",
    "global_count_distinct": "SELECT 0 AS i, count(DISTINCT v) AS r FROM t",
    "group_sum_distinct": "SELECT g AS i, sum(DISTINCT v) AS r FROM t GROUP BY g",
    "window_over_distinct_aggregate": (
        "SELECT g AS i, sum(count(DISTINCT v)) OVER (ORDER BY g) AS r FROM t GROUP BY g"
    ),
    "select_distinct_window": "SELECT DISTINCT g AS i, sum(v) OVER (PARTITION BY g) AS r FROM t",
}
DISTINCT_EXPRS = {
    "sum": "sum(DISTINCT v)",
    "count": "count(DISTINCT v)",
    "avg": "avg(DISTINCT v)",
    "min": "min(DISTINCT v)",
    "array_agg": "array_agg(DISTINCT v)",
    "filter": "sum(DISTINCT v) FILTER (WHERE fl)",
}
FILTERED = {
    "sum": "sum(v) FILTER (WHERE fl)",
    "count": "count(v) FILTER (WHERE fl)",
    "count_rows": "count(*) FILTER (WHERE fl)",
    "avg": "avg(vd) FILTER (WHERE fl)",
}
API_FRAMES = ("whole", "growing", "moving", "range")
PREFIXES = ("Error during planning: ", "datafusion engine error: ", "SQL error: ")
CONDITION = re.compile(r"^\[([A-Z][A-Z0-9_]*(?:\.[A-Z][A-Z0-9_]*)*)\]")


def table() -> pa.Table:
    rows = len(VALUES)
    return pa.table(
        {
            "i": pa.array(range(1, rows + 1), pa.int64()),
            "g": pa.array([1 + (i % 2) for i in range(rows)], pa.int64()),
            "o": pa.array(ORDER, pa.int64()),
            "v": pa.array(VALUES, pa.int64()),
            "w": pa.array(SECOND, pa.int64()),
            "vd": pa.array([None if x is None else x + 0.5 for x in VALUES], pa.float64()),
            "vdec": pa.array(
                [None if x is None else Decimal(x) / Decimal(4) for x in VALUES],
                pa.decimal128(10, 2),
            ),
            "vts": pa.array(
                [None if x is None else datetime.datetime(2021, 1, 1, x, 30) for x in VALUES],
                pa.timestamp("us"),
            ),
            "fl": pa.array(FLAGS, pa.bool_()),
        }
    )


def write(directory: Path) -> str:
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / "part-00000.parquet"
    pq.write_table(table(), path)
    return str(directory)


def sql_cells() -> dict[str, str]:
    out: dict[str, str] = {}
    for name, call in CALLS.items():
        for column in TYPED:
            if name in ("sum", "avg") and column == "vts":
                continue
            for frame, spec in FRAMES.items():
                expr = f"{call.format(c=column)} OVER ({spec})"
                out[f"{name}/{column}/{frame}"] = expr
    return out


def condition(error: Exception) -> str | None:
    getter = getattr(error, "getCondition", None)
    try:
        held = getter() if callable(getter) else None
    except Exception:
        held = None
    return held if isinstance(held, str) and held else None


def outcome(error: Exception) -> str:
    named = condition(error)
    if named:
        return f"{type(error).__name__}:{named}"
    text = str(error).strip()
    for prefix in PREFIXES:
        if text.startswith(prefix):
            text = text[len(prefix) :]
    found = CONDITION.match(text)
    if found:
        return f"{type(error).__name__}:{found.group(1)}"
    first = text.splitlines()[0] if text else ""
    return f"{type(error).__name__}:{first.split('.')[0]}"


def render(value: Any) -> Any:
    if isinstance(value, float):
        return "NaN" if math.isnan(value) else repr(value)
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, (datetime.date, datetime.datetime)):
        return value.isoformat()
    if isinstance(value, (list, tuple)):
        return [render(item) for item in value]
    return value


def rows(frame: Any) -> list[Any]:
    collected = [list(row) for row in frame.collect()]
    return sorted((render(row) for row in collected), key=lambda row: (row[0] is None, row[0]))


def answer(build: Callable[[], Any]) -> dict[str, Any]:
    try:
        return {"rows": rows(build())}
    except Exception as error:
        return {"error": outcome(error)}


def api_frames(window: Any) -> dict[str, Any]:
    return {
        "whole": window.partitionBy("g"),
        "growing": window.partitionBy("g")
        .orderBy("i")
        .rowsBetween(window.unboundedPreceding, window.currentRow),
        "moving": window.partitionBy("g").orderBy("i").rowsBetween(-1, 0),
        "range": window.partitionBy("g").orderBy("o").rangeBetween(-1, 0),
    }


def api_cells(functions: Any, window: Any) -> dict[str, Callable[[Any], Any]]:
    frames = api_frames(window)
    moving = frames["moving"]
    out: dict[str, Callable[[Any], Any]] = {}
    for name, over in frames.items():
        for call, text in DISTINCT_EXPRS.items():
            out[f"expr_distinct_{call}/{name}"] = lambda df, w=over, text=text: df.select(
                "i", functions.expr(text).over(w).alias("r")
            )
        out[f"count_distinct/{name}"] = lambda df, w=over: df.select(
            "i", functions.count_distinct("v").over(w).alias("r")
        )
        out[f"countDistinct/{name}"] = lambda df, w=over: df.select(
            "i", functions.countDistinct("vd").over(w).alias("r")
        )
        out[f"count_distinct_two/{name}"] = lambda df, w=over: df.select(
            "i", functions.count_distinct("v", "w").over(w).alias("r")
        )
        out[f"kept_approx_count_distinct/{name}"] = lambda df, w=over: df.select(
            "i", functions.approx_count_distinct("v").over(w).alias("r")
        )
        out[f"kept_collect_set/{name}"] = lambda df, w=over: df.select(
            "i", functions.sort_array(functions.collect_set("v").over(w)).alias("r")
        )
    sets = {
        **frames,
        "shrinking": window.partitionBy("g")
        .orderBy("i")
        .rowsBetween(window.currentRow, window.unboundedFollowing),
        "following": window.orderBy("i").rowsBetween(2, 3),
        "default": window.partitionBy("g").orderBy("o"),
    }
    for name, over in sets.items():
        if name not in frames:
            out[f"kept_collect_set/{name}"] = lambda df, w=over: df.select(
                "i", functions.sort_array(functions.collect_set("v").over(w)).alias("r")
            )
        out[f"kept_collect_set_double/{name}"] = lambda df, w=over: df.select(
            "i", functions.sort_array(functions.collect_set("vd").over(w)).alias("r")
        )
        out[f"kept_size_collect_set/{name}"] = lambda df, w=over: df.select(
            "i", functions.size(functions.collect_set("v").over(w)).alias("r")
        )
    out["with_column"] = lambda df: df.withColumn(
        "r", functions.count_distinct("v").over(moving)
    ).select("i", "r")
    out["in_when"] = lambda df: df.select(
        "i",
        functions.when(functions.col("i") > 3, functions.countDistinct("v").over(moving)).alias(
            "r"
        ),
    )
    out["fexpr"] = lambda df: df.select(
        "i", functions.expr(f"sum(DISTINCT v) OVER ({MOVING})").alias("r")
    )
    out["select_expr"] = lambda df: df.selectExpr("i", f"max(DISTINCT v) OVER ({MOVING}) AS r")
    out["kept_group_count_distinct"] = lambda df: df.groupBy("g").agg(
        functions.countDistinct("v").alias("r")
    )
    out["kept_plain_window"] = lambda df: df.select("i", functions.sum("v").over(moving).alias("r"))
    return out


def measure(session: Any, functions: Any, window: Any, data: str, mode: str) -> dict[str, Any]:
    session.conf.set("spark.sql.ansi.enabled", mode)
    frame = session.read.parquet(data)
    frame.createOrReplaceTempView("t")
    found: dict[str, Any] = {}
    for key, expr in sql_cells().items():
        sql = f"SELECT i, {expr} AS r FROM t"
        found[f"sql/{key}"] = answer(lambda sql=sql: session.sql(sql))
        found[f"fexpr/{key}"] = answer(
            lambda expr=expr: frame.select("i", functions.expr(expr).alias("r"))
        )
        found[f"selectexpr/{key}"] = answer(lambda expr=expr: frame.selectExpr("i", f"{expr} AS r"))
    for key, sql in {**EDGES, **{f"kept/{name}": text for name, text in KEPT.items()}}.items():
        found[f"edge/{key}"] = answer(lambda sql=sql: session.sql(sql))
    for key, build in api_cells(functions, window).items():
        found[f"api/{key}"] = answer(lambda build=build: build(frame))
    moving = window.partitionBy("g").orderBy("i").rowsBetween(-1, 0)

    def view_body() -> Any:
        session.sql(
            f"CREATE OR REPLACE TEMP VIEW wd1_body AS "
            f"SELECT i, sum(DISTINCT v) OVER ({MOVING}) AS r FROM t"
        )
        return session.sql("SELECT * FROM wd1_body")

    def view_from_frame() -> Any:
        frame.select(
            "i", functions.count_distinct("v").over(moving).alias("r")
        ).createOrReplaceTempView("wd1_frame")
        return session.sql("SELECT * FROM wd1_frame")

    def view_from_set() -> Any:
        frame.select(
            "i", functions.sort_array(functions.collect_set("v").over(moving)).alias("r")
        ).createOrReplaceTempView("wd1_set")
        return session.sql("SELECT * FROM wd1_set")

    def cached() -> Any:
        held = frame.select("i", functions.count_distinct("v").over(moving).alias("r")).cache()
        held.count()
        return held

    def over_cache() -> Any:
        held = frame.cache()
        held.count()
        return held.select("i", functions.count_distinct("v").over(moving).alias("r"))

    found["view/body"] = answer(view_body)
    found["view/from_frame"] = answer(view_from_frame)
    found["view/kept_collect_set_from_frame"] = answer(view_from_set)
    found["cache/frame"] = answer(cached)
    found["cache/window_over_cache"] = answer(over_cache)
    return found


def measure_filters(
    session: Any, functions: Any, window: Any, data: str, mode: str
) -> dict[str, Any]:
    session.conf.set("spark.sql.ansi.enabled", mode)
    frame = session.read.parquet(data)
    frame.createOrReplaceTempView("t")
    found: dict[str, Any] = {}
    for name, text in FILTERED.items():
        for key, over in api_frames(window).items():
            found[f"filter/api/{name}/{key}"] = answer(
                lambda text=text, over=over: frame.select(
                    "i", functions.expr(text).over(over).alias("r")
                )
            )
            found[f"filter/sql/{name}/{key}"] = answer(
                lambda text=text, key=key: session.sql(
                    f"SELECT i, {text} OVER ({FRAMES[key]}) AS r FROM t"
                )
            )
    return found


def filtered_truth(name: str, key: str) -> list[list[Any]]:
    table_rows = table().to_pylist()
    found: list[list[Any]] = []
    for row in table_rows:
        peers = sorted((peer for peer in table_rows if peer["g"] == row["g"]), key=lambda p: p["i"])
        at = [peer["i"] for peer in peers].index(row["i"])
        members = {
            "whole": peers,
            "growing": peers[: at + 1],
            "moving": peers[max(at - 1, 0) : at + 1],
            "range": [peer for peer in peers if row["o"] - 1 <= peer["o"] <= row["o"]],
        }[key]
        passing = [peer for peer in members if peer["fl"]]
        values = [peer["v"] for peer in passing if peer["v"] is not None]
        if name == "sum":
            found.append([row["i"], sum(values) if values else None])
        elif name == "count":
            found.append([row["i"], len(values)])
        else:
            found.append([row["i"], len(passing)])
    return sorted(found, key=lambda pair: pair[0])
