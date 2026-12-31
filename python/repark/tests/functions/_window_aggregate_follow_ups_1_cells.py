from __future__ import annotations

import math
import re
from collections.abc import Callable
from typing import Any

ANSI_MODES = ("false", "true")
CONDITION = re.compile(r"^\[([A-Z0-9_.]+)\]")
FILTER_EXPRESSION = re.compile(r'The FILTER expression "(.*)" in an aggregate function is invalid')
PREFIXES = ("Error during planning: ", "datafusion engine error: ", "SQL error: ")
ROWS = [
    (1, 1, None, True),
    (2, 1, 4, False),
    (3, 1, None, None),
    (4, 1, 4, True),
    (5, 2, 7, None),
    (6, 2, None, True),
    (7, 2, 8, False),
]
SCHEMA = "i bigint, g bigint, v bigint, b boolean"
FILTER_ROWS = [
    (1, 1, 5, 1.5, "a", True),
    (2, 1, 5, None, None, False),
    (3, 1, 7, 2.0, "zz", None),
    (4, 2, 1, -0.5, "", True),
    (5, 2, None, 3.0, "a", True),
    (6, 3, 2, 4.0, "b", False),
]
FILTER_SCHEMA = "i bigint, g bigint, v bigint, d double, s string, f boolean"
NOT_BOOLEAN = {
    "null": "NULL",
    "int": "1",
    "zero": "0",
    "string": "'x'",
    "string_true": "'true'",
    "int_column": "v",
    "string_column": "s",
    "double_column": "d",
    "null_column": "n",
    "sum": "v + 1",
}
BOOLEAN = {
    "boolean_column": "f",
    "comparison": "v > 1",
    "typed_null": "CAST(NULL AS BOOLEAN)",
}
MOVING = "PARTITION BY g ORDER BY i ROWS BETWEEN 1 PRECEDING AND CURRENT ROW"


def condition(error: Exception) -> str | None:
    getter = getattr(error, "getCondition", None)
    held = getter() if callable(getter) else None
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
    return f"{type(error).__name__}:{first[:120]}"


def render(value: Any) -> Any:
    if isinstance(value, float):
        return "NaN" if math.isnan(value) else repr(value)
    if isinstance(value, (list, tuple)):
        return [render(item) for item in value]
    return value


def answer(build: Callable[[], Any]) -> dict[str, Any]:
    try:
        frame = build()
        collected = [render(list(row)) for row in frame.collect()]
    except Exception as error:
        found = FILTER_EXPRESSION.search(str(error))
        if found:
            return {"error": outcome(error), "filterExpr": found.group(1)}
        return {"error": outcome(error)}
    return {"rows": sorted(collected, key=repr)}


def ignore_nulls_forms(functions: Any) -> dict[str, Callable[[Callable[..., Any]], Any]]:
    return {
        "none": lambda call: call("v"),
        "true": lambda call: call("v", True),
        "false": lambda call: call("v", False),
        "keyword_true": lambda call: call("v", ignoreNulls=True),
        "keyword_false": lambda call: call("v", ignoreNulls=False),
        "lit_true": lambda call: call(functions.col("v"), functions.lit(True)),
        "lit_false": lambda call: call(functions.col("v"), functions.lit(False)),
        "keyword_lit_true": lambda call: call("v", ignoreNulls=functions.lit(True)),
        "expr_true": lambda call: call("v", functions.expr("true")),
        "expr_upper_false": lambda call: call("v", functions.expr("FALSE")),
        "lit_null": lambda call: call("v", functions.lit(None)),
        "lit_int": lambda call: call("v", functions.lit(1)),
        "lit_string": lambda call: call("v", functions.lit("true")),
        "expr_not": lambda call: call("v", functions.expr("NOT false")),
        "column": lambda call: call("v", functions.col("b")),
        "lit_true_alias": lambda call: call("v", functions.lit(True).alias("x")),
        "lit_true_name": lambda call: call("v", functions.lit(True).name("q")),
        "expr_true_alias": lambda call: call("v", functions.expr("true").alias("y")),
        "lit_false_alias_true": lambda call: call("v", functions.lit(False).alias("true")),
    }


def column_named_true_forms(functions: Any) -> dict[str, Callable[[Callable[..., Any]], Any]]:
    return {
        "name_true": lambda call: call("v", "true"),
        "name_false": lambda call: call("v", "false"),
        "column_true": lambda call: call("v", functions.col("true")),
        "column_upper_true": lambda call: call("v", functions.col("TRUE")),
    }


def column_named_true_cells(
    functions: Any, window: Any, frame: Any
) -> dict[str, Callable[[], Any]]:
    named = frame.withColumn("true", functions.col("b")).withColumn("false", functions.lit(1))
    spec = window.partitionBy("g").orderBy("i")
    out: dict[str, Callable[[], Any]] = {}
    for name in ("first_value", "last_value"):
        call = getattr(functions, name)
        for form, build in column_named_true_forms(functions).items():
            out[f"ignore_nulls_named_column/{name}/{form}/growing"] = (
                lambda build=build, call=call: named.select("i", build(call).over(spec).alias("r"))
            )
            out[f"ignore_nulls_named_column/{name}/{form}/group"] = lambda build=build, call=call: (
                named.groupBy("g").agg(build(call).alias("r"))
            )
    return out


def ignore_nulls_cells(functions: Any, window: Any, frame: Any) -> dict[str, Callable[[], Any]]:
    windows = {
        "whole": window.partitionBy("g")
        .orderBy("i")
        .rowsBetween(window.unboundedPreceding, window.unboundedFollowing),
        "growing": window.partitionBy("g").orderBy("i"),
        "moving": window.partitionBy("g").orderBy("i").rowsBetween(-1, 1),
    }
    out: dict[str, Callable[[], Any]] = {}
    for name in ("first_value", "last_value"):
        call = getattr(functions, name)
        for form, build in ignore_nulls_forms(functions).items():
            for place, spec in windows.items():
                out[f"ignore_nulls/{name}/{form}/{place}"] = (
                    lambda build=build, call=call, spec=spec: frame.select(
                        "i", build(call).over(spec).alias("r")
                    )
                )
            if form not in ("none", "false", "keyword_false", "lit_false", "expr_upper_false"):
                out[f"ignore_nulls/{name}/{form}/group"] = lambda build=build, call=call: (
                    frame.groupBy("g").agg(build(call).alias("r"))
                )
    return out


def filter_cells(
    session: Any, functions: Any, window: Any, frame: Any
) -> dict[str, Callable[[], Any]]:
    out: dict[str, Callable[[], Any]] = {}
    for name, predicate in {**NOT_BOOLEAN, **BOOLEAN}.items():
        count = f"count(v) FILTER (WHERE {predicate})"
        total = f"sum(v) FILTER (WHERE {predicate})"
        forms: dict[str, Callable[[], Any]] = {
            "sql_global": lambda total=total: session.sql(f"SELECT {total} AS r FROM ft"),
            "sql_group": lambda count=count: session.sql(
                f"SELECT g, {count} AS r FROM ft GROUP BY g"
            ),
            "api_group": lambda count=count: frame.groupBy("g").agg(
                functions.expr(count).alias("r")
            ),
            "api_global": lambda total=total: frame.agg(functions.expr(total).alias("r")),
            "select_expr": lambda total=total: frame.selectExpr(f"{total} AS r"),
        }
        if name in NOT_BOOLEAN:
            forms["sql_window"] = lambda total=total: session.sql(
                f"SELECT i, {total} OVER (PARTITION BY g) AS r FROM ft"
            )
            forms["sql_moving_window"] = lambda total=total: session.sql(
                f"SELECT i, {total} OVER ({MOVING}) AS r FROM ft"
            )
            forms["sql_distinct_window"] = lambda predicate=predicate: session.sql(
                f"SELECT i, sum(DISTINCT v) FILTER (WHERE {predicate}) OVER ({MOVING}) AS r FROM ft"
            )
            forms["api_over"] = lambda total=total: frame.select(
                "i", functions.expr(total).over(window.partitionBy("g")).alias("r")
            )
        for form, build in forms.items():
            out[f"filter/{name}/{form}"] = build
    return out


def measure(session: Any, functions: Any, window: Any, mode: str) -> dict[str, Any]:
    session.conf.set("spark.sql.ansi.enabled", mode)
    frame = session.createDataFrame(ROWS, SCHEMA)
    filtered = session.createDataFrame(FILTER_ROWS, FILTER_SCHEMA).withColumn(
        "n", functions.lit(None)
    )
    filtered.createOrReplaceTempView("ft")
    cells = {
        **ignore_nulls_cells(functions, window, frame),
        **column_named_true_cells(functions, window, frame),
        **filter_cells(session, functions, window, filtered),
    }
    return {key: answer(build) for key, build in cells.items()}
