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
FILTER_SHAPES = {
    "cast": "CAST(v AS STRING)",
    "double_cast": "CAST(1.5 AS DOUBLE)",
    "date_literal": "DATE'2024-01-01'",
    "case": "CASE WHEN v > 4 THEN 1 ELSE 0 END",
    "aggregate_inside": "max(v)",
    "narrowing_cast": "CAST(d AS INT)",
    "string_to_double": "CAST(s AS DOUBLE)",
    "nested_cast": "CAST(CAST(v AS STRING) AS DOUBLE)",
    "try_cast": "TRY_CAST(s AS INT)",
    "binary_literal": "X'01'",
    "timestamp_ntz_literal": "TIMESTAMP_NTZ '2024-01-01 10:00:00'",
    "short_date_literal": "DATE'2024-1-1'",
    "date_in_case": "CASE WHEN f THEN DATE'2024-01-01' END",
}
FILTER_ORDER = {
    "outer_and_inner": (
        "SELECT sum(r) FILTER (WHERE 1) AS a FROM "
        "(SELECT g, sum(v) FILTER (WHERE 'x') AS r FROM ft GROUP BY g) q"
    ),
    "window_over_aggregate": (
        "SELECT g, sum(v) FILTER (WHERE 'x') AS r, count(g) FILTER (WHERE 1) OVER () AS c "
        "FROM ft GROUP BY g"
    ),
    "subquery_beside_aggregate": (
        "SELECT (SELECT sum(v) FILTER (WHERE 'x') FROM ft) AS a, "
        "sum(v) FILTER (WHERE 1) AS b FROM ft"
    ),
    "subquery_below_aggregate": (
        "SELECT sum(v) FILTER (WHERE 1) AS r FROM ft "
        "WHERE v IN (SELECT max(v) FILTER (WHERE 'x') FROM ft)"
    ),
    "struct_field": (
        "SELECT sum(v) FILTER (WHERE st.x) AS r FROM "
        "(SELECT v, named_struct('x', i) AS st FROM ft) q"
    ),
    "non_deterministic": "SELECT sum(v) FILTER (WHERE rand(1)) AS r FROM ft",
    "non_deterministic_boolean": (
        "SELECT g, count(v) FILTER (WHERE rand(1) > 0.5) AS r FROM ft GROUP BY g"
    ),
    "non_deterministic_before_distinct_window": (
        "SELECT i, sum(DISTINCT v) OVER (PARTITION BY g) AS a, "
        "sum(v) FILTER (WHERE rand(3) > 0.5) OVER (PARTITION BY g) AS b FROM ft"
    ),
    "window_over_aggregate_output": (
        "SELECT g, sum(sum(v)) FILTER (WHERE count(v)) OVER () AS r FROM ft GROUP BY g"
    ),
    "window_over_aggregate_output_view": (
        "SELECT g, sum(sum(v)) FILTER (WHERE count(v)) OVER () AS r FROM fv GROUP BY g"
    ),
    "window_over_group_expression": (
        "SELECT g + 1 AS k, sum(g + 1) FILTER (WHERE g + 1) OVER () AS r FROM ft GROUP BY g + 1"
    ),
    "window_over_aggregate_case": (
        "SELECT g, sum(count(v)) FILTER (WHERE CASE WHEN count(v) > 1 THEN 1 END) OVER () AS r "
        "FROM ft GROUP BY g"
    ),
    "two_windows_first_written": (
        "SELECT i, sum(v) FILTER (WHERE 'w1') OVER (PARTITION BY g) AS a, "
        "sum(v) FILTER (WHERE 2) OVER (ORDER BY i) AS b FROM ft"
    ),
    "two_windows_partitions": (
        "SELECT i, sum(v) FILTER (WHERE 'x') OVER (PARTITION BY g) AS a, "
        "sum(v) FILTER (WHERE 2) OVER (PARTITION BY i) AS b FROM ft"
    ),
    "subquery_inside_filter": (
        "SELECT sum(v) FILTER (WHERE (SELECT sum(v) FILTER (WHERE 'sub') FROM ft)) AS r FROM ft"
    ),
    "subquery_inside_case": (
        "SELECT sum(v) FILTER (WHERE CASE WHEN v IN "
        "(SELECT max(v) FILTER (WHERE 'sub') FROM ft) THEN 1 END) AS r FROM ft"
    ),
    "non_deterministic_boolean_then_not_boolean": (
        "SELECT sum(v) FILTER (WHERE rand(1) > 0.5) AS b, sum(v) FILTER (WHERE 'x') AS a FROM ft"
    ),
    "window_non_deterministic_boolean_then_not_boolean": (
        "SELECT i, sum(v) FILTER (WHERE rand(1) > 0.5) OVER (PARTITION BY g) AS a, "
        "sum(v) FILTER (WHERE 'x') OVER (PARTITION BY g) AS b FROM ft"
    ),
    "having_after_non_deterministic": (
        "SELECT g, sum(v) FILTER (WHERE rand(1) > 0.5) AS a FROM ft GROUP BY g "
        "HAVING sum(v) FILTER (WHERE 'h') > 0"
    ),
    "non_deterministic_randn": "SELECT sum(v) FILTER (WHERE randn(1) > 0) AS r FROM ft",
    "non_deterministic_uuid": (
        "SELECT g, count(v) FILTER (WHERE uuid() IS NOT NULL) AS r FROM ft GROUP BY g"
    ),
    "non_deterministic_randstr": "SELECT sum(v) FILTER (WHERE randstr(3, 0)) AS r FROM ft",
    "non_deterministic_shuffle": (
        "SELECT sum(v) FILTER (WHERE shuffle(a)) AS r FROM (SELECT v, array(v) AS a FROM ft) q"
    ),
    "non_deterministic_uniform": "SELECT sum(v) FILTER (WHERE uniform(1, 10, 0)) AS r FROM ft",
}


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


def parameters(error: Exception) -> dict[str, str] | None:
    getter = getattr(error, "getMessageParameters", None)
    held = getter() if callable(getter) else None
    return dict(held) if held else None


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
            return {
                "error": outcome(error),
                "filterExpr": found.group(1),
                "parameters": parameters(error),
            }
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


def filter_text_cells(session: Any, functions: Any, frame: Any) -> dict[str, Callable[[], Any]]:
    out: dict[str, Callable[[], Any]] = {}
    for name, predicate in FILTER_SHAPES.items():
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
            "select_expr": lambda total=total: frame.selectExpr(f"{total} AS r"),
        }
        for form, build in forms.items():
            out[f"filter_text/{name}/{form}"] = build
    for name, sql in FILTER_ORDER.items():
        out[f"filter_order/{name}"] = lambda sql=sql: session.sql(sql)
    out["filter_order/window_over_aggregate_output_select_expr"] = lambda: frame.selectExpr(
        "sum(sum(v)) FILTER (WHERE count(v)) OVER () AS r"
    )
    return out


def measure(session: Any, functions: Any, window: Any, mode: str) -> dict[str, Any]:
    session.conf.set("spark.sql.ansi.enabled", mode)
    frame = session.createDataFrame(ROWS, SCHEMA)
    filtered = session.createDataFrame(FILTER_ROWS, FILTER_SCHEMA).withColumn(
        "n", functions.lit(None)
    )
    filtered.createOrReplaceTempView("ft")
    filtered.select("g", "v").createOrReplaceTempView("fv")
    cells = {
        **ignore_nulls_cells(functions, window, frame),
        **column_named_true_cells(functions, window, frame),
        **filter_cells(session, functions, window, filtered),
        **filter_text_cells(session, functions, filtered),
    }
    return {key: answer(build) for key, build in cells.items()}
