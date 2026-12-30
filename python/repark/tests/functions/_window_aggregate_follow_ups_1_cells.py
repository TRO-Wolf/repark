from __future__ import annotations

import math
import re
from collections.abc import Callable
from typing import Any

ANSI_MODES = ("false", "true")
CONDITION = re.compile(r"^\[([A-Z0-9_.]+)\]")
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
    }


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


def measure(session: Any, functions: Any, window: Any, mode: str) -> dict[str, Any]:
    session.conf.set("spark.sql.ansi.enabled", mode)
    frame = session.createDataFrame(ROWS, SCHEMA)
    return {
        key: answer(build) for key, build in ignore_nulls_cells(functions, window, frame).items()
    }
