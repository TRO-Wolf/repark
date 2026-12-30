from __future__ import annotations

from collections.abc import Callable
from typing import Any

import pyarrow as pa

GAP_ROWS: list[tuple[int, int | None, float | None]] = [
    (1, 1, 1.0),
    (1, 2, 2.0),
    (1, 10, 10.0),
    (1, 11, 11.0),
    (1, 12, 12.0),
    (2, 5, 5.0),
    (2, 6, None),
    (2, 20, 20.0),
    (2, 21, 21.0),
    (3, None, 1.0),
    (3, None, 2.0),
    (3, 1, 3.0),
    (3, 2, 4.0),
    (3, 3, 5.0),
    (3, 4, 6.0),
    (4, 1, 12.0),
    (4, 2, 11.0),
    (4, 10, 2.0),
    (4, 11, 1.0),
    (4, 12, 0.0),
]

FRAMES: dict[str, str] = {
    "before": "RANGE BETWEEN 2 PRECEDING AND 1 PRECEDING",
    "after": "RANGE BETWEEN 1 FOLLOWING AND 2 FOLLOWING",
    "same": "RANGE BETWEEN 1 PRECEDING AND 1 PRECEDING",
}

ORDERS: dict[str, str] = {
    "asc": "v ASC NULLS FIRST",
    "desc": "v DESC NULLS LAST",
}

CALLS: dict[str, str] = {
    "collect_list": "collect_list(x)",
    "array_agg": "array_agg(x)",
    "collect_set": "collect_set(x)",
    "min": "min(x)",
    "max": "max(x)",
    "min_float": "min(CAST(x AS FLOAT))",
    "max_int": "max(CAST(x AS INT))",
    "corr": "corr(x, CAST(v AS DOUBLE))",
    "regr_r2": "regr_r2(x, CAST(v AS DOUBLE))",
}

TYPED: dict[str, tuple[int, int]] = {"before": (-2, -1), "after": (1, 2)}

ZERO_VALUES: list[float | None] = [0.0, -0.0, 0.0, -0.0, -0.0, 0.0, -1.0, 1.0, None]
REVERSED_FRAMES: dict[str, str] = {
    "before": "RANGE BETWEEN 2 PRECEDING AND 1 PRECEDING",
    "rows": "ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING",
    "running": "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW",
}
REVERSED_CALLS: dict[str, str] = {
    "min": "min(x)",
    "max": "max(x)",
    "min_float": "min(CAST(x AS FLOAT))",
    "max_float": "max(CAST(x AS FLOAT))",
}

WRITE_SELECT = (
    "SELECT g, v, x, sort_array(collect_list(x) OVER (PARTITION BY g ORDER BY v ASC NULLS FIRST "
    "RANGE BETWEEN 2 PRECEDING AND 1 PRECEDING)), corr(x, CAST(v AS DOUBLE)) OVER "
    "(PARTITION BY g ORDER BY v DESC NULLS LAST RANGE BETWEEN 1 FOLLOWING AND 2 FOLLOWING) "
    "FROM agg_frame_gap"
)
WRITE_SCHEMA = "g INT, v INT, x DOUBLE, l ARRAY<DOUBLE>, c DOUBLE"

Cell = tuple[str, str, Callable[[Any, dict[str, Any], Any, Any], Any]]


def frame_tables() -> dict[str, pa.Table]:
    groups, keys, values = zip(*GAP_ROWS, strict=True)
    order = list(range(1, len(ZERO_VALUES) + 1))
    return {
        "agg_frame_gap": pa.table(
            {
                "g": pa.array(groups, pa.int32()),
                "v": pa.array(keys, pa.int32()),
                "x": pa.array(values, pa.float64()),
            }
        ),
        "agg_frame_zero": pa.table(
            {
                "id": pa.array(order, pa.int32()),
                "v": pa.array(order, pa.int32()),
                "x": pa.array(ZERO_VALUES, pa.float64()),
            }
        ),
    }


LISTS = frozenset({"collect_list", "array_agg", "collect_set"})


def _sql(
    name: str, call: str, frame: str, order: str
) -> Callable[[Any, dict[str, Any], Any, Any], Any]:
    windowed = f"{call} OVER (PARTITION BY g ORDER BY {order} {frame})"
    shown = f"sort_array({windowed})" if name in LISTS else windowed
    statement = f"SELECT g, v, x, {shown} AS r FROM agg_frame_gap"
    return lambda s, t, fn, w: s.sql(statement)


def _typed(name: str, bounds: tuple[int, int], order: str) -> Callable[..., Any]:
    def build(s: Any, t: dict[str, Any], fn: Any, w: Any) -> Any:
        key = fn.col("v").asc_nulls_first() if order == "asc" else fn.col("v").desc_nulls_last()
        spec = w.partitionBy("g").orderBy(key).rangeBetween(*bounds)
        if name == "corr":
            windowed = fn.corr("x", fn.col("v").cast("double")).over(spec)
        else:
            windowed = getattr(fn, name)("x").over(spec)
        shown = fn.sort_array(windowed) if name in LISTS else windowed
        return t["agg_frame_gap"].select("g", "v", "x", shown.alias("r"))

    return build


def _reversed(call: str, frame: str) -> Callable[[Any, dict[str, Any], Any, Any], Any]:
    source = "(SELECT id, v, x FROM agg_frame_zero ORDER BY v DESC NULLS LAST LIMIT 100) AS sd"
    statement = f"SELECT id, {call} OVER (ORDER BY v ASC NULLS FIRST {frame}) AS r FROM {source}"
    return lambda s, t, fn, w: s.sql(statement)


def frame_cells() -> list[Cell]:
    cells: list[Cell] = [
        (f"frame-gap/reverse/{name}/{frame_name}", "rowset", _reversed(call, frame))
        for name, call in REVERSED_CALLS.items()
        for frame_name, frame in REVERSED_FRAMES.items()
    ]
    for name, call in CALLS.items():
        for frame_name, frame in FRAMES.items():
            for order_name, order in ORDERS.items():
                cells.append(
                    (
                        f"frame-gap/sql/{name}/{frame_name}/{order_name}",
                        "rowset",
                        _sql(name, call, frame, order),
                    )
                )
    for name in ("collect_list", "array_agg", "min", "max", "corr"):
        for frame_name, bounds in TYPED.items():
            for order_name in ORDERS:
                cells.append(
                    (
                        f"frame-gap/typed/{name}/{frame_name}/{order_name}",
                        "rowset",
                        _typed(name, bounds, order_name),
                    )
                )
    return cells
