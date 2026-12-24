from __future__ import annotations

import math
from collections.abc import Callable
from typing import Any

import pyarrow as pa

Cell = tuple[str, str, Callable[[Any, dict[str, Any], Any, Any], Any]]
NAN = float("nan")
SIGNED_NAN = -NAN
NAN_SIGN_VALUES = [SIGNED_NAN, NAN, 1.0, SIGNED_NAN, 1.0, math.inf, 3.0, 50.0, SIGNED_NAN]
SLIDING = "OVER (PARTITION BY g ORDER BY i ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)"
RUNNING = "OVER (PARTITION BY g ORDER BY i)"
NAN_SIGN_SQL: dict[str, str] = {
    "plain": "SELECT max(x) AS a, max(x) > 10 AS b, min(x) AS c, max(xf) AS d, "
    "max(xf) > 10 AS e, min(xf) AS f FROM nan_sign WHERE g = 1",
    "plain-one": "SELECT max(x) AS a, max(x) > 10 AS b, max(xf) AS c, max(xf) > 10 AS d "
    "FROM nan_sign WHERE g = 2",
    "computed": "SELECT max(x - x) > 10 AS a, min(x - x) AS b, max(xf - xf) > 10 AS c, "
    "min(xf - xf) AS d FROM nan_sign WHERE g = 3",
    "grouped": "SELECT g, max(x) > 10 AS a, min(x) > 10 AS b, max(xf) > 10 AS c, "
    "min(xf) > 10 AS d, corr(x, y) > 0.1 AS e, regr_r2(y, x) > 0.1 AS f FROM nan_sign GROUP BY g",
    "having": "SELECT g FROM nan_sign GROUP BY g HAVING max(x) > 10",
    "having-float": "SELECT g FROM nan_sign GROUP BY g HAVING max(xf) > 10",
    "having-min": "SELECT g FROM nan_sign GROUP BY g HAVING min(x) > 10",
    "having-equal": "SELECT g FROM nan_sign GROUP BY g HAVING max(x) = CAST('NaN' AS DOUBLE)",
    "having-equal-float": "SELECT g FROM nan_sign GROUP BY g HAVING max(xf) = CAST('NaN' AS FLOAT)",
    "having-corr": "SELECT g FROM nan_sign GROUP BY g HAVING corr(x, y) > 0.1",
    "having-regr_r2": "SELECT g FROM nan_sign GROUP BY g HAVING regr_r2(y, x) > 0.1",
    "where-subquery": "SELECT g, m FROM (SELECT g, max(x) AS m FROM nan_sign GROUP BY g) "
    "WHERE m > 10",
    "where-scalar-subquery": "SELECT i FROM nan_sign WHERE i IN (2, 3, 7, 8) "
    "AND x + 0.0D = (SELECT max(x) FROM nan_sign WHERE g = 1)",
    "where-scalar-subquery-float": "SELECT i FROM nan_sign WHERE i IN (2, 3, 7, 8) "
    "AND xf + CAST(0 AS FLOAT) = (SELECT max(xf) FROM nan_sign WHERE g = 1)",
    "frame": f"SELECT i, max(x) {SLIDING} > 10 AS a, min(x) {RUNNING} > 10 AS b, "
    f"max(xf) {SLIDING} > 10 AS c, min(xf) {RUNNING} > 10 AS d, "
    f"corr(x, y) {SLIDING} > 0.1 AS e FROM nan_sign",
    "frame-where": f"SELECT i FROM (SELECT i, max(x) {SLIDING} AS m FROM nan_sign) WHERE m > 10",
    "compare-input": "SELECT i, x > 10 AS a, xf > 10 AS b FROM nan_sign WHERE g IN (1, 2)",
}
NAN_BITS_SQL: dict[str, str] = {
    "max": "SELECT max(x) AS a, max(xf) AS b FROM nan_sign WHERE g = 2",
    "min": "SELECT min(x) AS a, min(xf) AS b FROM nan_sign WHERE g = 5",
    "corr": "SELECT corr(x, y) AS a FROM nan_sign WHERE g = 2",
    "regr_r2": "SELECT regr_r2(y, x) AS a FROM nan_sign WHERE g = 3",
}


def nan_tables() -> dict[str, pa.Table]:
    return {
        "nan_sign": pa.table(
            {
                "i": pa.array(range(1, 10), pa.int32()),
                "g": pa.array([1, 1, 1, 2, 2, 3, 3, 4, 5], pa.int32()),
                "x": pa.array(NAN_SIGN_VALUES, pa.float64()),
                "xf": pa.array(NAN_SIGN_VALUES, pa.float32()),
                "y": pa.array([1.0, 2.0, 4.0, 3.0, 5.0, 2.0, 7.0, 1.0, 6.0], pa.float64()),
            }
        )
    }


def _grouped_max(t: dict[str, Any], fn: Any, column: str) -> Any:
    return t["nan_sign"].groupBy("g").agg(fn.max(column).alias("m"))


def _typed_cells() -> list[Cell]:
    return [
        (
            "nan-sign/typed/plain",
            "rows",
            lambda s, t, fn, w: (
                t["nan_sign"]
                .where("g = 1")
                .agg(
                    fn.max("x").alias("a"),
                    (fn.max("x") > 10).alias("b"),
                    fn.min("x").alias("c"),
                    fn.max("xf").alias("d"),
                    (fn.max("xf") > 10).alias("e"),
                    fn.min("xf").alias("f"),
                )
            ),
        ),
        (
            "nan-sign/typed/grouped",
            "rowset",
            lambda s, t, fn, w: (
                t["nan_sign"]
                .groupBy("g")
                .agg(
                    (fn.max("x") > 10).alias("a"),
                    (fn.min("xf") > 10).alias("b"),
                    (fn.corr("x", "y") > 0.1).alias("c"),
                    (fn.regr_r2("y", "x") > 0.1).alias("d"),
                )
            ),
        ),
        (
            "nan-sign/typed/having",
            "rowset",
            lambda s, t, fn, w: _grouped_max(t, fn, "x").where(fn.col("m") > 10).select("g"),
        ),
        (
            "nan-sign/typed/having-float",
            "rowset",
            lambda s, t, fn, w: _grouped_max(t, fn, "xf").where(fn.col("m") > 10).select("g"),
        ),
        (
            "nan-sign/typed/having-equal",
            "rowset",
            lambda s, t, fn, w: (
                _grouped_max(t, fn, "x").where(fn.col("m") == fn.lit(NAN)).select("g")
            ),
        ),
        (
            "nan-sign/typed/frame",
            "rowset",
            lambda s, t, fn, w: t["nan_sign"].select(
                "i",
                (fn.max("x").over(w.partitionBy("g").orderBy("i").rowsBetween(-1, 0)) > 10).alias(
                    "a"
                ),
                (fn.min("xf").over(w.partitionBy("g").orderBy("i")) > 10).alias("b"),
            ),
        ),
    ]


def nan_cells() -> list[Cell]:
    cells: list[Cell] = [
        (f"nan-sign/sql/{name}", "rowset", lambda s, t, fn, w, q=sql: s.sql(q))
        for name, sql in NAN_SIGN_SQL.items()
    ]
    cells += _typed_cells()
    cells += [
        (f"nan-bits/{name}", "bits", lambda s, t, fn, w, q=sql: s.sql(q))
        for name, sql in NAN_BITS_SQL.items()
    ]
    return cells
