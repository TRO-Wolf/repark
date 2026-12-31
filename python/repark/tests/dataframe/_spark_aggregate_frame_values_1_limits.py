from __future__ import annotations

from collections.abc import Callable
from typing import Any

import pyarrow as pa

Cell = tuple[str, str, Callable[[Any, dict[str, Any], Any, Any], Any]]
LIMITED_SQL: dict[str, tuple[str, tuple[str, ...]]] = {
    "min-int-asc": ("SELECT k, min(i) AS m FROM topn GROUP BY k ORDER BY m LIMIT 4", ("m",)),
    "min-int-asc-nulls-last": (
        "SELECT k, min(i) AS m FROM topn GROUP BY k ORDER BY m ASC NULLS LAST LIMIT 4",
        ("m",),
    ),
    "max-int-desc": ("SELECT k, max(i) AS m FROM topn GROUP BY k ORDER BY m DESC LIMIT 4", ("m",)),
    "max-int-desc-nulls-first": (
        "SELECT k, max(i) AS m FROM topn GROUP BY k ORDER BY m DESC NULLS FIRST LIMIT 4",
        ("m",),
    ),
    "max-int-asc": ("SELECT k, max(i) AS m FROM topn GROUP BY k ORDER BY m LIMIT 4", ("m",)),
    "min-int-desc": ("SELECT k, min(i) AS m FROM topn GROUP BY k ORDER BY m DESC LIMIT 4", ("m",)),
    "min-double-asc": ("SELECT k, min(d) AS m FROM topn GROUP BY k ORDER BY m LIMIT 4", ("m",)),
    "max-double-desc-nulls-first": (
        "SELECT k, max(d) AS m FROM topn GROUP BY k ORDER BY m DESC NULLS FIRST LIMIT 4",
        ("m",),
    ),
    "distinct-asc": ("SELECT DISTINCT i FROM topn ORDER BY i LIMIT 4", ("i",)),
    "max-int-desc-35": (
        "SELECT k, max(i) AS m FROM topn GROUP BY k ORDER BY m DESC LIMIT 35",
        ("m",),
    ),
    "min-int-asc-nulls-last-35": (
        "SELECT k, min(i) AS m FROM topn GROUP BY k ORDER BY m ASC NULLS LAST LIMIT 35",
        ("m",),
    ),
    "max-int-desc-offset": (
        "SELECT k, max(i) AS m FROM topn GROUP BY k ORDER BY m DESC LIMIT 3 OFFSET 29",
        ("m",),
    ),
    "max-string-desc-nulls-first": (
        "SELECT k, max(CAST(i AS STRING)) AS m FROM topn GROUP BY k "
        "ORDER BY m DESC NULLS FIRST LIMIT 4",
        ("m",),
    ),
    "min-date-asc": (
        "SELECT k, min(date_add(DATE '2024-01-01', i)) AS m FROM topn GROUP BY k "
        "ORDER BY m LIMIT 4",
        ("m",),
    ),
    "min-decimal-asc": (
        "SELECT k, min(CAST(i AS DECIMAL(10, 2))) AS m FROM topn GROUP BY k ORDER BY m LIMIT 4",
        ("m",),
    ),
    "min-bigint-asc": (
        "SELECT k, min(CAST(i AS BIGINT)) AS m FROM topn GROUP BY k ORDER BY m LIMIT 4",
        ("m",),
    ),
    "in-a-subquery": (
        "SELECT count(*) AS n, count(m) AS c FROM "
        "(SELECT k, min(i) AS m FROM topn GROUP BY k ORDER BY m LIMIT 4)",
        ("n", "c"),
    ),
}
KEY_SQL: dict[str, str] = {
    "group-int-asc": "SELECT k FROM topn_keys GROUP BY k ORDER BY k LIMIT 3",
    "group-int-desc-nulls-first": (
        "SELECT k FROM topn_keys GROUP BY k ORDER BY k DESC NULLS FIRST LIMIT 3"
    ),
    "group-int-desc-31": "SELECT k FROM topn_keys GROUP BY k ORDER BY k DESC LIMIT 31",
    "distinct-int-asc": "SELECT DISTINCT k FROM topn_keys ORDER BY k LIMIT 3",
    "distinct-string-asc": "SELECT DISTINCT s FROM topn_keys ORDER BY s LIMIT 3",
    "group-string-desc-31": "SELECT s FROM topn_keys GROUP BY s ORDER BY s DESC LIMIT 31",
    "distinct-double-asc": "SELECT DISTINCT d FROM topn_keys ORDER BY d LIMIT 3",
    "in-a-subquery": (
        "SELECT count(*) AS n, count(k) AS c FROM "
        "(SELECT k FROM topn_keys GROUP BY k ORDER BY k LIMIT 3)"
    ),
}


def limit_tables() -> dict[str, pa.Table]:
    groups = [group for group in range(40) for _ in range(5)]
    values = [
        None if group % 4 == 0 else group * 10 + row for group in range(40) for row in range(5)
    ]
    keys = [None if n % 4 == 0 else n for n in range(40) for _ in range(3)]
    return {
        "topn": pa.table(
            {
                "k": pa.array(groups, pa.int32()),
                "i": pa.array(values, pa.int32()),
                "d": pa.array([None if v is None else v + 0.5 for v in values], pa.float64()),
            }
        ),
        "topn_keys": pa.table(
            {
                "k": pa.array(keys, pa.int32()),
                "s": pa.array([None if k is None else f"s{k:02d}" for k in keys], pa.string()),
                "d": pa.array([None if k is None else float(k) for k in keys], pa.float64()),
            }
        ),
    }


def _limited(t: dict[str, Any], measure: Any, order: Any, count: int) -> Any:
    return t["topn"].groupBy("k").agg(measure.alias("m")).orderBy(order).limit(count).select("m")


def _typed_cells() -> list[Cell]:
    return [
        (
            "limit-agg/typed/min-int-asc",
            "rows",
            lambda s, t, fn, w: _limited(t, fn.min("i"), fn.col("m"), 4),
        ),
        (
            "limit-agg/typed/max-int-desc-nulls-first",
            "rows",
            lambda s, t, fn, w: _limited(t, fn.max("i"), fn.col("m").desc_nulls_first(), 4),
        ),
        (
            "limit-agg/typed/max-int-desc-35",
            "rows",
            lambda s, t, fn, w: _limited(t, fn.max("i"), fn.col("m").desc(), 35),
        ),
        (
            "limit-agg/typed/min-int-asc-nulls-last-35",
            "rows",
            lambda s, t, fn, w: _limited(t, fn.min("i"), fn.col("m").asc_nulls_last(), 35),
        ),
        (
            "limit-agg/typed/min-string-asc",
            "rows",
            lambda s, t, fn, w: _limited(t, fn.min(fn.col("i").cast("string")), "m", 4),
        ),
        (
            "limit-keys/typed/distinct-int-asc",
            "rows",
            lambda s, t, fn, w: t["topn_keys"].select("k").distinct().orderBy("k").limit(3),
        ),
        (
            "limit-keys/typed/drop-duplicates-asc",
            "rows",
            lambda s, t, fn, w: t["topn_keys"].select("k").dropDuplicates().orderBy("k").limit(3),
        ),
    ]


def limit_cells() -> list[Cell]:
    cells: list[Cell] = [
        (f"limit-agg/sql/{name}", "rows", lambda s, t, fn, w, q=sql, c=kept: s.sql(q).select(*c))
        for name, (sql, kept) in LIMITED_SQL.items()
    ]
    cells += [
        (f"limit-keys/sql/{name}", "rows", lambda s, t, fn, w, q=sql: s.sql(q))
        for name, sql in KEY_SQL.items()
    ]
    return cells + _typed_cells()
