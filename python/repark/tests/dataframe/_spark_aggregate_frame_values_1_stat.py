from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, date, datetime
from decimal import Decimal
from typing import Any

import pyarrow as pa

Cell = tuple[str, str, Callable[[Any, dict[str, Any], Any, Any], Any]]
REFUSED_COLUMNS: dict[str, str] = {
    "string": "s",
    "boolean": "b",
    "date": "dt",
    "timestamp": "ts",
    "binary": "bin",
    "array": "arr",
}


def stat_tables() -> dict[str, pa.Table]:
    return {
        "stat_types": pa.table(
            {
                "s": pa.array(["1.5", "2.5", "4", None], pa.string()),
                "b": pa.array([True, False, True, None], pa.bool_()),
                "dt": pa.array(
                    [date(2020, 1, 1), date(2020, 1, 3), date(2020, 1, 2), None], pa.date32()
                ),
                "ts": pa.array(
                    [
                        datetime(2020, 1, 1, tzinfo=UTC),
                        datetime(2020, 1, 2, tzinfo=UTC),
                        datetime(2020, 1, 5, tzinfo=UTC),
                        None,
                    ],
                    pa.timestamp("us", tz="UTC"),
                ),
                "bin": pa.array([b"\x01", b"\x02\x03", b"\x04", None], pa.binary()),
                "arr": pa.array([[1, 2], [3], [4, 5], None], pa.list_(pa.int32())),
                "dec": pa.array(
                    [Decimal("1.50"), Decimal("2.25"), Decimal("0.75"), None],
                    pa.decimal128(10, 2),
                ),
                "x": pa.array([1.0, 2.0, 3.5, 4.0], pa.float64()),
            }
        )
    }


def stat_cells() -> list[Cell]:
    cells: list[Cell] = []
    for type_name, column in {**REFUSED_COLUMNS, "decimal": "dec"}.items():
        cells += [
            (
                f"stat-type/corr/{type_name}",
                "rows",
                lambda s, t, fn, w, c=column: t["stat_types"].stat.corr(c, "x"),
            ),
            (
                f"stat-type/cov/{type_name}",
                "rows",
                lambda s, t, fn, w, c=column: t["stat_types"].cov("x", c),
            ),
        ]
    return cells
