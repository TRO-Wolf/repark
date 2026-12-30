from __future__ import annotations

import argparse
import datetime
import json
import math
import re
import sys
from decimal import Decimal
from pathlib import Path
from typing import Any

FIXTURE = Path(__file__).with_name("spark_moving_float_state_1_spark_oracle.json")
ANSI_MODES = ("true", "false")
FLAT = "VALUES (1, 0.1D), (2, 0.3D), (3, 0.3D), (4, 0.3D), (5, 0.3D), (6, 0.3D) AS t(i, x)"
SPIKE9 = "VALUES (1, 1.1D), (2, 1.0E9D), (3, 1.1D), (4, 1.1D), (5, 1.4D), (6, 1.9D) AS t(i, x)"
SPIKE16 = "VALUES (1, 1.1D), (2, 1.0E16D), (3, 1.1D), (4, 1.1D), (5, 1.4D), (6, 1.9D) AS t(i, x)"
REGISTER = (
    "VALUES (1, 1.0E16D), (2, 1.0D), (3, 1.0D), (4, 1.0E16D), (5, 1.0D), (6, 1.0D) AS t(i, x)"
)
NAN = "VALUES (1, 1.0D), (2, CAST('NaN' AS DOUBLE)), (3, 2.0D), (4, 3.0D) AS t(i, x)"
INF = "VALUES (1, 1.0D), (2, CAST('Infinity' AS DOUBLE)), (3, 2.0D), (4, 3.0D) AS t(i, x)"
OVERFLOW = "VALUES (1, 1.0E308D), (2, 1.0E308D), (3, 1.0D), (4, 2.0D) AS t(i, x)"
EMPTIED = (
    "VALUES (1, 1.0D), (2, CAST(NULL AS DOUBLE)), (3, CAST(NULL AS DOUBLE)), (4, 2.0D), "
    "(5, 4.0D) AS t(i, x)"
)
EMPTIED_INT = "VALUES (1, 5), (2, CAST(NULL AS INT)), (3, CAST(NULL AS INT)), (4, 7) AS t(i, x)"
INTS = "VALUES (1, 1), (2, 3), (3, 3), (4, 3), (5, 3), (6, 3) AS t(i, x)"
BIGINT = "VALUES (1, 7L), (2, 100000000000000000L), (3, 7L), (4, 13L) AS t(i, x)"
NAN_PAIRS = (
    "VALUES (1, 1.0D), (3, CAST('NaN' AS DOUBLE)), (5, 0.1D), (7, 0.2D), (9, 0.3D), "
    "(11, 0.7D), (13, 1.1D) AS t(i, x)"
)
R1 = "ORDER BY i ROWS BETWEEN 1 PRECEDING AND CURRENT ROW"
R4 = "ORDER BY i ROWS BETWEEN 4 PRECEDING AND CURRENT ROW"
CLASS = "ORDER BY i RANGE BETWEEN 2 PRECEDING AND 1 PRECEDING"
K51 = "ORDER BY i RANGE BETWEEN 5 PRECEDING AND 1 PRECEDING"
RUNNING = "ORDER BY i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW"
CELLS: dict[str, tuple[str, str, str, str]] = {
    "flat/stddev_samp": ("cancellation to a negative m2", "stddev_samp(x)", R4, FLAT),
    "flat/var_pop": ("cancellation to a negative m2", "var_pop(x)", R4, FLAT),
    "flat/regr_slope": ("cancellation in the regression state", "regr_slope(x, i)", R4, FLAT),
    "spike9/stddev_pop": ("residue of a large value that left", "stddev_pop(x)", R1, SPIKE9),
    "spike9/sum": ("residue of a large value that left", "sum(x)", R1, SPIKE9),
    "spike16/avg": ("residue of a large value that left", "avg(x)", R1, SPIKE16),
    "register/sum": ("WIN-SLIDE-FLOAT-1's own fixture", "sum(x)", R1, REGISTER),
    "nan/sum": ("a NaN that left stays", "sum(x)", R1, NAN),
    "nan/stddev_pop": ("a NaN that left stays", "stddev_pop(x)", R1, NAN),
    "inf/sum": ("an infinity that left leaves NaN", "sum(x)", R1, INF),
    "inf/var_pop": ("an infinity that left leaves NaN", "var_pop(x)", R1, INF),
    "overflow/sum": ("a sum that overflowed stays infinite", "sum(x)", R1, OVERFLOW),
    "emptied/var_pop": ("no valued row left", "var_pop(x)", R1, EMPTIED),
    "emptied/min": ("no valued row left: min keeps its value", "min(x)", R1, EMPTIED_INT),
    "emptied/bit_xor": ("no valued row left: bit_xor answers 0", "bit_xor(x)", R1, EMPTIED_INT),
    "ints/stddev_samp": ("integers through the float state", "stddev_samp(x)", R4, INTS),
    "bigint/avg": ("a BIGINT spike through the float sum of avg", "avg(x)", R1, BIGINT),
    "class/stddev_pop": ("#1719's class frame, residue of a spike", "stddev_pop(x)", CLASS, SPIKE9),
    "class/sum_nan": ("K51 frames of two rows slide on once a NaN left", "sum(x)", K51, NAN_PAIRS),
    "control/running_sum": ("control: a running total", "sum(x)", RUNNING, SPIKE16),
    "control/rescan_covar": ("control: covar_pop computed afresh", "covar_pop(x, x)", R4, FLAT),
    "control/corr": ("corr divides by zero on a flat frame", "corr(x, i)", R4, FLAT),
}
EXACT = ("sum(", "avg(")


def statement(key: str) -> str:
    _, call, frame, source = CELLS[key]
    return f"SELECT i, {call} OVER ({frame}) AS r FROM {source} ORDER BY i"


def native_statement(key: str) -> str:
    sql = re.sub(r"(-?\d+(?:\.\d+)?(?:E-?\d+)?)D\b", r"CAST(\1 AS DOUBLE)", statement(key))
    return re.sub(r"\b(\d+)L\b", r"CAST(\1 AS BIGINT)", sql)


def exact(key: str) -> bool:
    return CELLS[key][1].startswith(EXACT)


def render(value: Any) -> Any:
    if value is None or isinstance(value, bool | int):
        return value
    if isinstance(value, float):
        return {"hex": value.hex(), "repr": "NaN" if math.isnan(value) else repr(value)}
    if isinstance(value, Decimal):
        return {"decimal": str(value)}
    return {"other": str(value)}


def outcome(error: Exception) -> str:
    condition = re.search(r"\[([A-Z][A-Z0-9_]+)\]", str(error))
    first = str(error).splitlines()[0][:120] if str(error) else ""
    return condition.group(1) if condition else first


def rows(collected: list[list[Any]]) -> dict[str, Any]:
    return {"rows": [[render(value) for value in row] for row in collected]}


def measure(session: Any, ansi: str) -> dict[str, Any]:
    session.conf.set("spark.sql.ansi.enabled", ansi)
    found: dict[str, Any] = {}
    for key in CELLS:
        try:
            found[key] = rows([list(row) for row in session.sql(statement(key)).collect()])
        except Exception as error:
            found[key] = {"error": outcome(error)}
    return found


def record(path: Path) -> None:
    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder.master("local[1]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("OFF")
    document = {
        "spark": session.version,
        "recorded": datetime.date.today().isoformat(),
        "settings": {
            "spark.sql.session.timeZone": "UTC",
            "spark.sql.ansi.enabled": list(ANSI_MODES),
        },
        "modes": {ansi: measure(session, ansi) for ansi in ANSI_MODES},
    }
    session.stop()
    path.write_text(json.dumps(document, indent=1, sort_keys=True) + "\n", encoding="utf-8")


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--out", type=Path, default=FIXTURE)
    arguments = parser.parse_args(argv)
    record(arguments.out)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
