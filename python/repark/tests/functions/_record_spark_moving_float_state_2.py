from __future__ import annotations

import argparse
import datetime
import json
import math
import re
import struct
import sys
from decimal import Decimal
from fractions import Fraction
from pathlib import Path
from typing import Any

from _record_spark_moving_float_state_1 import outcome, rows

FIXTURE = Path(__file__).with_name("spark_moving_float_state_2_spark_oracle.json")
ANSI_MODES = ("true", "false")
A = 1e9 + 2.0**-22
B = 1e9 + 2.0**-23
EDGE_X = [A, B, A, B, A, B]
EDGE_Y = [1.0, 2.0, 3.0, 5.0, 4.0, 9.0]


def literal(value: float | None) -> str:
    if value is None:
        return "CAST(NULL AS DOUBLE)"
    if math.isnan(value):
        return "CAST('NaN' AS DOUBLE)"
    if math.isinf(value):
        return "CAST('Infinity' AS DOUBLE)" if value > 0 else "CAST('-Infinity' AS DOUBLE)"
    return f"{Decimal(value)}D"


def values(columns: list[list[float | None]], names: str) -> str:
    body = ", ".join(
        "(" + ", ".join([str(i + 1)] + [literal(column[i]) for column in columns]) + ")"
        for i in range(len(columns[0]))
    )
    return f"VALUES {body} AS t(i, {names})"


EDGE = values([EDGE_X, EDGE_Y], "x, y")
SPREADLESS = values([[1.0, 1.0, 2.0], [1.0, 2.0, 3.0]], "y, x")
ABSORBED_X = [1e16] + [1.0] * 64 + [-1e16] + [2.5] * 64
ABSORBED = values([ABSORBED_X], "x")
TINY = 2.0**-1074
UNDERFLOW = values([[0.0, TINY, 0.0], [TINY, 0.0, TINY]], "y, x")
R1 = "ORDER BY i ROWS BETWEEN 1 PRECEDING AND CURRENT ROW"
R2 = "ORDER BY i ROWS BETWEEN 2 PRECEDING AND CURRENT ROW"
R59 = "ORDER BY i ROWS BETWEEN 59 PRECEDING AND CURRENT ROW"
R69 = "ORDER BY i ROWS BETWEEN 69 PRECEDING AND CURRENT ROW"
WHOLE = "ORDER BY i ROWS BETWEEN 69 PRECEDING AND 69 FOLLOWING"
WIDTH = 70
NAN, INF = float("nan"), float("inf")
VARIANTS: dict[str, list[float | None]] = {
    "f": [None, None, None],
    "n": [None, NAN, None],
    "p": [None, INF, None],
    "m": [None, -INF, None],
    "pm": [INF, None, -INF],
}
SINGLE = ["sum", "avg", "var_pop", "var_samp", "stddev_pop", "stddev_samp"]
PAIRS = [
    "regr_sxx",
    "regr_syy",
    "regr_avgx",
    "regr_avgy",
    "regr_sxy",
    "regr_slope",
    "regr_intercept",
    "regr_r2",
]


def probe(context: str, x: str, y: str) -> tuple[list[float], list[float]]:
    xs, ys = [], []
    for row in range(WIDTH):
        if context == "xconst":
            first, second = 5.0, 3.0 + row % 5
        elif context == "yconst":
            first, second = 1.0 + row % 7, 7.0
        else:
            first, second = 1.0 + row % 7, 3.0 + row % 5 + row % 3
        at = row - (WIDTH - 3)
        if at >= 0:
            first = VARIANTS[x][at] if VARIANTS[x][at] is not None else first
            second = VARIANTS[y][at] if VARIANTS[y][at] is not None else second
        xs.append(first)
        ys.append(second)
    return xs, ys


Call = tuple[str, str]
Cell = tuple[str, list[Call], str, str]
TRAIL_X = [3.0, 1.0, 4.0, 1.0, 5.0, 9.0, 2.0, 6.0, 5.0, 3.0, 5.0, 8.0]
LEVEL_X = [2.0, 4.0, 3.0, 1.0, 5.0, 9.0, 2.0, 6.0, 5.0, 3.0, 5.0, 8.0]
TRAILS: dict[str, tuple[list[float], dict[int, float], dict[int, float | None]]] = {
    "lone": (TRAIL_X, {5: INF}, {}),
    "neg": (TRAIL_X, {5: -INF}, {}),
    "pair": (TRAIL_X, {5: INF, 6: -INF}, {}),
    "same": (TRAIL_X, {5: INF, 6: INF}, {}),
    "right": (TRAIL_X, {}, {5: INF}),
    "gap": (TRAIL_X, {5: INF}, {6: None}),
    "tail": (TRAIL_X, {11: -INF}, {}),
    "level": (LEVEL_X, {2: INF}, {}),
}
TRAIL_FRAMES = {
    "r3": "ORDER BY i ROWS BETWEEN 3 PRECEDING AND CURRENT ROW",
    "f3": "ORDER BY i ROWS BETWEEN CURRENT ROW AND 3 FOLLOWING",
    "d3": "ORDER BY i DESC ROWS BETWEEN 3 PRECEDING AND CURRENT ROW",
    "sh": "ORDER BY i ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING",
}


def trailing_cells() -> dict[str, Cell]:
    cells: dict[str, Cell] = {}
    for name, (xs, ys, gaps) in TRAILS.items():
        second: list[float | None] = [gaps.get(row, xs[row]) for row in range(len(xs))]
        first: list[float | None] = [ys.get(row, float(row + 1)) for row in range(len(xs))]
        source = values([first, second], "y, x")
        for frame, window in TRAIL_FRAMES.items():
            calls = [("regr_sxy(y, x)", "sxy"), ("regr_sxy(x, y)", "swapped")]
            cells[f"trailing/{name}/{frame}"] = ("bar", calls, window, source)
    return cells


def nonfinite_cells() -> dict[str, Cell]:
    cells: dict[str, Cell] = {}
    for context in ("spread", "xconst", "yconst"):
        for x in VARIANTS:
            for y in ("f", "n", "p", "pm"):
                xs, ys = probe(context, x, y)
                source = values([xs, ys], "x, y")
                calls = [(f"{name}(x)", name) for name in SINGLE] if y == "f" else []
                calls += [(f"{name}(y, x)", name) for name in PAIRS]
                cells[f"nonfinite/{context}/{x}/{y}"] = ("bar", calls, WHOLE, source)
                cells[f"nonfinite/{context}/{x}/{y}/corr"] = (
                    "bar",
                    [("corr(x, y)", "corr")],
                    WHOLE,
                    source,
                )
    return cells


CELLS: dict[str, Cell] = {
    "f1/corr": ("bar", [("corr(y, x)", "r")], R1, SPREADLESS),
    "edge/var_pop": ("exact", [("var_pop(x)", "r")], R2, EDGE),
    "edge/var_samp": ("exact", [("var_samp(x)", "r")], R2, EDGE),
    "edge/stddev_pop": ("exact", [("stddev_pop(x)", "r")], R2, EDGE),
    "edge/regr_sxx": ("exact", [("regr_sxx(y, x)", "r")], R2, EDGE),
    "edge/regr_slope": ("exact", [("regr_slope(y, x)", "r")], R2, EDGE),
    "edge/corr": ("exact", [("corr(x, y)", "r")], R2, EDGE),
    "edge/regr_r2": ("exact", [("regr_r2(y, x)", "r")], R2, EDGE),
    "try/sum_60": ("bits", [("try_sum(x)", "r")], R59, ABSORBED),
    "try/avg_60": ("bits", [("try_avg(x)", "r")], R59, ABSORBED),
    "try/float_avg_60": ("bits", [("try_avg(CAST(x AS FLOAT))", "r")], R59, ABSORBED),
    "try/sum_70": ("exact", [("try_sum(x)", "r")], R69, ABSORBED),
    "try/avg_70": ("exact", [("try_avg(x)", "r")], R69, ABSORBED),
    "try/float_sum_70": ("exact", [("try_sum(CAST(x AS FLOAT))", "r")], R69, ABSORBED),
    "try/float_avg_70": ("exact", [("try_avg(CAST(x AS FLOAT))", "r")], R69, ABSORBED),
    **nonfinite_cells(),
    **trailing_cells(),
    "underflow/sxy": ("bits", [("regr_sxy(y, x)", "sxy")], R1, UNDERFLOW),
}
TRIED = ("try_sum(", "try_avg(")


def statement(key: str) -> str:
    _, calls, frame, source = CELLS[key]
    selected = ", ".join(f"{call} OVER ({frame}) AS {alias}" for call, alias in calls)
    query = f"SELECT i, {selected} FROM {source}"
    if key.startswith("nonfinite/"):
        return f"SELECT * FROM ({query}) AS q WHERE i = {WIDTH} ORDER BY i"
    return f"{query} ORDER BY i"


def native(key: str) -> str | None:
    if any(call.startswith(TRIED) for call, _ in CELLS[key][1]):
        return None
    return re.sub(r"(-?\d+(?:\.\d+)?(?:E-?\d+)?)D\b", r"CAST(\1 AS DOUBLE)", statement(key))


def frame_rows(key: str, row: int) -> range:
    frame = CELLS[key][2]
    preceding = int(frame.split("BETWEEN ")[1].split(" PRECEDING")[0])
    return range(max(0, row - preceding), row + 1)


def root(value: Fraction) -> float:
    if value == 0:
        return 0.0
    shift = 128 - (value.numerator.bit_length() - value.denominator.bit_length()) // 2
    scaled = math.isqrt(value.numerator * 4**shift // value.denominator)
    return float(Fraction(scaled, 2**shift))


def narrowed(value: float) -> float:
    return float(struct.unpack("f", struct.pack("f", value))[0])


def edge_exact(name: str, row: int) -> float | None:
    span = frame_rows("edge/" + name, row)
    xs = [Fraction(EDGE_X[i]) for i in span]
    ys = [Fraction(EDGE_Y[i]) for i in span]
    n = len(xs)
    sxx = n * sum(x * x for x in xs) - sum(xs) ** 2
    syy = n * sum(y * y for y in ys) - sum(ys) ** 2
    sxy = n * sum(x * y for x, y in zip(xs, ys, strict=True)) - sum(xs) * sum(ys)
    if name == "var_pop":
        return float(sxx / n**2)
    if name == "var_samp":
        return None if n < 2 else float(sxx / (n * (n - 1)))
    if name == "stddev_pop":
        return root(sxx / n**2)
    if name == "regr_sxx":
        return float(sxx / n)
    if name == "regr_slope":
        return None if sxx == 0 else float(sxy / sxx)
    if name == "regr_r2":
        if sxx == 0:
            return None
        return 1.0 if syy == 0 else float(sxy * sxy / (sxx * syy))
    if n < 2 or sxx == 0 or syy == 0:
        return None
    return math.copysign(root(sxy * sxy / (sxx * syy)), float(sxy))


def try_exact(key: str, row: int) -> float:
    narrow = "float" in key
    span = frame_rows(key, row)
    picked = [Fraction(narrowed(ABSORBED_X[i]) if narrow else ABSORBED_X[i]) for i in span]
    total = sum(picked)
    if "avg" in key:
        return float(total / len(picked))
    return float(total)


def exact_answers(key: str) -> list[float | None]:
    if key.startswith("edge/"):
        return [edge_exact(key.split("/")[1], row) for row in range(len(EDGE_X))]
    return [try_exact(key, row) for row in range(len(ABSORBED_X))]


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
