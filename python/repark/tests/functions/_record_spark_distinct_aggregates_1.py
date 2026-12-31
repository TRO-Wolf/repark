from __future__ import annotations

import argparse
import json
import math
import re
import struct
import sys
from collections.abc import Callable
from decimal import Decimal
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

FIXTURE = Path(__file__).resolve().parent / "spark_distinct_aggregates_1_spark_oracle.json"
ANSI_MODES: tuple[str, ...] = ("true", "false")
NAN = float("nan")
SIGNED_NAN = struct.unpack(">d", bytes.fromhex("fff8000000000001"))[0]
ROWS: list[tuple[int, float | None, float | None]] = [
    (1, 1.0, 1.0),
    (1, 1.0, 1.0),
    (1, 2.0, 3.0),
    (1, 3.0, 5.0),
    (1, 3.0, 5.0),
    (1, None, 2.0),
    (1, 4.0, None),
    (1, 2.0, 3.0),
    (1, 2.0, 7.0),
    (2, 1.0, 2.0),
    (2, 2.0, 4.0),
    (2, 2.0, 4.0),
    (2, 5.0, 1.0),
    (2, -0.0, 6.0),
    (2, 0.0, 6.0),
    (3, 7.0, 7.0),
    (3, 7.0, 7.0),
    (4, None, None),
    (4, 1.5, None),
    (5, NAN, 1.0),
    (5, SIGNED_NAN, 1.0),
    (5, 2.0, 3.0),
    (5, 4.0, 1.0),
    (5, 2.0, 3.0),
    (6, 1.25, 10.0),
    (6, 2.5, 20.0),
    (6, 1.25, 10.0),
    (6, 3.75, 15.0),
    (6, 2.5, 20.0),
    (6, 100.0, -4.0),
]
PAIRED = (
    "corr",
    "covar_pop",
    "covar_samp",
    "regr_count",
    "regr_sxx",
    "regr_syy",
    "regr_sxy",
    "regr_avgx",
    "regr_avgy",
    "regr_slope",
    "regr_intercept",
    "regr_r2",
)
PAIR_ARGUMENTS = {"double": "v, w", "int": "vi, wi"}
AVERAGES = ("avg", "mean", "try_avg")
AVERAGE_INPUTS = {
    "tinyint": "vt",
    "smallint": "vs",
    "int": "vi",
    "bigint": "wi",
    "float": "vf",
    "double": "v",
    "decimal": "vd",
}
DAY_TIME = (
    "unix_micros(TIMESTAMP'1970-01-01 00:00:00' + {}(DISTINCT make_dt_interval(0, 0, 0, vd)))"
)
OTHERS = {
    "percentile_approx": "percentile_approx(DISTINCT v, 0.5)",
    "percentile_approx/accuracy": "percentile_approx(DISTINCT vi, 0.5, 100)",
    "approx_percentile/array": "approx_percentile(DISTINCT v, array(0.25, 0.75))",
    "stddev_samp": "stddev_samp(DISTINCT v)",
    "var_pop": "var_pop(DISTINCT v)",
}
REFUSED = {"nth_value": "nth_value(DISTINCT v, 2)"}
TABLE = "agg_distinct"
Build = Callable[[Any, Any, Any], Any]


def _integral(value: float | None) -> int | None:
    return None if value is None or math.isnan(value) else int(value)


def _decimal(value: float | None) -> Decimal | None:
    if value is None or math.isnan(value):
        return None
    return Decimal(repr(value)).quantize(Decimal("0.01"))


def table() -> pa.Table:
    groups, values, weights = zip(*ROWS, strict=True)
    return pa.table(
        {
            "g": pa.array(groups, pa.int32()),
            "v": pa.array(values, pa.float64()),
            "w": pa.array(weights, pa.float64()),
            "vt": pa.array([_integral(v) for v in values], pa.int8()),
            "vs": pa.array([_integral(v) for v in values], pa.int16()),
            "vi": pa.array([_integral(v) for v in values], pa.int32()),
            "wi": pa.array([_integral(w) for w in weights], pa.int64()),
            "vf": pa.array(values, pa.float32()),
            "vd": pa.array([_decimal(v) for v in values], pa.decimal128(10, 2)),
        }
    )


def calls() -> dict[str, str]:
    found: dict[str, str] = {}
    for name in PAIRED:
        for kind, arguments in PAIR_ARGUMENTS.items():
            found[f"{name}/{kind}"] = f"{name}(DISTINCT {arguments})"
    for name in AVERAGES:
        for kind, column in AVERAGE_INPUTS.items():
            found[f"{name}/{kind}"] = f"{name}(DISTINCT {column})"
        found[f"{name}/day-time"] = DAY_TIME.format(name)
    found.update(OTHERS)
    return found


def _roads(call: str) -> dict[str, Build]:
    return {
        "sql": lambda s, t, fn: s.sql(f"SELECT g, {call} AS r FROM {TABLE} GROUP BY g"),
        "beside": lambda s, t, fn: s.sql(
            f"SELECT g, {call} AS r, count(v) AS c FROM {TABLE} GROUP BY g"
        ),
        "global": lambda s, t, fn: s.sql(f"SELECT {call} AS r FROM {TABLE}"),
        "api": lambda s, t, fn: t.groupBy("g").agg(fn.expr(call).alias("r")),
        "api-beside": lambda s, t, fn: t.groupBy("g").agg(
            fn.expr(call).alias("r"), fn.count("v").alias("c")
        ),
        "selectexpr": lambda s, t, fn: t.selectExpr(f"{call} AS r"),
    }


def cells() -> dict[str, Build]:
    found: dict[str, Build] = {}
    for name, call in calls().items():
        for road, build in _roads(call).items():
            found[f"{road}/{name}"] = build
    for name, call in REFUSED.items():
        found[f"sql/{name}"] = lambda s, t, fn, c=call: s.sql(
            f"SELECT g, {c} AS r FROM {TABLE} GROUP BY g"
        )
        found[f"global/{name}"] = lambda s, t, fn, c=call: s.sql(f"SELECT {c} AS r FROM {TABLE}")
    return found


def render(value: Any) -> Any:
    if isinstance(value, float):
        return "nan" if math.isnan(value) else value.hex()
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, (list, tuple)):
        return [render(item) for item in value]
    return value


def outcome(error: Exception) -> str:
    condition = re.search(r"\[([A-Z][A-Z0-9_.]+)\]", str(error))
    return f"{type(error).__name__}:{condition.group(1) if condition else '-'}"


def answer(build: Callable[[], Any]) -> dict[str, Any]:
    try:
        rows = [render(list(row)) for row in build().collect()]
    except Exception as error:
        return {"error": outcome(error)}
    return {"value": sorted(rows, key=json.dumps)}


def measure(session: Any, functions: Any, root: Path) -> dict[str, dict[str, Any]]:
    root.mkdir(parents=True, exist_ok=True)
    path = root / f"{TABLE}.parquet"
    pq.write_table(table(), path)
    found: dict[str, dict[str, Any]] = {}
    for ansi in ANSI_MODES:
        session.conf.set("spark.sql.ansi.enabled", ansi)
        frame = session.read.parquet(str(path))
        frame.createOrReplaceTempView(TABLE)
        found[ansi] = {
            key: answer(lambda b=build, f=frame: b(session, f, functions))
            for key, build in cells().items()
        }
    return found


def record(path: Path, scratch: Path) -> None:
    from pyspark.sql import SparkSession, functions

    session = (
        SparkSession.builder.master("local[1]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    modes = measure(session, functions, scratch)
    document = {"spark": session.version, "recorded": "2026-12-30", "modes": modes}
    session.stop()
    path.write_text(json.dumps(document, indent=1, sort_keys=True) + "\n", encoding="utf-8")


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--out", type=Path, default=FIXTURE)
    parser.add_argument("--scratch", type=Path, required=True)
    arguments = parser.parse_args(argv)
    record(arguments.out, arguments.scratch)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
