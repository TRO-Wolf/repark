from __future__ import annotations

import argparse
import json
import re
import sys
from collections.abc import Callable
from pathlib import Path
from typing import Any

FIXTURE = Path(__file__).resolve().parent / "spark_collect_nulls_clause_1_spark_oracle.json"
ANSI_MODES: tuple[str, ...] = ("true", "false")
ROWS = [(1, 1, 1), (1, None, 2), (1, 1, 3), (1, 4, 4), (2, 5, 1), (2, None, 2), (3, None, 1)]
SCHEMA = "g int, v int, o int"
CALLS = {
    "array_agg_distinct": "array_agg(DISTINCT v) IGNORE NULLS",
    "array_agg": "array_agg(v) IGNORE NULLS",
    "collect_list": "collect_list(v) IGNORE NULLS",
}
Build = Callable[[Any, Any, Any, Any], Any]


def cells() -> dict[str, Build]:
    found: dict[str, Build] = {}
    for name, call in CALLS.items():
        found[f"sql/group/{name}"] = lambda s, t, fn, w, c=call: s.sql(
            f"SELECT g, {c} AS r FROM tn GROUP BY g"
        )
        found[f"sql/global/{name}"] = lambda s, t, fn, w, c=call: s.sql(f"SELECT {c} AS r FROM tn")
        found[f"sql/over/{name}"] = lambda s, t, fn, w, c=call: s.sql(
            f"SELECT g, {c} OVER (PARTITION BY g) AS r FROM tn"
        )
        found[f"expr/group/{name}"] = lambda s, t, fn, w, c=call: t.groupBy("g").agg(
            fn.expr(c).alias("r")
        )
        found[f"expr/over/{name}"] = lambda s, t, fn, w, c=call: t.select(
            "g", fn.expr(c).over(w.partitionBy("g")).alias("r")
        )
        found[f"select_expr/global/{name}"] = lambda s, t, fn, w, c=call: t.selectExpr(
            f"{c} AS r"
        )
    found["api/group/collect_set"] = lambda s, t, fn, w: t.groupBy("g").agg(
        fn.collect_set("v").alias("r")
    )
    found["api/over/collect_set"] = lambda s, t, fn, w: t.select(
        "g", fn.collect_set("v").over(w.partitionBy("g")).alias("r")
    )
    found["api/group/collect_list"] = lambda s, t, fn, w: t.groupBy("g").agg(
        fn.collect_list("v").alias("r")
    )
    found["api/over/collect_list"] = lambda s, t, fn, w: t.select(
        "g", fn.collect_list("v").over(w.partitionBy("g")).alias("r")
    )
    found["sql/group/collect_set"] = lambda s, t, fn, w: s.sql(
        "SELECT g, collect_set(v) AS r FROM tn GROUP BY g"
    )
    found["sql/group/array_agg_plain"] = lambda s, t, fn, w: s.sql(
        "SELECT g, array_agg(v) AS r FROM tn GROUP BY g"
    )
    return found


def render(value: Any) -> Any:
    if isinstance(value, list):
        return sorted(value, key=lambda item: (item is None, item))
    return value


def outcome(error: Exception) -> str:
    condition = re.search(r"\[([A-Z][A-Z0-9_.]+)\]", str(error))
    return f"{type(error).__name__}:{condition.group(1) if condition else '-'}"


def answer(build: Callable[[], Any]) -> dict[str, Any]:
    try:
        rows = [[render(value) for value in row] for row in build().collect()]
    except Exception as error:
        return {"error": outcome(error)}
    return {"rows": sorted(rows, key=json.dumps)}


def measure(session: Any, functions: Any, window: Any) -> dict[str, dict[str, Any]]:
    found: dict[str, dict[str, Any]] = {}
    for ansi in ANSI_MODES:
        session.conf.set("spark.sql.ansi.enabled", ansi)
        frame = session.createDataFrame(ROWS, SCHEMA)
        frame.createOrReplaceTempView("tn")
        found[ansi] = {
            key: answer(lambda b=build, f=frame: b(session, f, functions, window))
            for key, build in cells().items()
        }
    return found


def record(path: Path) -> None:
    from pyspark.sql import SparkSession, functions
    from pyspark.sql.window import Window

    session = (
        SparkSession.builder.master("local[1]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    modes = measure(session, functions, Window)
    document = {"spark": session.version, "recorded": "2026-12-31", "modes": modes}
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
