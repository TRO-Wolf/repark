from __future__ import annotations

import argparse
import json
import re
import sys
from collections.abc import Callable
from pathlib import Path
from typing import Any

FIXTURE = Path(__file__).resolve().parent / "spark_concat_ws_array_1_spark_oracle.json"
ANSI_MODES: tuple[str, ...] = ("true", "false")
ROWS = [
    (1, 1, "a", "p,q", ["x", None, "y"], [1, 2], [1.5, 1.0e20, None, -0.0], [1.5, 1.0e20]),
    (2, 1, None, "", [], [], [], []),
    (3, 1, "zz", None, None, None, None, None),
    (
        5,
        2,
        "a",
        ",",
        ["", "b"],
        [3],
        [1.0e7, 9999999.0, 0.001, 9.0e-4, 123456789.125],
        [1.0e7, 0.1, 9.0e-4],
    ),
    (
        6,
        3,
        None,
        None,
        [None, None],
        [None, 4],
        [1.0e-300, 5e-324, None, 0.0],
        [None, -0.0, 3.4e38],
    ),
]
SCHEMA = (
    "i bigint, g bigint, s string, s2 string, arr array<string>, ai array<bigint>, "
    "ad array<double>, af array<float>"
)
INFINITE_ROW = (
    "SELECT CAST(4 AS BIGINT) AS i, CAST(2 AS BIGINT) AS g, '' AS s, 'r' AS s2, "
    "array(CAST(NULL AS STRING)) AS arr, array(CAST(NULL AS BIGINT)) AS ai, "
    "array(CAST('NaN' AS DOUBLE), CAST('Infinity' AS DOUBLE), CAST('-Infinity' AS DOUBLE)) AS ad, "
    "array(CAST('NaN' AS FLOAT), CAST('-Infinity' AS FLOAT)) AS af"
)
CALLS = {
    "array": "concat_ws('|', arr)",
    "array_beside_strings": "concat_ws('|', 'p', arr, s)",
    "array_twice": "concat_ws('-', arr, arr)",
    "array_built": "concat_ws('|', array(s, 'k', s))",
    "split": "concat_ws('/', split(s2, ','))",
    "null_separator": "concat_ws(CAST(NULL AS STRING), arr)",
    "empty_separator": "concat_ws('', arr, s)",
    "null_array": "concat_ws('|', CAST(NULL AS ARRAY<STRING>))",
    "empty_array": "concat_ws('|', CAST(array() AS ARRAY<STRING>))",
    "separator_alone": "concat_ws('|')",
    "null_separator_alone": "concat_ws(CAST(NULL AS STRING))",
    "integer_array": "concat_ws('|', ai)",
    "null_argument": "concat_ws('|', arr, NULL, s)",
    "integers": "concat_ws('|', i, g)",
    "strings": "concat_ws('|', s, s2, 'k')",
    "double_array": "concat_ws('|', ad)",
    "float_array": "concat_ws('|', af)",
    "numbers_beside_strings": "concat_ws('-', s, ad, af)",
}
Build = Callable[[Any, Any, Any], Any]


def _api(functions: Any) -> dict[str, Callable[[], Any]]:
    return {
        "array": lambda: functions.concat_ws("|", "arr"),
        "array_beside_strings": lambda: functions.concat_ws("|", functions.lit("p"), "arr", "s"),
        "array_twice": lambda: functions.concat_ws("-", "arr", "arr"),
        "integer_array": lambda: functions.concat_ws("|", "ai"),
        "separator_alone": lambda: functions.concat_ws("|"),
        "strings": lambda: functions.concat_ws("|", "s", "s2", functions.lit("k")),
        "double_array": lambda: functions.concat_ws("|", "ad"),
        "float_array": lambda: functions.concat_ws("|", "af"),
    }


def cells() -> dict[str, Build]:
    found: dict[str, Build] = {}
    for name, call in CALLS.items():
        found[f"sql/{name}"] = lambda s, t, fn, c=call: s.sql(f"SELECT i, {c} AS r FROM ta")
        found[f"expr/{name}"] = lambda s, t, fn, c=call: t.select("i", fn.expr(c).alias("r"))
        found[f"select_expr/{name}"] = lambda s, t, fn, c=call: t.selectExpr("i", f"{c} AS r")
    for name in _api(None):
        found[f"api/{name}"] = lambda s, t, fn, n=name: t.select("i", _api(fn)[n]().alias("r"))
    found["sql/group"] = lambda s, t, fn: s.sql(
        "SELECT g, concat_ws('|', sort_array(collect_list(s))) AS r FROM ta GROUP BY g"
    )
    found["sql/window"] = lambda s, t, fn: s.sql(
        "SELECT i, concat_ws('|', sort_array(collect_set(s) OVER (PARTITION BY g ORDER BY i))) "
        "AS r FROM ta"
    )
    found["sql/filter"] = lambda s, t, fn: s.sql(
        "SELECT i FROM ta WHERE concat_ws('|', arr) = 'x|y'"
    )
    return found


def outcome(error: Exception) -> str:
    condition = re.search(r"\[([A-Z][A-Z0-9_.]+)\]", str(error))
    return f"{type(error).__name__}:{condition.group(1) if condition else '-'}"


def answer(build: Callable[[], Any]) -> dict[str, Any]:
    try:
        rows = [list(row) for row in build().collect()]
    except Exception as error:
        return {"error": outcome(error)}
    return {"rows": sorted(rows, key=json.dumps)}


def measure(session: Any, functions: Any) -> dict[str, dict[str, Any]]:
    found: dict[str, dict[str, Any]] = {}
    for ansi in ANSI_MODES:
        session.conf.set("spark.sql.ansi.enabled", ansi)
        frame = session.createDataFrame(ROWS, SCHEMA).union(session.sql(INFINITE_ROW))
        frame.createOrReplaceTempView("ta")
        found[ansi] = {
            key: answer(lambda b=build, f=frame: b(session, f, functions))
            for key, build in cells().items()
        }
    return found


def record(path: Path) -> None:
    from pyspark.sql import SparkSession, functions

    session = (
        SparkSession.builder.master("local[1]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    modes = measure(session, functions)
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
