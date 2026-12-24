from __future__ import annotations

import gzip
import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path

from repark_parity.scoreboard.encoding import read_records
from repark_parity.scoreboard.grid import ZONES, scalar_grid, write_cells

ORACLE_FILE = Path(__file__).with_name("spark_dates_wrong_values_1_spark_oracle.jsonl.gz")
WALLS = [
    "2024-03-10 02:30:00.123456",
    "2024-11-03 01:30:00",
    "2024-03-31 01:30:00",
    "2024-10-27 01:30:00",
    "2024-04-07 01:45:00",
    "2024-10-06 02:15:00",
    "1942-09-01 00:30:00",
    "1960-04-24 02:30:00",
    "1969-12-31 23:59:59.999999",
    "2050-03-13 02:30:00",
    "2100-11-07 01:30:00",
    "2024-02-29 12:00:00",
    "1900-02-28 23:59:59.999999",
    None,
]
EDGES = ["0001-01-01 00:00:00", "9999-12-31 12:00:00"]
TEXTS = [
    "2024-01-01T03:04:05.123456+05:30",
    "2024-03-10T10:30:00Z",
    "2024-11-03 01:30",
    "2024-02-29T23:59:59-08:00",
    "1969-12-31 23:59:59.5",
    " 2024-07-01 ",
    "2024-07-01",
    "2100-07-10 12:00:00+01:00",
    "nonsense",
    None,
]
YEARS = [1, 1582, 1900, 1969, 1970, 2000, 2024, 2038, 2262, 9999, 10000, None]
DAYS = [0, 1, -1, 2, -3, 106751990, None]
TYPED_ONLY = {"typed-column"}
NO_EXPR = {"sql-literal", "sql-column", "typed-column", "sql-filter"}


def _strings(values: list[str | None]) -> str:
    rid = f"pa.array(list(range({len(values)})),pa.int64())"
    return f"pa.table({{'x':pa.array({values!r},pa.string()),'rid':{rid}}})"


def _ints(values: list[int | None]) -> str:
    rid = f"pa.array(list(range({len(values)})),pa.int64())"
    return f"pa.table({{'x':pa.array({values!r},pa.int32()),'rid':{rid}}})"


LITERAL = "'2024-03-09 02:30:00'"
GRIDS = (
    (
        "add-day",
        "+",
        f"CAST({LITERAL} AS TIMESTAMP) + INTERVAL 1 DAY",
        "CAST(x AS TIMESTAMP) + INTERVAL 1 DAY",
        "F.col('x').cast('timestamp') + F.expr('INTERVAL 1 DAY')",
        _strings(WALLS + EDGES),
        None,
    ),
    (
        "add-calendar",
        "make_interval",
        f"CAST({LITERAL} AS TIMESTAMP) + make_interval(0,1,0,1,1,0,0)",
        "CAST(x AS TIMESTAMP) + make_interval(0,1,0,1,1,0,0)",
        "F.col('x').cast('timestamp') + F.make_interval(F.lit(0),F.lit(1),F.lit(0),F.lit(1),"
        "F.lit(1),F.lit(0),F.lit(0))",
        _strings(WALLS + EDGES),
        None,
    ),
    (
        "date-format-string",
        "date_format",
        "date_format('2024-01-01T03:04:05.123456+05:30','yyyy-MM-dd HH:mm:ss')",
        "date_format(x,'yyyy-MM-dd HH:mm:ss')",
        "F.date_format(F.col('x'),'yyyy-MM-dd HH:mm:ss')",
        _strings(TEXTS),
        None,
    ),
    (
        "date-trunc-day",
        "date_trunc",
        "date_trunc('DAY','2024-03-10 02:30:00')",
        "date_trunc('DAY',x)",
        "F.date_trunc('DAY',F.col('x'))",
        _strings(WALLS + EDGES),
        None,
    ),
    (
        "date-format-brackets",
        "date_format",
        "date_format('2024-01-01 03:04:05','[yyyy-MM-dd][ HH:mm]')",
        "date_format(x,'[yyyy-MM-dd][ HH:mm]')",
        "F.date_format(F.col('x'),'[yyyy-MM-dd][ HH:mm]')",
        _strings(TEXTS),
        None,
    ),
    (
        "date-format-stray-bracket",
        "date_format",
        "date_format('2024-01-01 03:04:05','yyyy-MM-dd]')",
        "date_format(x,'yyyy-MM-dd]')",
        "F.date_format(F.col('x'),'yyyy-MM-dd]')",
        _strings([text for text in TEXTS if text != "nonsense"]),
        None,
    ),
    (
        "date-format-ntz",
        "date_format",
        "date_format(CAST('2024-03-10 02:30:00' AS TIMESTAMP_NTZ),'yyyy-MM-dd HH:mm')",
        "date_format(CAST(x AS TIMESTAMP_NTZ),'yyyy-MM-dd HH:mm')",
        "F.date_format(F.col('x').cast('timestamp_ntz'),'yyyy-MM-dd HH:mm')",
        _strings(WALLS),
        None,
    ),
    (
        "try-make-timestamp",
        "try_make_timestamp",
        "try_make_timestamp(2024,2,29,23,59,59.999999)",
        "try_make_timestamp(x,2,29,23,59,59.999999)",
        "F.try_make_timestamp(F.col('x'),F.lit(2),F.lit(29),F.lit(23),F.lit(59),F.lit(59.999999))",
        _ints(YEARS),
        None,
    ),
    (
        "to-timestamp-ntz",
        "to_timestamp_ntz",
        "to_timestamp_ntz('2024-10-06 02:15:00')",
        "to_timestamp_ntz(x)",
        "F.to_timestamp_ntz(F.col('x'))",
        _strings(WALLS),
        None,
    ),
    (
        "cast-ntz",
        "cast",
        "CAST('2024-03-31 01:30:00' AS TIMESTAMP_NTZ)",
        "CAST(x AS TIMESTAMP_NTZ)",
        "F.col('x').cast('timestamp_ntz')",
        _strings(WALLS),
        NO_EXPR,
    ),
    (
        "months-between",
        "months_between",
        "months_between(CAST('2024-03-31 01:30:00' AS TIMESTAMP), TIMESTAMP '2024-02-29 00:00:00')",
        "months_between(CAST(x AS TIMESTAMP), TIMESTAMP '2024-02-29 00:00:00')",
        "F.months_between(F.col('x').cast('timestamp'), "
        "F.lit('2024-02-29 00:00:00').cast('timestamp'))",
        _strings(WALLS + EDGES),
        None,
    ),
    (
        "to-utc-london",
        "to_utc_timestamp",
        "to_utc_timestamp(CAST('2024-03-31 01:30:00' AS TIMESTAMP),'Europe/London')",
        "to_utc_timestamp(CAST(x AS TIMESTAMP),'Europe/London')",
        "F.to_utc_timestamp(F.col('x').cast('timestamp'),'Europe/London')",
        _strings(WALLS + EDGES),
        None,
    ),
    (
        "from-utc-lord-howe",
        "from_utc_timestamp",
        "from_utc_timestamp(CAST('2100-11-07 01:30:00' AS TIMESTAMP),'Australia/Lord_Howe')",
        "from_utc_timestamp(CAST(x AS TIMESTAMP),'Australia/Lord_Howe')",
        "F.from_utc_timestamp(F.col('x').cast('timestamp'),'Australia/Lord_Howe')",
        _strings(WALLS + EDGES),
        None,
    ),
    (
        "dt-interval-string",
        "make_dt_interval",
        "CAST(make_dt_interval(-1,2,3,4.5) AS STRING)",
        "CAST(make_dt_interval(x,1,2,3.5) AS STRING)",
        "F.make_dt_interval(F.col('x'),F.lit(1),F.lit(2),F.lit(3.5)).cast('string')",
        _ints(DAYS),
        None,
    ),
    (
        "dayname",
        "dayname",
        "dayname('2024-01-01T03:04:05.123456+05:30')",
        "dayname(x)",
        "F.dayname(F.col('x'))",
        _strings(TEXTS),
        TYPED_ONLY,
    ),
    (
        "monthname",
        "monthname",
        "monthname('2024-02-29T23:59:59-08:00')",
        "monthname(x)",
        "F.monthname(F.col('x'))",
        _strings(TEXTS),
        TYPED_ONLY,
    ),
)


def cells() -> list[dict]:
    chosen = []
    for key, name, literal, column, typed, seed, seats in GRIDS:
        expressions = (literal, column, typed)
        grid = scalar_grid(f"sw1dates.{key}", name, expressions, seed, "{v} IS NOT NULL", ZONES)
        chosen.extend(cell for cell in grid if seats is None or cell["seat"] in seats)
    return chosen


def main() -> None:
    chosen = cells()
    with tempfile.TemporaryDirectory(dir=os.environ["SCOREBOARD_OUTPUT_ROOT"]) as scratch:
        cases = Path(scratch) / "cases.jsonl"
        write_cells(cases, chosen)
        destination = Path(scratch) / "run"
        command = [sys.executable, "-m", "repark_parity.scoreboard", "record"]
        subprocess.run([*command, str(cases), str(destination)], check=True)
        answers = read_records(destination / "spark.jsonl")
    with gzip.open(ORACLE_FILE, "wt", encoding="utf-8") as handle:
        for cell in chosen:
            row = {"cell": cell, "spark": answers[cell["id"]]}
            handle.write(json.dumps(row, sort_keys=True) + "\n")


if __name__ == "__main__":
    main()
