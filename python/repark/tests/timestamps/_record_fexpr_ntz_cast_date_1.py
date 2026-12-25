from __future__ import annotations

import gzip
import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path

from repark_parity.scoreboard.encoding import read_records
from repark_parity.scoreboard.grid import write_cells

ORACLE_FILE = Path(__file__).with_name("fexpr_ntz_cast_date_1_spark_oracle.jsonl.gz")
ZONES = ("UTC", "America/New_York", "Asia/Kolkata", "America/Sao_Paulo")
NTZ_TYPE = {"spark.sql.timestampType": "TIMESTAMP_NTZ"}
ROWS = (
    (1, (2024, 3, 10, 16, 30, 0), (2024, 3, 10), "2024-03-10 12:30:00"),
    (2, (2024, 11, 3, 11, 30, 0), (2024, 1, 1), "2024-11-03 06:30:00"),
    (3, (2024, 3, 10, 16, 30, 0), (9999, 12, 31), "2024-03-10 12:30:00"),
    (4, (1970, 1, 1, 0, 0, 0), (1970, 1, 1), "1970-01-01 00:00:00"),
    (5, (2024, 3, 10, 16, 30, 0), (1, 1, 1), "2024-03-10 12:30:00"),
    (6, None, None, None),
    (7, (2024, 3, 10, 16, 30, 0), (2018, 11, 4), "2024-03-10 12:30:00"),
    (8, (2000, 3, 1, 4, 59, 59), (2024, 1, 1), "2000-02-29 23:59:59"),
)
G_ROWS = (
    (2, "1969-12-31 23:59:59.1234567", (2024, 3, 10)),
    (4, "2024-01-01t00:00:00", (2024, 3, 10)),
    (6, "2024-01-01 00:00:60", (2024, 3, 10)),
    (8, "2024-03-10 12:30:00", (2024, 3, 10)),
    (1, None, (2024, 3, 10)),
    (3, None, (9999, 12, 31)),
    (5, None, (1, 1, 1)),
    (7, None, None),
)
A_ROWS = (
    (1, (2024, 3, 10), (2024, 3, 10, 7, 30, 0, 1)),
    (2, (1, 1, 1), (1, 1, 1, 12, 0, 0, 0)),
    (3, (1677, 9, 21), (1677, 9, 21, 0, 12, 43, 145224)),
    (4, (2262, 4, 12), (2262, 4, 12, 0, 0, 0, 0)),
    (5, (9999, 12, 31), (9999, 12, 31, 23, 59, 59, 999999)),
    (6, (2018, 11, 4), (2018, 11, 4, 3, 0, 0, 0)),
    (7, (2024, 11, 3), (2024, 11, 3, 6, 30, 0, 0)),
    (8, None, None),
)


def _stamps(walls: list) -> str:
    items = [
        "None" if wall is None else f"dt.datetime{wall!r}.replace(tzinfo=dt.timezone.utc)"
        for wall in walls
    ]
    return "[" + ",".join(items) + "]"


def _dates(days: list) -> str:
    return "[" + ",".join("None" if day is None else f"dt.date{day!r}" for day in days) + "]"


def _seed() -> str:
    rids = [rid for rid, _, _, _ in ROWS]
    texts = [text for _, _, _, text in ROWS]
    return (
        f"pa.table({{'rid':pa.array({rids!r},pa.int32()),"
        f"'ts':pa.array({_stamps([wall for _, wall, _, _ in ROWS])},pa.timestamp('us',tz='UTC')),"
        f"'d':pa.array({_dates([day for _, _, day, _ in ROWS])},pa.date32()),"
        f"'s':pa.array({texts!r},pa.string())}})"
    )


def _seed_strings() -> str:
    rids = [rid for rid, _, _ in G_ROWS]
    texts = [text for _, text, _ in G_ROWS]
    return (
        f"pa.table({{'rid':pa.array({rids!r},pa.int32()),"
        f"'s':pa.array({texts!r},pa.string()),"
        f"'d':pa.array({_dates([day for _, _, day in G_ROWS])},pa.date32())}})"
    )


def _seed_arrays() -> str:
    rids = [rid for rid, _, _ in A_ROWS]
    lists = (
        "["
        + ",".join("None" if day is None else f"[dt.date{day!r},None]" for _, day, _ in A_ROWS)
        + "]"
    )
    return (
        f"pa.table({{'rid':pa.array({rids!r},pa.int32()),"
        f"'ad':pa.array({lists},pa.list_(pa.date32())),"
        f"'ts':pa.array({_stamps([wall for _, _, wall in A_ROWS])},pa.timestamp('us',tz='UTC'))}})"
    )


ONCE = [
    f"fixture({_seed()}).createOrReplaceTempView('ntz_pins')",
    f"fixture({_seed_strings()}).createOrReplaceTempView('ntz_strings')",
    f"fixture({_seed_arrays()}).createOrReplaceTempView('ntz_arrays')",
]
SETUP = ["df = s.table('ntz_pins')", "even = F.col('rid') % 2 == 0"]
CAST = "F.expr('CAST(ts AS TIMESTAMP_NTZ)')"
FRAME = {
    "fexpr-alone": f"df.select('rid', {CAST}.alias('v'))",
    "when-fexpr-col": f"df.select('rid', F.when(even, {CAST}).otherwise(F.col('d')).alias('v'))",
    "when-fexpr-fexpr": (
        f"df.select('rid', F.when(even, {CAST}).otherwise(F.expr('d')).alias('v'))"
    ),
    "fexpr-whole-case": (
        "df.select('rid', F.expr('CASE WHEN rid % 2 = 0 THEN CAST(ts AS TIMESTAMP_NTZ) "
        "ELSE d END').alias('v'))"
    ),
    "when-fexpr-colon": (
        "df.select('rid', F.when(even, F.expr('ts::timestamp_ntz')).otherwise(F.col('d'))"
        ".alias('v'))"
    ),
    "when-fexpr-string": (
        "df.select('rid', F.when(even, F.expr('CAST(s AS TIMESTAMP_NTZ)'))"
        ".otherwise(F.col('d')).alias('v'))"
    ),
    "coalesce-fexpr": f"df.select('rid', F.coalesce(F.when(even, {CAST}), F.col('d')).alias('v'))",
    "array-fexpr": f"df.select('rid', F.array({CAST}, F.col('d')).alias('v'))",
    "struct-when-fexpr": (
        f"df.select('rid', F.when(even, F.struct({CAST}.alias('a')))"
        ".otherwise(F.struct(F.col('d').alias('a'))).alias('v'))"
    ),
    "array-struct-when-fexpr": (
        f"df.select('rid', F.when(even, F.array(F.struct({CAST}.alias('a'))))"
        ".otherwise(F.array(F.struct(F.col('d').alias('a')))).alias('v'))"
    ),
    "greatest-fexpr": f"df.select('rid', F.greatest({CAST}, F.col('d')).alias('v'))",
    "eq-fexpr": f"df.select('rid', ({CAST} == F.col('d')).alias('v'))",
    "union-fexpr": (
        f"df.select('rid', {CAST}.alias('v')).union(df.select('rid', F.col('d').alias('v')))"
    ),
    "when-fexpr-colfree": (
        "df.select('rid', F.when(even, F.expr(\"CAST(TIMESTAMP '2024-03-10 12:30:00' AS "
        "TIMESTAMP_NTZ)\")).otherwise(F.col('d')).alias('v'))"
    ),
    "filter-str-cast": (
        'df.filter("CASE WHEN rid % 2 = 0 THEN CAST(ts AS TIMESTAMP_NTZ) ELSE d END < '
        "TIMESTAMP_NTZ '2024-03-10 13:00:00'\").select('rid')"
    ),
    "when-cast-upper": (
        "df.select('rid', F.when(even, F.col('ts').cast('TIMESTAMP_NTZ'))"
        ".otherwise(F.col('d')).alias('v'))"
    ),
    "col-cast-control": (
        "df.select('rid', F.when(even, F.col('ts').cast('timestamp_ntz'))"
        ".otherwise(F.col('d')).alias('v'))"
    ),
    "selectexpr-control": (
        "df.selectExpr('rid', 'CASE WHEN rid % 2 = 0 THEN CAST(ts AS TIMESTAMP_NTZ) "
        "ELSE d END AS v')"
    ),
    "fexpr-colfree-date": (
        "df.select('rid', F.expr(\"CAST(DATE '2024-03-10' AS TIMESTAMP_NTZ)\").alias('v'))"
    ),
}
VIEW = {
    "view-of-frame": (
        f"df.select('rid', F.when(even, {CAST}).otherwise(F.col('d')).alias('v'))"
        ".createOrReplaceTempView('ntz_frame')",
        "s.sql('SELECT * FROM ntz_frame')",
    ),
}
NULLABLE = {
    "case-ntz-literal-date": (
        "SELECT rid, CASE WHEN rid % 2 = 0 THEN TIMESTAMP_NTZ '2024-03-10 12:30:00' "
        "ELSE DATE '9999-12-31' END AS v FROM ntz_pins"
    ),
    "nvl2-date-ntz": (
        "SELECT rid, nvl2(rid, DATE '9999-12-31', TIMESTAMP_NTZ '2024-03-10 12:30:00') AS v "
        "FROM ntz_pins"
    ),
    "coalesce-date-ntz": (
        "SELECT rid, coalesce(DATE '9999-12-31', TIMESTAMP_NTZ '2024-03-10 12:30:00') AS v "
        "FROM ntz_pins"
    ),
    "eq-date-ntz": (
        "SELECT rid, DATE '9999-12-31' = TIMESTAMP_NTZ '2024-03-10 00:00:00' AS v FROM ntz_pins"
    ),
    "union-date-ntz": (
        "SELECT rid, DATE '9999-12-31' AS v FROM ntz_pins UNION ALL "
        "SELECT rid, TIMESTAMP_NTZ '2024-03-10 12:30:00' FROM ntz_pins"
    ),
}
ANSI_OFF_ONLY = {
    "when-fexpr-gstring": (
        "s.table('ntz_strings').select('rid', F.when(F.col('rid') % 2 == 0, "
        "F.expr('CAST(s AS TIMESTAMP_NTZ)')).otherwise(F.col('d')).alias('v'))"
    ),
}
NTZ_SESSION = {
    "ntzsession-when-fexpr-cast": (
        "df.select('rid', F.when(even, F.expr('CAST(s AS TIMESTAMP)'))"
        ".otherwise(F.col('d')).alias('v'))"
    ),
    "ntzsession-when-fexpr-literal": (
        "df.select('rid', F.when(even, F.expr(\"TIMESTAMP '2024-03-10 12:30:00'\"))"
        ".otherwise(F.col('d')).alias('v'))"
    ),
}
NTZ_BUILT = {
    "ntzbuilt-when-fexpr-cast": NTZ_SESSION["ntzsession-when-fexpr-cast"],
    "ntzbuilt-when-fexpr-literal": NTZ_SESSION["ntzsession-when-fexpr-literal"],
    "ntzbuilt-nullif-fexpr-literal": (
        "df.select('rid', F.nullif(F.expr(\"TIMESTAMP '2024-03-10 12:30:00'\"), F.col('d'))"
        ".alias('v'))"
    ),
    "ntzbuilt-array-append": "s.sql('SELECT rid, array_append(ad, ts) AS v FROM ntz_arrays')",
    "ntzbuilt-array-prepend": "s.sql('SELECT rid, array_prepend(ad, ts) AS v FROM ntz_arrays')",
}


def _seats() -> list[tuple[str, dict]]:
    chosen: list[tuple[str, dict]] = []
    for key, py in FRAME.items():
        chosen.append((key, {"py": py, "setup": SETUP}))
    for key, (make, read) in VIEW.items():
        chosen.append((key, {"py": read, "setup": [*SETUP, make]}))
    for key, sql in NULLABLE.items():
        chosen.append((key, {"sql": sql}))
    for key, py in NTZ_SESSION.items():
        chosen.append((key, {"py": py, "setup": SETUP, "settings": NTZ_TYPE}))
    for key, py in ANSI_OFF_ONLY.items():
        chosen.append((key, {"py": py, "setup": SETUP, "ansi_modes": (False,)}))
    for key, py in NTZ_BUILT.items():
        chosen.append((key, {"py": py, "setup": SETUP, "settings": NTZ_TYPE, "built": NTZ_TYPE}))
    return chosen


def cells() -> list[dict]:
    chosen = []
    for key, seat in _seats():
        modes = seat.pop("ansi_modes", (True, False))
        for ansi in modes:
            for zone in ZONES:
                mode = f"{'on' if ansi else 'off'}.{zone.split('/')[-1]}"
                chosen.append(
                    {
                        **seat,
                        "id": f"fexprntz.{key}.{mode}",
                        "ansi": ansi,
                        "zone": zone,
                        "names": [key.split("-")[0]],
                        "surface": "J1",
                        "seat": "py" if "py" in seat else "sql",
                        "once": ONCE,
                    }
                )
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
