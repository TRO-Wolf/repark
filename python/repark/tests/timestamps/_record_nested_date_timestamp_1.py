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

ORACLE_FILE = Path(__file__).with_name("nested_date_timestamp_1_spark_oracle.jsonl.gz")
ZONES = ("UTC", "America/New_York")
ROWS = (
    (1, (2024, 1, 2, 3, 4, 5), (2024, 1, 2)),
    (2, (2024, 6, 1, 0, 0, 0), (9999, 12, 31)),
    (3, (1900, 1, 1, 0, 0, 0), (1, 1, 1)),
    (4, (2262, 4, 11, 0, 0, 0), (2262, 4, 12)),
    (5, (1677, 9, 22, 0, 0, 0), (1677, 9, 21)),
    (6, None, None),
    (7, (2024, 11, 3, 1, 30, 0), (2024, 11, 3)),
    (8, (2024, 3, 10, 2, 30, 0), (2024, 3, 10)),
)


def _seed() -> str:
    rids = [rid for rid, _, _ in ROWS]
    zoned = [None if wall is None else f"dt.datetime{wall!r}" for _, wall, _ in ROWS]
    days = [None if day is None else f"dt.date{day!r}" for _, _, day in ROWS]
    stamps = (
        "["
        + ",".join("None" if v is None else f"{v}.replace(tzinfo=dt.timezone.utc)" for v in zoned)
        + "]"
    )
    walls = "[" + ",".join("None" if v is None else v for v in zoned) + "]"
    dates = "[" + ",".join("None" if v is None else v for v in days) + "]"
    return (
        f"pa.table({{'rid':pa.array({rids!r},pa.int32()),"
        f"'ts':pa.array({stamps},pa.timestamp('us',tz='UTC')),"
        f"'tz':pa.array({walls},pa.timestamp('us')),"
        f"'d':pa.array({dates},pa.date32())}})"
    )


ONCE = [f"fixture({_seed()}).createOrReplaceTempView('audit_nested')"]
WRAPS = {
    "array": "array({x})",
    "struct": "named_struct('a', {x})",
    "map": "map('k', {x})",
    "array-of-struct": "array(named_struct('a', rid, 'b', {x}))",
    "struct-of-array": "named_struct('a', array({x}))",
}
ORDERED = {name: text for name, text in WRAPS.items() if name != "map"}
COMPARED = {name: text for name, text in ORDERED.items() if name != "struct-of-array"}
INNER = {"element": "{x}", "struct": "named_struct('a', {x})"}
VALUE_FORMS = {
    "case": ("CASE WHEN rid % 2 = 0 THEN {L} ELSE {R} END", WRAPS),
    "case-date-first": ("CASE WHEN rid % 2 = 0 THEN {R} ELSE {L} END", WRAPS),
    "if": ("if(rid % 2 = 0, {L}, {R})", WRAPS),
    "coalesce": ("coalesce(CASE WHEN rid % 2 = 0 THEN {L} END, {R})", WRAPS),
    "nvl": ("nvl(CASE WHEN rid % 2 = 0 THEN {L} END, {R})", WRAPS),
    "nvl2": ("nvl2(CASE WHEN rid % 2 = 0 THEN 1 END, {L}, {R})", WRAPS),
    "nullif": ("nullif({R}, {L})", COMPARED),
    "greatest": ("greatest({L}, {R})", ORDERED),
    "least": ("least({R}, {L})", ORDERED),
    "array-of": ("array({L}, {R})", WRAPS),
    "map-values": ("map('t', {L}, 'd', {R})", ORDERED),
}
ARRAY_FORMS = {
    "concat": "concat(array({L}), array({R}))",
    "array_union": "array_union(array({L}), array({R}))",
    "array_intersect": "array_intersect(array({L}), array({R}))",
    "array_except": "array_except(array({R}), array({L}))",
    "arrays_overlap": "arrays_overlap(array({L}), array({R}))",
    "array_contains": "array_contains(array({L}), {R})",
    "array_position": "array_position(array({L}), {R})",
    "array_append": "array_append(array({L}), {R})",
    "array_prepend": "array_prepend(array({L}), {R})",
    "array_insert": "array_insert(array({L}), 1, {R})",
    "map_concat": "map_concat(map('t', {L}), map('d', {R}))",
}
COMPARE_FORMS = {
    "eq": "{R} = {L}",
    "null-safe-eq": "{R} <=> {L}",
    "lt": "{R} < {L}",
    "in": "{R} IN ({L})",
    "between": "{R} BETWEEN {L} AND {L}",
}
PLAN_FORMS = {
    "union-all": "SELECT rid, {L} AS v FROM audit_nested WHERE rid % 2 = 0 "
    "UNION ALL SELECT rid, {R} FROM audit_nested WHERE rid % 2 = 1",
    "union": "SELECT rid, {L} AS v FROM audit_nested WHERE rid % 2 = 0 "
    "UNION SELECT rid, {R} FROM audit_nested WHERE rid % 2 = 1",
    "except": "SELECT rid, {R} AS v FROM audit_nested EXCEPT SELECT rid, {L} FROM audit_nested",
    "intersect": "SELECT rid, {R} AS v FROM audit_nested "
    "INTERSECT SELECT rid, {L} FROM audit_nested",
    "in-subquery": "SELECT rid, rid AS v FROM audit_nested "
    "WHERE {R} IN (SELECT {L} FROM audit_nested)",
    "join": "SELECT a.rid, b.rid AS v FROM audit_nested a JOIN audit_nested b ON {RA} = {LB}",
}
PLAN_WRAPS = {name: WRAPS[name] for name in ("array", "struct")}
FRAME_WRAPS = {
    "array": "F.array(F.col('{x}'))",
    "struct": "F.struct(F.col('{x}').alias('a'))",
    "map": "F.create_map(F.lit('k'), F.col('{x}'))",
}
FRAME_FORMS = {
    "when": "df.select('rid', F.when(F.col('rid') % 2 == 0, {L}).otherwise({R}).alias('v'))",
    "coalesce": "df.select('rid', F.coalesce(F.when(F.col('rid') % 2 == 0, {L}), {R}).alias('v'))",
    "array": "df.select('rid', F.array({L}, {R}).alias('v'))",
    "union": "df.where('rid % 2 = 0').select('rid', {L}.alias('v'))"
    ".union(df.where('rid % 2 = 1').select('rid', {R}.alias('v')))",
}


def _forms() -> list[tuple[str, dict]]:
    chosen: list[tuple[str, dict]] = []
    for family, column in (("timestamp", "ts"), ("timestamp_ntz", "tz")):
        for name, (form, wraps) in VALUE_FORMS.items():
            for wrap, text in wraps.items():
                sql = form.format(L=text.format(x=column), R=text.format(x="d"))
                chosen.append(
                    (
                        f"{name}.{wrap}.{family}",
                        {"sql": f"SELECT rid, {sql} AS v FROM audit_nested"},
                    )
                )
        for name, form in ARRAY_FORMS.items():
            for wrap, text in INNER.items():
                sql = form.format(L=text.format(x=column), R=text.format(x="d"))
                chosen.append(
                    (
                        f"{name}.{wrap}.{family}",
                        {"sql": f"SELECT rid, {sql} AS v FROM audit_nested"},
                    )
                )
        for name, form in COMPARE_FORMS.items():
            for wrap, text in PLAN_WRAPS.items():
                sql = form.format(L=text.format(x=column), R=text.format(x="d"))
                chosen.append(
                    (
                        f"{name}.{wrap}.{family}",
                        {"sql": f"SELECT rid, {sql} AS v FROM audit_nested"},
                    )
                )
        for name, form in PLAN_FORMS.items():
            for wrap, text in PLAN_WRAPS.items():
                sql = form.format(
                    L=text.format(x=column),
                    R=text.format(x="d"),
                    RA=text.format(x="a.d"),
                    LB=text.format(x=f"b.{column}"),
                )
                chosen.append((f"{name}.{wrap}.{family}", {"sql": sql}))
        for wrap, text in PLAN_WRAPS.items():
            literal = (
                "TIMESTAMP '2024-01-02 03:04:05'"
                if column == "ts"
                else "TIMESTAMP_NTZ '2024-01-02 03:04:05'"
            )
            rows = ", ".join(
                f"({index}, {text.format(x=value)})"
                for index, value in enumerate(
                    (literal, "DATE '9999-12-31'", "DATE '2024-01-02'", "CAST(NULL AS DATE)")
                )
            )
            chosen.append(
                (f"values.{wrap}.{family}", {"sql": f"SELECT * FROM VALUES {rows} AS t(rid, v)"})
            )
        for name, form in FRAME_FORMS.items():
            for wrap, text in FRAME_WRAPS.items():
                py = form.format(L=text.format(x=column), R=text.format(x="d"))
                chosen.append(
                    (
                        f"frame-{name}.{wrap}.{family}",
                        {"py": py, "setup": ["df = s.table('audit_nested')"]},
                    )
                )
    return chosen


def cells() -> list[dict]:
    chosen = []
    for key, seat in _forms():
        for ansi in (True, False):
            for zone in ZONES:
                mode = f"{'on' if ansi else 'off'}.{zone.split('/')[-1]}"
                chosen.append(
                    {
                        **seat,
                        "id": f"nesteddate.{key}.{mode}",
                        "ansi": ansi,
                        "zone": zone,
                        "names": [key.split(".")[0]],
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
