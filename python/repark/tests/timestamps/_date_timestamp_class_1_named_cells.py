from __future__ import annotations

import datetime as dt
import json
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
from _date_timestamp_class_1_cells import CLASS_NEAR, NTZ_TYPE, _measured, _texts
from _date_timestamp_class_store_1_cells import error_class

from repark_parity.scoreboard.classify import NULLABILITY_KEYS, strip_nullability
from repark_parity.scoreboard.encoding import encode_line
from repark_parity.scoreboard.engine import execute, start

ORACLE_FILE = Path(__file__).with_name("date_timestamp_class_1_named_spark_oracle.jsonl.gz")
NAMED_FILE = Path(__file__).with_name("date_timestamp_class_1_named_differences.json")
SUFFIX = {"rt": "ntz-rt", "blt": "built"}
MAP_PY = (
    "df.select('rid', (F.create_map(F.lit('k'), F.to_timestamp(F.col('s')), F.lit('j'), "
    "F.col('d'))).alias('v'))"
)

RESTORED: tuple[tuple[str, str, str, dict], ...] = (
    (
        "c-d-ts-setop-all-ntz-rt",
        "c.d.ts.intersectall.sql.rt.off.Kolkata",
        "z",
        {"sql": "SELECT CAST(d AS TIMESTAMP) AS v FROM z INTERSECT ALL SELECT d AS v FROM z"},
    ),
    (
        "c-dlit-ts-setop-all-ntz-rt",
        "c.dlit.ts.exceptall.sql.rt.off.Kolkata",
        "z",
        {
            "sql": (
                "SELECT CAST(DATE '2024-03-10' AS TIMESTAMP) AS v FROM z EXCEPT ALL SELECT d "
                "AS v FROM z"
            )
        },
    ),
    (
        "c-naive-ms-ts-setop-all-ntz-rt",
        "c.ntz_ms.ts.exceptall.sql.rt.off.Kolkata",
        "z",
        {"sql": "SELECT CAST(ntz_ms AS TIMESTAMP) AS v FROM z EXCEPT ALL SELECT d AS v FROM z"},
    ),
    (
        "c-naive-s-ts-setop-all-ntz-rt",
        "c.ntz_s.ts.exceptall.sql.rt.off.Kolkata",
        "zs",
        {"sql": "SELECT CAST(ntz_s AS TIMESTAMP) AS v FROM zs EXCEPT ALL SELECT d AS v FROM zs"},
    ),
    (
        "c-naive-us-ts-setop-all-ntz-rt",
        "c.ntz_us.ts.exceptall.sql.rt.off.Kolkata",
        "z",
        {"sql": "SELECT CAST(ntz_us AS TIMESTAMP) AS v FROM z EXCEPT ALL SELECT d AS v FROM z"},
    ),
    (
        "c-ntzlit-ts-setop-all-ntz-rt",
        "c.ntzlit.ts.exceptall.sql.rt.off.Kolkata",
        "z",
        {
            "sql": (
                "SELECT CAST(TIMESTAMP_NTZ '2024-03-10 02:30:00' AS TIMESTAMP) AS v FROM z "
                "EXCEPT ALL SELECT d AS v FROM z"
            )
        },
    ),
    (
        "c-s-ntz-setop-all-built",
        "c.s.ntz.exceptall.sql.blt.off.New_York",
        "z",
        {"sql": "SELECT CAST(s AS TIMESTAMP_NTZ) AS v FROM z EXCEPT ALL SELECT d AS v FROM z"},
    ),
    (
        "c-s-ts-setop-all-ntz-rt",
        "c.s.ts.exceptall.sql.rt.off.Kolkata",
        "z",
        {"sql": "SELECT CAST(s AS TIMESTAMP) AS v FROM z EXCEPT ALL SELECT d AS v FROM z"},
    ),
    (
        "c-slit-ntz-setop-all-built",
        "c.slit.ntz.exceptall.sql.blt.off.New_York",
        "z",
        {
            "sql": (
                "SELECT CAST('2024-03-10 02:30:00' AS TIMESTAMP_NTZ) AS v FROM z EXCEPT ALL "
                "SELECT d AS v FROM z"
            )
        },
    ),
    (
        "c-slit-ts-setop-all-ntz-rt",
        "c.slit.ts.exceptall.sql.rt.off.Kolkata",
        "z",
        {
            "sql": (
                "SELECT CAST('2024-03-10 02:30:00' AS TIMESTAMP) AS v FROM z EXCEPT ALL SELECT "
                "d AS v FROM z"
            )
        },
    ),
    (
        "c-tslit-ntz-setop-all-ntz-rt",
        "c.tslit.ntz.exceptall.sql.rt.off.New_York",
        "z",
        {
            "sql": (
                "SELECT CAST(TIMESTAMP '2024-03-10 02:30:00' AS TIMESTAMP_NTZ) AS v FROM z "
                "EXCEPT ALL SELECT d AS v FROM z"
            )
        },
    ),
    (
        "c-tslit-ts-setop-all-ntz-rt",
        "c.tslit.ts.exceptall.sql.rt.off.Kolkata",
        "z",
        {
            "sql": (
                "SELECT CAST(TIMESTAMP '2024-03-10 02:30:00' AS TIMESTAMP) AS v FROM z EXCEPT "
                "ALL SELECT d AS v FROM z"
            )
        },
    ),
    (
        "c-zoned-ms-utc-ts-setop-all-built",
        "c.ts_ms.ts.exceptall.sql.blt.off.Kolkata",
        "z",
        {"sql": "SELECT CAST(ts_ms AS TIMESTAMP) AS v FROM z EXCEPT ALL SELECT d AS v FROM z"},
    ),
    (
        "c-zoned-ms-utc-ts-setop-all-ntz-rt",
        "c.ts_ms.ts.exceptall.sql.rt.off.Kolkata",
        "z",
        {"sql": "SELECT CAST(ts_ms AS TIMESTAMP) AS v FROM z EXCEPT ALL SELECT d AS v FROM z"},
    ),
    (
        "c-zoned-s-utc-ts-setop-all-built",
        "c.ts_s.ts.exceptall.sql.blt.off.Kolkata",
        "zs",
        {"sql": "SELECT CAST(ts_s AS TIMESTAMP) AS v FROM zs EXCEPT ALL SELECT d AS v FROM zs"},
    ),
    (
        "c-zoned-s-utc-ts-setop-all-ntz-rt",
        "c.ts_s.ts.exceptall.sql.rt.off.Kolkata",
        "zs",
        {"sql": "SELECT CAST(ts_s AS TIMESTAMP) AS v FROM zs EXCEPT ALL SELECT d AS v FROM zs"},
    ),
    (
        "c-zoned-us-ny-ts-setop-all-built",
        "c.ts_ny.ts.exceptall.sql.blt.off.Kolkata",
        "z",
        {"sql": "SELECT CAST(ts_ny AS TIMESTAMP) AS v FROM z EXCEPT ALL SELECT d AS v FROM z"},
    ),
    (
        "c-zoned-us-ny-ts-setop-all-ntz-rt",
        "c.ts_ny.ts.exceptall.sql.rt.off.Kolkata",
        "z",
        {"sql": "SELECT CAST(ts_ny AS TIMESTAMP) AS v FROM z EXCEPT ALL SELECT d AS v FROM z"},
    ),
    (
        "c-zoned-us-utc-ts-setop-all-built",
        "c.ts_us.ts.exceptall.sql.blt.off.Kolkata",
        "z",
        {"sql": "SELECT CAST(ts_us AS TIMESTAMP) AS v FROM z EXCEPT ALL SELECT d AS v FROM z"},
    ),
    (
        "c-zoned-us-utc-ts-setop-all-ntz-rt",
        "c.ts_us.ts.exceptall.sql.rt.off.Kolkata",
        "z",
        {"sql": "SELECT CAST(ts_us AS TIMESTAMP) AS v FROM z EXCEPT ALL SELECT d AS v FROM z"},
    ),
    (
        "w-to-timestamp-ntz-far-container-built",
        "w.f_tntz.dfar.array.sql.blt.on.New_York",
        "z",
        {"sql": "SELECT rid, array(to_timestamp_ntz(s), dfar) AS v FROM z"},
    ),
    (
        "w-to-timestamp-ntz-far-union-all-built",
        "w.f_tntz.dfar.s_unionall.sql.blt.on.New_York",
        "z",
        {
            "sql": (
                "SELECT rid, to_timestamp_ntz(s) AS v FROM z UNION ALL SELECT rid, dfar AS v FROM z"
            )
        },
    ),
    (
        "w-to-timestamp-ntz-far-value-built",
        "w.f_tntz.dfar.coalesce.sql.blt.on.New_York",
        "z",
        {"sql": "SELECT rid, coalesce(to_timestamp_ntz(s), dfar) AS v FROM z"},
    ),
    (
        "w-to-timestamp-ntz-near-container-built",
        "w.f_tntz.d.concat.sql.blt.off.New_York",
        "z",
        {"sql": "SELECT rid, concat(array(to_timestamp_ntz(s)), array(d)) AS v FROM z"},
    ),
    (
        "w-to-timestamp-ntz-near-setop-all-built",
        "w.f_tntz.d.s_exceptall.sql.blt.off.New_York",
        "z",
        {"sql": "SELECT to_timestamp_ntz(s) AS v FROM z EXCEPT ALL SELECT d AS v FROM z"},
    ),
    (
        "w-session-typed-to-timestamp-far-container-built",
        "w.f_tltz.dfar.struct.sql.blt.off.Kolkata",
        "z",
        {
            "sql": (
                "SELECT rid, CASE WHEN rid % 2 = 0 THEN named_struct('a', to_timestamp(s)) "
                "ELSE named_struct('a', dfar) END AS v FROM z"
            )
        },
    ),
    (
        "w-session-typed-to-timestamp-far-container-ntz-rt",
        "w.f_tltz.dfar.struct.sql.rt.off.Kolkata",
        "z",
        {
            "sql": (
                "SELECT rid, CASE WHEN rid % 2 = 0 THEN named_struct('a', to_timestamp(s)) "
                "ELSE named_struct('a', dfar) END AS v FROM z"
            )
        },
    ),
    (
        "w-session-typed-to-timestamp-near-setop-all-built",
        "w.f_tltz.d.s_exceptall.sql.blt.off.Kolkata",
        "z",
        {"sql": "SELECT to_timestamp(s) AS v FROM z EXCEPT ALL SELECT d AS v FROM z"},
    ),
    (
        "w-session-typed-to-timestamp-near-setop-all-ntz-rt",
        "w.f_tltz.d.s_exceptall.sql.rt.off.Kolkata",
        "z",
        {"sql": "SELECT to_timestamp(s) AS v FROM z EXCEPT ALL SELECT d AS v FROM z"},
    ),
)

GROUPS: tuple[tuple[str, str, str, dict, tuple, tuple], ...] = (
    (
        "w-session-typed-to-timestamp-near-container",
        "w.f_tltz.d.map.col",
        "z",
        {"py": MAP_PY, "setup": ("df = s.table('z')",)},
        ("rt", "blt"),
        ("UTC", "Kolkata"),
    ),
    *(
        (
            f"c-naive-{unit}-ts-alone-{door}",
            f"c.ntz_{unit}.ts.alone.{door}",
            view,
            seat,
            ("rt",),
            ("New_York", "Kolkata", "St_Johns"),
        )
        for unit, view in (("ms", "z"), ("s", "zs"))
        for door, seat in (
            ("sql", {"sql": f"SELECT rid, CAST(ntz_{unit} AS TIMESTAMP) AS v FROM {view}"}),
            (
                "se",
                {
                    "py": f"df.selectExpr('rid', 'CAST(ntz_{unit} AS TIMESTAMP) AS v')",
                    "setup": (f"df = s.table('{view}')",),
                },
            ),
            (
                "col",
                {
                    "py": f"df.select('rid', (F.col('ntz_{unit}').cast('timestamp')).alias('v'))",
                    "setup": (f"df = s.table('{view}')",),
                },
            ),
        )
    ),
)
CAUSE_OF = {
    "c-zoned-ms-utc-ts-setop-all-built": "O4",
    "c-zoned-s-utc-ts-setop-all-built": "O4",
    "c-zoned-us-ny-ts-setop-all-built": "O4",
    "c-zoned-us-utc-ts-setop-all-built": "O4",
    "c-s-ntz-setop-all-built": "O5",
    "c-slit-ntz-setop-all-built": "O5",
    "w-to-timestamp-ntz-far-container-built": "O5",
    "w-to-timestamp-ntz-far-union-all-built": "O5",
    "w-to-timestamp-ntz-far-value-built": "O5",
    "w-to-timestamp-ntz-near-container-built": "O5",
    "w-to-timestamp-ntz-near-setop-all-built": "O5",
}
CATALOG = "ice"
APPEND_KINDS = {"def": None, "rt": None, "blt": NTZ_TYPE}
APPEND_ZONES = ("America/New_York", "Asia/Kolkata")
READ_ZONES = ("America/New_York", "UTC")
APPEND_TYPE = "MAP<STRING, TIMESTAMP_NTZ>"
SCALE = {"s": 1_000_000, "ms": 1_000, "us": 1}


def named_cells() -> list[dict]:
    chosen = list(RESTORED)
    for family, grid, view, seat, sessions, zones in GROUPS:
        for session in sessions:
            for ansi in ("on", "off"):
                for zone in zones:
                    key = f"{family}-{SUFFIX[session]}"
                    chosen.append((key, f"{grid}.{session}.{ansi}.{zone}", view, seat))
    return _measured("fam", tuple(chosen))


def cause_of(cell_id: str) -> str:
    return CAUSE_OF.get(cell_id.split(".")[1].removeprefix("fam-"), "O2")


def answers_of(rows: list[dict], built: dict | None, work: Path) -> dict[str, dict]:
    from repark import ReparkSession
    from repark.spark.session import _reset_active_session_for_tests

    _reset_active_session_for_tests()
    builder = (
        ReparkSession.builder.appName("spark-door-audit")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.ansi.enabled", "true")
    )
    for key, value in (built or {}).items():
        builder = builder.config(key, value)
    builder.getOrCreate()
    work.mkdir(parents=True, exist_ok=True)
    session, env, _ = start("repark", work)
    found = {}
    for index, row in enumerate(rows):
        cell = row["cell"]
        if cell.get("built") != built:
            continue
        measured = execute(cell, env, work / str(index))
        found[cell["id"]] = json.loads(encode_line({"id": cell["id"], **measured}))
    session.stop()
    return found


def _nulls(kind: Any) -> Any:
    if isinstance(kind, list):
        return [_nulls(item) for item in kind]
    if isinstance(kind, dict):
        return {
            key: _nulls(item)
            for key, item in kind.items()
            if key in NULLABILITY_KEYS or (key != "metadata" and isinstance(item, dict | list))
        }
    return kind


def answer_parts(answer: dict, texts: bool) -> dict[str, Any]:
    if answer["outcome"] != "answered":
        keys = ("outcome", "error_class", "python_error")
        return {key: answer.get(key) for key in keys}
    fields = answer["schema"]["fields"]
    found: dict[str, Any] = {"outcome": "answered"}
    for field in fields:
        found[f"type.{field['name']}"] = strip_nullability(field["type"])
        found[f"nullable.{field['name']}"] = _nulls(field)
    width = len(fields)
    rows = [row if texts else row[:width] for row in answer["value"]]
    keys = [encode_line(row[0]) for row in rows]
    if fields[0]["name"] == "rid" and len(set(keys)) == len(keys):
        for row in rows:
            found[f"raw.{row[0]}"] = row[1:width]
            if texts:
                found[f"text.{row[0]}"] = row[width:]
    else:
        found["rows"] = sorted(rows, key=encode_line)
    return found


def compared_parts(spark: dict, head: dict) -> tuple[dict[str, Any], dict[str, Any]]:
    texts = (
        spark.get("rendered_columns") == head.get("rendered_columns")
        and bool(spark.get("rendered_columns"))
        and spark.get("observation") == head.get("observation")
    )
    return answer_parts(spark, texts), answer_parts(head, texts)


def causes_of(cell_id: str, keys: list[str]) -> list[str]:
    nulls = ["nullability"] if any(key.startswith("nullable.") for key in keys) else []
    texts = {key.removeprefix("text.") for key in keys if key.startswith("text.")}
    raws = {key.removeprefix("raw.") for key in keys if key.startswith("raw.")}
    return [cause_of(cell_id), *nulls, *(["render"] if texts - raws else [])]


def named_problems(cell_id: str, spark: dict, head: dict, entry: dict | None) -> list[str]:
    today = entry["today"] if entry else {}
    carried = entry["spark"] if entry else {}
    found = []
    if set(carried) != set(today):
        found.append(
            f"{cell_id}: the file names {sorted(today)} today, {sorted(carried)} for Spark"
        )
    for key in sorted(set(spark) | set(head) | set(today)):
        mine, theirs = head.get(key), spark.get(key)
        if key not in today:
            if mine != theirs:
                found.append(f"{cell_id}: {key} leaves Spark's {theirs!r} for {mine!r}")
        elif theirs != carried[key]:
            found.append(
                f"{cell_id}: Spark's {key} is {theirs!r}, the file carries {carried[key]!r}"
            )
        elif mine == theirs:
            found.append(
                f"{cell_id}: {key} now answers as Spark, so this named difference has closed; "
                "move the cell to the Spark side"
            )
        elif mine != today[key]:
            found.append(f"{cell_id}: {key} moved from today's {today[key]!r} to {mine!r}")
    return found


def append_name(kind: str, zone: str, ansi: str) -> str:
    return f"a_{kind}_{zone.split('/')[-1].lower()}_{'on' if ansi == 'true' else 'off'}"


def append_all(session: Any, functions: Any, kinds: tuple, folder: Path) -> dict[str, str]:
    folder.mkdir(parents=True, exist_ok=True)
    days = [None if day is None else dt.date(*day) for day in CLASS_NEAR]
    seed = {
        "rid": pa.array(list(range(1, len(days) + 1)), pa.int32()),
        "s": pa.array(_texts(), pa.string()),
        "d": pa.array(days, pa.date32()),
    }
    pq.write_table(pa.table(seed), folder / "z.parquet")
    session.read.parquet(str(folder / "z.parquet")).createOrReplaceTempView("named_z")
    session.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.ns").collect()
    outcomes = {}
    for kind in kinds:
        if kind == "rt":
            session.conf.set("spark.sql.timestampType", "TIMESTAMP_NTZ")
        for zone in APPEND_ZONES:
            for ansi in ("true", "false"):
                session.conf.set("spark.sql.session.timeZone", zone)
                session.conf.set("spark.sql.ansi.enabled", ansi)
                name = append_name(kind, zone, ansi)
                table = f"{CATALOG}.ns.{name}"
                pair = (functions.to_timestamp(functions.col("s")), functions.col("d"))
                value = functions.create_map(
                    functions.lit("k"), pair[0], functions.lit("j"), pair[1]
                )
                try:
                    session.sql(
                        f"CREATE TABLE {table} (rid INT, v {APPEND_TYPE}) USING iceberg"
                    ).collect()
                    session.table("named_z").select("rid", value.alias("v")).writeTo(table).append()
                    outcomes[name] = "stored"
                except Exception as error:
                    outcomes[name] = error_class(error)
    return outcomes


def ticks(array: Any) -> list:
    if isinstance(array, pa.ChunkedArray):
        array = array.combine_chunks()
    nulls = array.is_null().to_pylist()
    if pa.types.is_map(array.type):
        keys, items, offsets = array.keys.to_pylist(), ticks(array.items), array.offsets.to_pylist()
        return [
            None
            if nulls[row]
            else [[keys[at], items[at]] for at in range(offsets[row], offsets[row + 1])]
            for row in range(len(array))
        ]
    if pa.types.is_timestamp(array.type):
        raw = array.cast(pa.int64()).to_pylist()
        if array.type.unit == "ns":
            return [None if tick is None else tick // 1_000 for tick in raw]
        return [None if tick is None else tick * SCALE[array.type.unit] for tick in raw]
    return array.to_pylist()


def read_appends(session: Any, names: list[str]) -> dict[str, dict]:
    found: dict[str, dict] = {}
    for zone in READ_ZONES:
        session.conf.set("spark.sql.session.timeZone", zone)
        for name in names:
            table = f"{CATALOG}.ns.{name}"
            frame = session.table(table).orderBy("rid")
            text = session.sql(f"SELECT CAST(v AS STRING) AS x FROM {table} ORDER BY rid")
            found.setdefault(name, {})[zone] = {
                "type": frame.schema["v"].dataType.simpleString(),
                "raw": ticks(frame.select("v").toArrow().column(0)),
                "text": [row[0] for row in text.collect()],
            }
    return found
