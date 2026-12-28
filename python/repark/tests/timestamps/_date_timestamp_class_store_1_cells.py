from __future__ import annotations

import datetime as dt
import re
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

WRITE_ZONE = "America/New_York"
READ_ZONES = ("America/New_York", "UTC")
CATALOG = "ice"
MS_ROWS = (
    (1, (2024, 3, 10, 1, 59, 59), (2024, 3, 10)),
    (2, (2024, 3, 10, 3, 0, 0), (2024, 11, 3)),
    (7, (2024, 11, 3, 1, 0, 0), (1900, 1, 1)),
    (8, (2024, 3, 10, 2, 30, 0), (1969, 12, 31)),
    (11, None, None),
    (12, (2024, 10, 6, 0, 0, 0), (2024, 4, 7)),
    (13, (2024, 4, 7, 0, 0, 0), (1970, 1, 1)),
    (15, (2024, 11, 3, 1, 59, 0), (2024, 3, 10)),
    (16, (2024, 11, 3, 1, 1, 0), (2024, 11, 3)),
)
GAP_ROWS = (
    (1, "2024-03-10 02:30:00", (2024, 3, 10)),
    (2, "2024-11-03 01:30:00", (2024, 11, 3)),
    (3, "2018-11-04 00:30:00", (2018, 11, 4)),
    (4, "1970-01-01 00:00:00", (1970, 1, 1)),
    (5, None, None),
    (6, "2000-02-29 23:59:59.999999", (2000, 2, 29)),
)
TYPES = {
    "b1sql": "TIMESTAMP_NTZ",
    "b1df": "TIMESTAMP_NTZ",
    "b4cast": "TIMESTAMP_NTZ",
    "b4array": "ARRAY<TIMESTAMP_NTZ>",
    "o1ms": "TIMESTAMP",
    "o1s": "TIMESTAMP",
}
PATHS = {
    "b1sql": ("ins", "app", "ctas"),
    "b1df": ("ins", "app", "ctas"),
    "b4cast": ("create", "sat", "ctas", "ins", "mrg", "app"),
    "b4array": ("create", "sat", "ctas", "ins", "mrg", "app"),
    "o1ms": ("ins", "app", "ctas"),
    "o1s": ("ins", "app", "ctas"),
}
CLASS = re.compile(r"\[([A-Z][A-Z0-9_]+(?:\.[A-Z0-9_]+)*)\]")
SCALE = {"s": 1_000_000, "ms": 1_000, "us": 1}


def tables() -> list[str]:
    return [f"{key}_{path}" for key, paths in PATHS.items() for path in paths]


def seed(session: Any, folder: Path) -> tuple[Any, Any]:
    folder.mkdir(parents=True)
    walls = [None if wall is None else dt.datetime(*wall) for _, wall, _ in MS_ROWS]
    pq.write_table(
        pa.table(
            {
                "id": pa.array([rid for rid, _, _ in MS_ROWS], pa.int32()),
                "ntz_ms": pa.array(walls, pa.timestamp("ms")),
                "ntz_s": pa.array(walls, pa.timestamp("s")),
                "d": pa.array([None if d is None else dt.date(*d) for _, _, d in MS_ROWS]),
            }
        ),
        folder / "ms.parquet",
    )
    pq.write_table(
        pa.table(
            {
                "id": pa.array([rid for rid, _, _ in GAP_ROWS], pa.int32()),
                "s": pa.array([text for _, text, _ in GAP_ROWS], pa.string()),
                "d": pa.array([None if d is None else dt.date(*d) for _, _, d in GAP_ROWS]),
            }
        ),
        folder / "gap.parquet",
    )
    return session.read.parquet(str(folder / "ms.parquet")), session.read.parquet(
        str(folder / "gap.parquet")
    )


def frames(session: Any, functions: Any, folder: Path) -> dict[str, Any]:
    millis, gaps = seed(session, folder)
    millis.createOrReplaceTempView("class_store_ms")
    even = functions.col("id") % 2 == 0
    cast = functions.expr("CAST(s AS TIMESTAMP_NTZ)")
    return {
        "b1sql": session.sql(
            "SELECT id, CASE WHEN id % 2 = 0 THEN ntz_ms ELSE d END AS v FROM class_store_ms"
        ),
        "b1df": millis.select(
            "id",
            functions.when(even, functions.col("ntz_ms")).otherwise(functions.col("d")).alias("v"),
        ),
        "b4cast": gaps.select("id", cast.alias("v")),
        "b4array": gaps.select("id", functions.array(cast, functions.col("d")).alias("v")),
        "o1ms": session.sql("SELECT id, CAST(ntz_ms AS TIMESTAMP) AS v FROM class_store_ms"),
        "o1s": session.sql("SELECT id, CAST(ntz_s AS TIMESTAMP) AS v FROM class_store_ms"),
    }


def _through_view(session: Any, frame: Any, statement: str) -> None:
    frame.createOrReplaceTempView("class_store_frame")
    session.sql(statement).collect()


def _write(session: Any, frame: Any, table: str, path: str) -> None:
    select = "SELECT * FROM class_store_frame"
    if path == "create":
        frame.writeTo(table).using("iceberg").create()
    elif path == "sat":
        frame.write.format("iceberg").saveAsTable(table)
    elif path == "ctas":
        _through_view(session, frame, f"CREATE TABLE {table} USING iceberg AS {select}")
    elif path == "ins":
        _through_view(session, frame, f"INSERT INTO {table} {select}")
    elif path == "mrg":
        _through_view(
            session,
            frame,
            f"MERGE INTO {table} g USING class_store_frame x ON g.id = x.id "
            "WHEN MATCHED THEN UPDATE SET v = x.v WHEN NOT MATCHED THEN INSERT *",
        )
    else:
        frame.writeTo(table).append()


def error_class(error: BaseException) -> str:
    found = CLASS.search(str(error))
    return found.group(1) if found else type(error).__name__


def write_all(session: Any, functions: Any, folder: Path) -> dict[str, str]:
    session.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.ns").collect()
    outcomes = {}
    for key, frame in frames(session, functions, folder).items():
        for path in PATHS[key]:
            table = f"{CATALOG}.ns.{key}_{path}"
            try:
                if path in ("ins", "mrg", "app"):
                    session.sql(
                        f"CREATE TABLE {table} (id INT, v {TYPES[key]}) USING iceberg"
                    ).collect()
                _write(session, frame, table, path)
                outcomes[f"{key}_{path}"] = "stored"
            except Exception as error:
                outcomes[f"{key}_{path}"] = error_class(error)
    return outcomes


def micros(column: Any) -> list:
    array = column.combine_chunks() if isinstance(column, pa.ChunkedArray) else column
    nulls = array.is_null().to_pylist()
    if pa.types.is_list(array.type):
        values = micros(array.values)
        offsets = array.offsets.to_pylist()
        return [
            None if nulls[row] else values[offsets[row] : offsets[row + 1]]
            for row in range(len(array))
        ]
    if pa.types.is_timestamp(array.type):
        ticks = array.cast(pa.int64()).to_pylist()
        if array.type.unit == "ns":
            return [None if tick is None else tick // 1_000 for tick in ticks]
        return [None if tick is None else tick * SCALE[array.type.unit] for tick in ticks]
    return array.to_pylist()


def read_all(session: Any) -> dict[str, dict[str, Any]]:
    found: dict[str, dict[str, Any]] = {}
    for zone in READ_ZONES:
        session.conf.set("spark.sql.session.timeZone", zone)
        for name in tables():
            table = f"{CATALOG}.ns.{name}"
            try:
                frame = session.table(table)
                kind = frame.schema["v"].dataType.simpleString()
                raw = micros(frame.orderBy("id").select("v").toArrow().column(0))
                text = session.sql(f"SELECT CAST(v AS STRING) AS x FROM {table} ORDER BY id")
                found[f"{zone}/{name}"] = {
                    "type": kind,
                    "raw": raw,
                    "text": [row[0] for row in text.collect()],
                }
            except Exception as error:
                found[f"{zone}/{name}"] = {"refused": error_class(error)}
    session.conf.set("spark.sql.session.timeZone", WRITE_ZONE)
    return found


def files_of(warehouse: Path) -> dict[str, list]:
    found = {}
    for name in tables():
        parts = sorted((warehouse / "ns" / name / "data").rglob("*.parquet"))
        rows = []
        for part in parts:
            table = pq.read_table(part)
            rows.extend(zip(table.column("id").to_pylist(), micros(table.column("v")), strict=True))
        found[name] = sorted([list(row) for row in rows], key=lambda row: row[0])
    return found
