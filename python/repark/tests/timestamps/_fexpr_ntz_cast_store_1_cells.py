from __future__ import annotations

import datetime as dt
import re
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

WRITE_ZONE = "America/New_York"
READ_ZONES = ("America/New_York", "UTC")
CATALOG = "ice"
ROWS = (
    (1, (2024, 3, 10, 16, 30, 0, 0), (2024, 3, 10)),
    (2, (2024, 11, 3, 11, 30, 0, 0), (2024, 11, 3)),
    (3, (2018, 11, 4, 3, 30, 0, 0), (2018, 11, 4)),
    (4, (1970, 1, 1, 0, 0, 0, 0), (1970, 1, 1)),
    (5, None, None),
    (6, (2000, 3, 1, 4, 59, 59, 999999), (2000, 2, 29)),
)
SPARK_TYPES = {"a": "TIMESTAMP_NTZ", "b": "TIMESTAMP_NTZ", "c": "ARRAY<TIMESTAMP_NTZ>"}
PATHS = ("create", "sat", "ctas", "ins", "mrg", "app")
CLASS = re.compile(r"\[([A-Z][A-Z0-9_]+(?:\.[A-Z0-9_]+)*)\]")
SCALE = {"s": 1_000_000, "ms": 1_000, "us": 1}


def seed(session: Any, folder: Path) -> Any:
    instants = [None if wall is None else dt.datetime(*wall, tzinfo=dt.UTC) for _, wall, _ in ROWS]
    table = pa.table(
        {
            "id": pa.array([rid for rid, _, _ in ROWS], pa.int32()),
            "ts": pa.array(instants, pa.timestamp("us", tz="UTC")),
            "d": pa.array([None if day is None else dt.date(*day) for _, _, day in ROWS]),
        }
    )
    folder.mkdir(parents=True)
    pq.write_table(table, folder / "part-0.parquet")
    return session.read.parquet(str(folder))


def frames(source: Any, functions: Any) -> dict[str, Any]:
    even = functions.col("id") % 2 == 0
    cast = functions.expr("CAST(ts AS TIMESTAMP_NTZ)")
    return {
        "a": source.select("id", cast.alias("v")),
        "b": source.select(
            "id", functions.when(even, cast).otherwise(functions.col("d")).alias("v")
        ),
        "c": source.select("id", functions.array(cast, functions.col("d")).alias("v")),
    }


def _through_view(session: Any, frame: Any, statement: str) -> None:
    frame.createOrReplaceTempView("ntz_store_frame")
    session.sql(statement).collect()


def _steps(session: Any, frame: Any, table: str, spark_type: str) -> dict[str, Callable]:
    select = "SELECT * FROM ntz_store_frame"
    merge = (
        f"MERGE INTO {table} g USING ntz_store_frame x ON g.id = x.id "
        "WHEN MATCHED THEN UPDATE SET v = x.v WHEN NOT MATCHED THEN INSERT *"
    )
    return {
        "create": lambda: frame.writeTo(table).using("iceberg").create(),
        "sat": lambda: frame.write.format("iceberg").saveAsTable(table),
        "ctas": lambda: _through_view(
            session, frame, f"CREATE TABLE {table} USING iceberg AS {select}"
        ),
        "ins": lambda: _through_view(session, frame, f"INSERT INTO {table} {select}"),
        "mrg": lambda: _through_view(session, frame, merge),
        "app": lambda: frame.writeTo(table).append(),
        "target": lambda: session.sql(
            f"CREATE TABLE {table} (id INT, v {spark_type}) USING iceberg"
        ).collect(),
    }


def error_class(error: BaseException) -> str:
    found = CLASS.search(str(error))
    return found.group(1) if found else type(error).__name__


def write_all(session: Any, functions: Any, folder: Path) -> dict[str, str]:
    session.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.ns").collect()
    outcomes = {}
    for key, frame in frames(seed(session, folder), functions).items():
        for path in PATHS:
            table = f"{CATALOG}.ns.{key}_{path}"
            steps = _steps(session, frame, table, SPARK_TYPES[key])
            try:
                if path in ("ins", "mrg", "app"):
                    steps["target"]()
                steps[path]()
                outcomes[f"{key}_{path}"] = "stored"
            except Exception as error:
                outcomes[f"{key}_{path}"] = error_class(error)
    return outcomes


def _micros(column: Any) -> list:
    array = column.combine_chunks() if isinstance(column, pa.ChunkedArray) else column
    nulls = array.is_null().to_pylist()
    if pa.types.is_list(array.type):
        values = _micros(array.values)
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
        for key in SPARK_TYPES:
            for path in PATHS:
                table = f"{CATALOG}.ns.{key}_{path}"
                try:
                    frame = session.table(table)
                    kind = frame.schema["v"].dataType.simpleString()
                    raw = _micros(frame.orderBy("id").select("v").toArrow().column(0))
                    text = session.sql(f"SELECT CAST(v AS STRING) AS x FROM {table} ORDER BY id")
                    found[f"{zone}/{key}_{path}"] = {
                        "type": kind,
                        "raw": raw,
                        "text": [row[0] for row in text.collect()],
                    }
                except Exception as error:
                    found[f"{zone}/{key}_{path}"] = {"refused": error_class(error)}
    session.conf.set("spark.sql.session.timeZone", WRITE_ZONE)
    return found
