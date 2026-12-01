from __future__ import annotations

import argparse
import calendar
import contextlib
import datetime as dt
import json
import os
import re
import subprocess
import sys
import tempfile
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

HERE = Path(__file__).resolve().parent
FIXTURE = HERE / "lit_naive_datetime_1_spark_oracle.json"
KEPT_FIXTURE = HERE / "lit_naive_datetime_1_kept.json"
RECORDER = "python/repark/tests/timestamps/_record_lit_naive_datetime_1.py"
PROCESS_ZONES: tuple[str, ...] = ("Asia/Tokyo", "America/New_York")
KEPT_FORMS: tuple[str, ...] = ("cdf_explicit", "collect", "collect_roundtrip")
REBASE_ZONE = "Asia/Kolkata"
REBASE_VALUE = dt.datetime(1900, 1, 1)
REBASE_FORMS: tuple[str, ...] = ("eq", "isin", "between", "filter_eq", "filter_append")
UTC = dt.UTC
VALUES: dict[str, dt.datetime] = {
    "naive_whole": dt.datetime(2024, 6, 15, 12, 0, 0),
    "naive_micro": dt.datetime(2024, 6, 15, 12, 0, 0, 123456),
    "naive_pre1970": dt.datetime(1960, 3, 1, 12, 0, 0, 250000),
    "aware_p9": dt.datetime(2024, 6, 15, 12, 0, 0, tzinfo=dt.timezone(dt.timedelta(hours=9))),
    "aware_utc_2300": dt.datetime(2300, 1, 1, 0, 0, 0, tzinfo=UTC),
    "aware_m5_2300": dt.datetime(
        2300, 1, 1, 0, 0, 0, 250000, tzinfo=dt.timezone(-dt.timedelta(hours=5))
    ),
    "aware_utc_9999": dt.datetime(9999, 12, 31, 12, 0, 0, tzinfo=UTC),
}


@contextlib.contextmanager
def process_zone(zone: str) -> Iterator[None]:
    saved = os.environ.get("TZ")
    os.environ["TZ"] = zone
    time.tzset()
    try:
        yield
    finally:
        if saved is None:
            os.environ.pop("TZ", None)
        else:
            os.environ["TZ"] = saved
        time.tzset()


def spark_micros(value: dt.datetime) -> int:
    if value.tzinfo is None:
        seconds = time.mktime(value.timetuple())
    else:
        seconds = calendar.timegm(value.utctimetuple())
    return int(seconds) * 1_000_000 + value.microsecond


def _tag(error: Exception) -> str:
    found = re.search(r"\[([A-Z][A-Z0-9_.]+)\]", str(error))
    return "ERR:" + (found.group(1) if found else type(error).__name__)


def _guard(fn: Callable[[], Any]) -> Any:
    try:
        return fn()
    except Exception as error:
        return _tag(error)


def _ztag(zone: str) -> str:
    return zone.replace("/", "_").lower()


def _one(frame: Any) -> Any:
    return frame.collect()[0][0]


def _row(frame: Any) -> list[Any]:
    return list(frame.collect()[0])


def _value_cells(session: Any, functions: Any, types: Any, value: dt.datetime) -> dict[str, Any]:
    f = functions
    frame = session.range(1).select(
        f.timestamp_micros(f.lit(spark_micros(value))).alias("p"),
        f.lit(None).cast(types.TimestampType()).alias("n"),
    )
    literal = f.lit(value)
    p = f.col("p")
    cells: dict[str, Callable[[], Any]] = {
        "lit": lambda: _row(
            frame.select(f.unix_micros(literal), literal.cast("string"), f.typeof(literal))
        ),
        "eq": lambda: _one(frame.select(p == value)),
        "ne": lambda: _one(frame.select(p != value)),
        "lt": lambda: _one(frame.select(p < value)),
        "ge": lambda: _one(frame.select(p >= value)),
        "isin": lambda: _one(frame.select(p.isin(value))),
        "between": lambda: _one(frame.select(p.between(value, value))),
        "when": lambda: _one(
            frame.select(f.unix_micros(f.when(p.isNotNull(), value).otherwise(f.col("n"))))
        ),
        "coalesce": lambda: _one(frame.select(f.unix_micros(f.coalesce(f.col("n"), f.lit(value))))),
        "filter_eq": lambda: frame.filter(p == f.lit(value)).count(),
        "cdf_explicit": lambda: _one(
            session.createDataFrame([(value,)], "ts timestamp").select(f.unix_micros("ts"))
        ),
        "collect": lambda: repr(_one(frame.select("p"))),
        "collect_roundtrip": lambda: frame.filter(p == f.lit(_one(frame.select("p")))).count(),
    }
    return {form: _guard(fn) for form, fn in cells.items()}


def _write_cells(session: Any, functions: Any, proc: str, sess: str) -> dict[str, Any]:
    f = functions
    found: dict[str, Any] = {}
    session.sql("CREATE NAMESPACE IF NOT EXISTS lnd.w").collect()
    for form in ("append", "insert"):
        table = f"lnd.w.{form}_{_ztag(proc)}_{_ztag(sess)}"
        session.sql(f"CREATE TABLE {table} (id INT, ts TIMESTAMP_LTZ) USING iceberg").collect()
        for index, value in enumerate(VALUES.values()):
            frame = session.range(1).select(
                f.lit(index).cast("int").alias("id"), f.lit(value).alias("ts")
            )
            if form == "append":
                frame.writeTo(table).append()
            else:
                frame.write.insertInto(table)
        rows = session.sql(f"SELECT id, unix_micros(ts) FROM {table} ORDER BY id").collect()
        got = {int(row[0]): row[1] for row in rows}
        for index, label in enumerate(VALUES):
            found[f"{proc}|{sess}|{label}|write_{form}"] = got.get(index, "MISSING")
    return found


def measure_process(
    open_session: Callable[[str], Any], functions: Any, types: Any, proc: str
) -> dict[str, Any]:
    found: dict[str, Any] = {}
    for sess in ("UTC", proc):
        session = open_session(sess)
        for label, value in VALUES.items():
            for form, answer in _value_cells(session, functions, types, value).items():
                found[f"{proc}|{sess}|{label}|{form}"] = answer
        nulls = session.range(1).select(functions.lit(None).cast(types.TimestampType()).alias("n"))
        found[f"{proc}|{sess}|naive_whole|fillna"] = _guard(
            lambda frame=nulls: _row(frame.fillna(VALUES["naive_whole"]))
        )
        found.update(_write_cells(session, functions, proc, sess))
    return found


def _append_read(session: Any, functions: Any, frame: Any, table: str) -> list[list[Any]]:
    f = functions
    frame.select(f.lit(0).cast("int").alias("id"), f.col("p").alias("ts")).writeTo(table).append()
    rows = session.sql(f"SELECT id, unix_micros(ts) FROM {table} ORDER BY id").collect()
    return [[int(row[0]), row[1]] for row in rows]


def _rebase_cells(session: Any, functions: Any, table: str) -> dict[str, Any]:
    f = functions
    value = REBASE_VALUE
    frame = session.range(1).select(f.timestamp_micros(f.lit(spark_micros(value))).alias("p"))
    p = f.col("p")
    kept = frame.filter(p == f.lit(value))
    cells: dict[str, Callable[[], Any]] = {
        "eq": lambda: _one(frame.select(p == value)),
        "isin": lambda: _one(frame.select(p.isin(value))),
        "between": lambda: _one(frame.select(p.between(value, value))),
        "filter_eq": kept.count,
        "filter_append": lambda: _append_read(session, f, kept, table),
    }
    return {form: _guard(fn) for form, fn in cells.items()}


def measure_rebase(open_session: Callable[[str], Any], functions: Any, proc: str) -> dict[str, Any]:
    found: dict[str, Any] = {}
    for sess in ("UTC", proc):
        session = open_session(sess)
        session.sql("CREATE NAMESPACE IF NOT EXISTS lnd.w").collect()
        table = f"lnd.w.rebase_{_ztag(proc)}_{_ztag(sess)}"
        session.sql(f"CREATE TABLE {table} (id INT, ts TIMESTAMP_LTZ) USING iceberg").collect()
        for form, answer in _rebase_cells(session, functions, table).items():
            found[f"{proc}|{sess}|naive_19000101|{form}"] = answer
    return found


def is_kept(key: str) -> bool:
    return key.rsplit("|", 1)[1] in KEPT_FORMS


def _spark_open(warehouse: Path) -> Callable[[str], Any]:
    from pyspark.sql import SparkSession

    jar = Path.home() / ".ivy2/jars/org.apache.iceberg_iceberg-spark-runtime-4.1_2.13-1.11.0.jar"
    session = (
        SparkSession.builder.master("local[1]")
        .appName("record-lit-naive-datetime-1")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.jars", str(jar))
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config("spark.sql.catalog.lnd", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lnd.type", "hadoop")
        .config("spark.sql.catalog.lnd.warehouse", str(warehouse))
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("OFF")

    def open_session(zone: str) -> Any:
        session.conf.set("spark.sql.session.timeZone", zone)
        session.conf.set("spark.sql.ansi.enabled", "true")
        session.conf.set("spark.sql.timestampType", "TIMESTAMP_LTZ")
        return session

    return open_session


def repark_open(warehouse: Path) -> Callable[[str], Any]:
    from repark import ReparkSession
    from repark.spark.session import _reset_active_session_for_tests

    live: dict[str, Any] = {}

    def open_session(zone: str) -> Any:
        if "session" in live:
            live.pop("session").stop()
        _reset_active_session_for_tests()
        live["session"] = (
            ReparkSession.builder.appName("lit-naive-datetime-1")
            .config("spark.sql.catalog.lnd", "org.apache.iceberg.spark.SparkCatalog")
            .config("spark.sql.catalog.lnd.type", "hadoop")
            .config("spark.sql.catalog.lnd.warehouse", str(warehouse))
            .config("spark.sql.session.timeZone", zone)
            .config("spark.sql.ansi.enabled", "true")
            .getOrCreate()
        )
        return live["session"]

    return open_session


def _child(engine: str, proc: str, out: Path) -> None:
    time.tzset()
    with tempfile.TemporaryDirectory(prefix="lnd-record-") as tmp:
        warehouse = Path(tmp) / "wh"
        if engine == "spark":
            from pyspark.sql import functions, types

            opener = _spark_open(warehouse)
        else:
            from repark.spark import functions, types

            opener = repark_open(warehouse)
        if proc == REBASE_ZONE:
            found = measure_rebase(opener, functions, proc)
        else:
            found = measure_process(opener, functions, types, proc)
        version = opener("UTC").version if engine == "spark" else ""
    out.write_text(json.dumps({"version": version, "cells": found}, default=str), encoding="utf-8")


def _record(engine: str) -> dict[str, Any]:
    cells: dict[str, Any] = {}
    version = ""
    with tempfile.TemporaryDirectory(prefix="lnd-parts-") as tmp:
        for proc in (*PROCESS_ZONES, REBASE_ZONE):
            part = Path(tmp) / f"{_ztag(proc)}.json"
            env = dict(os.environ, TZ=proc)
            subprocess.run(
                [sys.executable, __file__, "--child", engine, "--proc", proc, "--out", str(part)],
                check=True,
                env=env,
            )
            loaded = json.loads(part.read_text(encoding="utf-8"))
            version = loaded["version"]
            cells.update(loaded["cells"])
    return {"version": version, "cells": cells}


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--engine", choices=("spark", "repark"), default="spark")
    parser.add_argument("--child", choices=("spark", "repark"))
    parser.add_argument("--proc")
    parser.add_argument("--out", type=Path)
    args = parser.parse_args()
    if args.child:
        _child(args.child, args.proc, args.out)
        return 0
    recorded = _record(args.engine)
    if args.engine == "spark":
        document = {
            "spark": recorded["version"],
            "recorder": RECORDER,
            "process_zones": list(PROCESS_ZONES),
            "rebase_zone": REBASE_ZONE,
            "cells": dict(sorted(recorded["cells"].items())),
        }
        target = FIXTURE
    else:
        document = {
            "recorder": f"{RECORDER} --engine repark",
            "kept_forms": list(KEPT_FORMS),
            "cells": {
                key: value for key, value in sorted(recorded["cells"].items()) if is_kept(key)
            },
        }
        target = KEPT_FIXTURE
    target.write_text(json.dumps(document, indent=1) + "\n", encoding="utf-8")
    print(f"wrote {len(document['cells'])} cells to {target.name}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
