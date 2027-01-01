from __future__ import annotations

import json
import os
import re
import sys
import tempfile
from pathlib import Path
from typing import Any

ORACLE_PATH: Path = Path(__file__).with_name("ntz_string_wall_1_spark_oracle.json")
NY = "America/New_York"
KINDS = ("def", "rt", "blt")
STRINGS: list[str | None] = [
    "2024-03-10 02:30:00",
    "2024-11-03 01:30:00",
    "2024-03-10 02:30:00 America/New_York",
    "2024-03-10T02:30",
    " 2024-03-10 02:30:00",
    None,
]
ROADS: dict[str, str] = {
    "sql": "sql",
    "select_expr": "se",
    "column_cast": "col",
    "view": "view",
    "to_timestamp_ntz": "tontz",
    "try_cast": "trycast",
    "values": "vals",
}
MIXES: dict[str, str] = {
    "values_type": (
        "SELECT id, v FROM VALUES (0, CAST('2024-06-01 12:00:00' AS TIMESTAMP_LTZ)), "
        "(1, CAST('2024-03-10 02:30:00' AS TIMESTAMP_NTZ)) AS t(id, v)"
    ),
    "ltz_cast": "SELECT rid AS id, CAST(s AS TIMESTAMP_LTZ) AS v FROM strs",
    "case": "SELECT id, CASE WHEN id >= 0 THEN n ELSE l END AS v FROM m",
    "coalesce": "SELECT id, coalesce(n, l) AS v FROM m",
    "union_all": "SELECT id, n AS v FROM m UNION ALL SELECT id + 10 AS id, l AS v FROM m",
    "in_list": "SELECT id, n IN (l, to_timestamp_ltz('2024-01-01 00:00:00')) AS v FROM m",
    "array": "SELECT id, array(n, l)[0] AS v FROM m",
    "join_key": "SELECT a.id AS id, a.n AS v FROM m a JOIN m b ON a.n = b.l",
    "date_case": "SELECT id, CASE WHEN id >= 0 THEN DATE '2024-03-10' ELSE l END AS v FROM m",
    "string_compare": "SELECT id, l = '2024-03-10 03:30:00' AS v FROM m",
}
MIX_ROWS = (
    "SELECT * FROM VALUES "
    "(0, TIMESTAMP_NTZ '2024-03-10 02:30:00', to_timestamp_ltz('2024-03-10 03:30:00')), "
    "(1, TIMESTAMP_NTZ '2024-11-03 01:30:00', to_timestamp_ltz('2024-06-01 12:00:00')), "
    "(2, CAST(NULL AS TIMESTAMP_NTZ), CAST(NULL AS TIMESTAMP_LTZ)) "
    "AS t(id, n, l)"
)
STORES = (
    "insert_values",
    "insert_select",
    "ctas",
    "write_to",
    "save_as_table",
    "merge",
    "partition",
)
TARGETS = ("TIMESTAMP_NTZ", "TIMESTAMP")
CLASS = re.compile(r"\[([A-Z][A-Z0-9_]+(?:\.[A-Z0-9_]+)*)\]")


def _cells() -> dict[str, dict[str, Any]]:
    cells: dict[str, dict[str, Any]] = {}
    for kind in KINDS:
        for road in ROADS:
            for ansi in ("false", "true"):
                cells[f"road_{road}_{kind}_ansi_{ansi}"] = {
                    "group": "road",
                    "road": road,
                    "session": kind,
                    "zone": NY,
                    "ansi": ansi,
                }
        cells[f"literal_epoch_{kind}"] = {
            "group": "literal",
            "session": kind,
            "zone": NY,
            "ansi": "false",
        }
        for mix in MIXES:
            cells[f"mix_{mix}_{kind}"] = {
                "group": "mix",
                "mix": mix,
                "session": kind,
                "zone": NY,
                "ansi": "false",
            }
        for store in STORES:
            for target in TARGETS:
                if target == "TIMESTAMP" and (kind == "rt" or store == "partition"):
                    continue
                cells[f"store_{store}_{target.lower()}_{kind}"] = {
                    "group": "store",
                    "store": store,
                    "target": target,
                    "session": kind,
                    "zone": NY,
                    "ansi": "false",
                }
    return cells


CELLS: dict[str, dict[str, Any]] = _cells()


def _sql_text(text: str) -> str:
    return "'" + text.replace("\\", "\\\\").replace("'", "\\'") + "'"


def _seed(session: Any, work: Path) -> Any:
    import pyarrow as pa
    import pyarrow.parquet as pq

    folder = work / "strs"
    folder.mkdir(parents=True, exist_ok=True)
    rids = pa.array(range(1, len(STRINGS) + 1), pa.int32())
    pq.write_table(
        pa.table({"rid": rids, "s": pa.array(STRINGS, pa.string())}), folder / "0.parquet"
    )
    frame = session.read.parquet(str(folder))
    frame.createOrReplaceTempView("strs")
    return frame


def _road_frame(session: Any, functions: Any, road: str, work: Path) -> Any:
    frame = _seed(session, work)
    if road == "sql":
        return session.sql("SELECT rid, CAST(s AS TIMESTAMP_NTZ) AS v FROM strs")
    if road == "select_expr":
        return frame.selectExpr("rid", "CAST(s AS TIMESTAMP_NTZ) AS v")
    if road == "column_cast":
        return frame.select("rid", functions.col("s").cast("timestamp_ntz").alias("v"))
    if road == "view":
        session.sql(
            "CREATE OR REPLACE TEMP VIEW sv AS SELECT rid, CAST(s AS TIMESTAMP_NTZ) AS v FROM strs"
        )
        return session.table("sv")
    if road == "to_timestamp_ntz":
        return session.sql("SELECT rid, to_timestamp_ntz(s) AS v FROM strs")
    if road == "try_cast":
        return session.sql("SELECT rid, TRY_CAST(s AS TIMESTAMP_NTZ) AS v FROM strs")
    cells = ", ".join(
        f"({rid}, CAST({'NULL' if text is None else _sql_text(text)} AS TIMESTAMP_NTZ))"
        for rid, text in enumerate(STRINGS, start=1)
    )
    return session.sql(f"SELECT rid, v FROM VALUES {cells} AS t(rid, v)")


def _shown(frame: Any, key: str) -> list[Any]:
    columns = [key, "CAST(v AS STRING) AS s"]
    if frame.schema["v"].dataType.simpleString() == "timestamp":
        columns.append("unix_micros(v) AS u")
    return [list(row) for row in frame.selectExpr(*columns).orderBy(key).collect()]


def _answer(frame: Any, key: str) -> list[Any]:
    field = frame.schema["v"]
    return [field.dataType.simpleString(), bool(field.nullable), _shown(frame, key)]


def _stored(session: Any, cell: dict[str, Any], work: Path) -> list[Any]:
    store, target, table = cell["store"], cell["target"], "sc.ns.t"
    _seed(session, work)
    session.sql("CREATE NAMESPACE IF NOT EXISTS sc.ns")
    session.sql(f"DROP TABLE IF EXISTS {table}")
    source = "SELECT rid AS id, CAST(s AS TIMESTAMP_NTZ) AS v FROM strs"
    if target == "TIMESTAMP":
        source = "SELECT rid AS id, CAST(CAST(s AS TIMESTAMP_NTZ) AS TIMESTAMP) AS v FROM strs"
    if store == "ctas":
        session.sql(f"CREATE TABLE {table} USING iceberg AS {source}")
    elif store == "partition":
        session.sql(f"CREATE TABLE {table} (id INT, v {target}) USING iceberg PARTITIONED BY (v)")
        for rid, text in enumerate(STRINGS, start=1):
            if text is not None:
                session.sql(f"INSERT INTO {table} PARTITION (v = {_sql_text(text)}) VALUES ({rid})")
    else:
        session.sql(f"CREATE TABLE {table} (id INT, v {target}) USING iceberg")
        if store == "insert_values":
            values = ", ".join(
                f"({rid}, CAST({'NULL' if text is None else _sql_text(text)} AS TIMESTAMP_NTZ))"
                for rid, text in enumerate(STRINGS, start=1)
            )
            session.sql(f"INSERT INTO {table} VALUES {values}")
        elif store == "insert_select":
            session.sql(f"INSERT INTO {table} {source}")
        elif store == "write_to":
            session.sql(source).writeTo(table).append()
        elif store == "save_as_table":
            session.sql(source).write.format("iceberg").mode("append").saveAsTable(table)
        else:
            session.sql(
                f"MERGE INTO {table} t USING ({source}) x ON t.id = x.id "
                "WHEN NOT MATCHED THEN INSERT (id, v) VALUES (x.id, x.v)"
            )
    stored = session.table(table)
    return [stored.schema["v"].dataType.simpleString(), _shown(stored, "id")]


def measure(session: Any, functions: Any, cell: dict[str, Any], work: Path) -> list[Any]:
    try:
        group = cell["group"]
        if group == "road":
            return _answer(_road_frame(session, functions, cell["road"], work), "rid")
        if group == "literal":
            frame = session.sql("SELECT 1 AS id, TIMESTAMP_NTZ '1970-01-01 00:00:00' AS v")
            return _answer(frame, "id")
        if group == "mix":
            _seed(session, work)
            session.sql(f"CREATE OR REPLACE TEMP VIEW m AS {MIX_ROWS}")
            return _answer(session.sql(MIXES[cell["mix"]]), "id")
        return _stored(session, cell, work)
    except Exception as error:
        found = CLASS.search(str(error))
        return ["refused", found.group(1) if found else type(error).__name__]


def _spark(kind: str, warehouse: str) -> Any:
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.master("local[1]")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.memory", "2g")
        .config("spark.jars", os.environ["SPARK_ICEBERG_JAR"])
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config("spark.sql.catalog.sc", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.sc.type", "hadoop")
        .config("spark.sql.catalog.sc.warehouse", warehouse)
    )
    if kind == "blt":
        builder = builder.config("spark.sql.timestampType", "TIMESTAMP_NTZ")
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    if kind == "rt":
        spark.conf.set("spark.sql.timestampType", "TIMESTAMP_NTZ")
    return spark


def main() -> int:
    from pyspark.sql import functions

    kind = sys.argv[sys.argv.index("--kind") + 1]
    stored = json.loads(ORACLE_PATH.read_text(encoding="utf-8")) if ORACLE_PATH.exists() else {}
    with tempfile.TemporaryDirectory() as warehouse:
        spark = _spark(kind, warehouse)
        found: dict[str, Any] = {}
        for name, cell in CELLS.items():
            if cell["session"] != kind:
                continue
            spark.conf.set("spark.sql.session.timeZone", cell["zone"])
            spark.conf.set("spark.sql.ansi.enabled", cell["ansi"])
            work = Path(warehouse) / "work" / name
            found[name] = {**cell, "spark": measure(spark, functions, cell, work)}
        version = spark.version
        spark.stop()
    if "--rewrite" in sys.argv:
        cells = {**stored.get("cells", {}), **found}
        recorded = {"spark_version": version, "cells": dict(sorted(cells.items()))}
        ORACLE_PATH.write_text(json.dumps(recorded, indent=1, sort_keys=True) + "\n", "utf-8")
        return 0
    drift = [n for n in found if stored["cells"].get(n, {}).get("spark") != found[n]["spark"]]
    print(json.dumps({"kind": kind, "drift": drift, "cells": len(found)}))
    return 1 if drift else 0


if __name__ == "__main__":
    raise SystemExit(main())
