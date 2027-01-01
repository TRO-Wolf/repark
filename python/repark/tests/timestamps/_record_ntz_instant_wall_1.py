from __future__ import annotations

import datetime
import json
import os
import re
import sys
import tempfile
import time
from pathlib import Path
from typing import Any

ORACLE_PATH: Path = Path(__file__).with_name("ntz_instant_wall_1_spark_oracle.json")
UTC = "UTC"
NY = "America/New_York"
LH = "Australia/Lord_Howe"
KINDS = ("def", "blt")
INSTANTS: list[datetime.datetime | None] = [
    datetime.datetime(2024, 3, 10, 6, 59, 59),
    datetime.datetime(2024, 3, 10, 7, 0, 0),
    datetime.datetime(2024, 11, 3, 5, 30, 0),
    datetime.datetime(2024, 11, 3, 6, 30, 0),
    datetime.datetime(2024, 10, 5, 15, 30, 0),
    datetime.datetime(2024, 4, 6, 14, 45, 0),
    datetime.datetime(2024, 4, 6, 15, 15, 0),
    datetime.datetime(2024, 6, 1, 16, 0, 0, 123456),
    None,
]
WALLS: list[str | None] = [
    "2024-03-10 02:30:00",
    "2024-11-03 01:30:00",
    "2024-10-06 02:15:00",
    "2024-04-07 01:45:00",
    "2024-06-01 12:00:00",
    "2024-03-10 01:59:59",
    "2024-11-03 01:00:00",
    "2024-04-07 02:00:00",
    None,
]
SHAPES: dict[str, str] = {
    "w02_view": "SELECT id, coalesce(w, l) AS v FROM v1",
    "w04_join": "SELECT a.id, coalesce(a.w, b.l) AS v FROM v1 a JOIN src b ON a.id = b.id",
    "w05_union": (
        "SELECT id, coalesce(w, l) AS v FROM "
        "(SELECT id, w, l FROM v1 UNION ALL SELECT id + 100 AS id, w, l FROM v1 WHERE id = 1)"
    ),
    "w06_cached_frame": "",
    "w07_struct_field": (
        "SELECT id, coalesce(st.w, l) AS v FROM "
        "(SELECT id, named_struct('w', CAST(l AS TIMESTAMP)) AS st, l FROM src)"
    ),
    "w08_compare_through_view": "SELECT id, w = l AS eq, w < l AS lt FROM v1",
    "w09_case": "SELECT id, CASE WHEN id > 3 THEN w ELSE l END AS v FROM v1",
    "w10_union_typing": (
        "SELECT id, v FROM (SELECT id, w AS v FROM v1 UNION ALL SELECT id + 100 AS id, l FROM src)"
    ),
    "w11_limit_subquery": (
        "SELECT id, coalesce(w, l) AS v FROM (SELECT id, w, l FROM v1 ORDER BY id LIMIT 10)"
    ),
    "w15_window_subquery": (
        "SELECT id, coalesce(w, l) AS v FROM "
        "(SELECT id, w, l, row_number() OVER (ORDER BY id) AS r FROM v1)"
    ),
    "w16_view_over_cache": "SELECT id, coalesce(w, l) AS v FROM v3",
    "w17_join_on_wall": (
        "SELECT a.id, a.w = b.l AS eq FROM (SELECT id, CAST(l AS TIMESTAMP) AS w FROM src) a "
        "JOIN src b ON a.w = b.l"
    ),
}
PRODUCERS: dict[str, str] = {
    "cast_timestamp": "SELECT id, CAST(l AS TIMESTAMP) AS v FROM src",
    "double_colon": "SELECT id, l::timestamp AS v FROM src",
    "try_cast_timestamp": "SELECT id, TRY_CAST(l AS TIMESTAMP) AS v FROM src",
    "cast_ntz": "SELECT id, CAST(l AS TIMESTAMP_NTZ) AS v FROM src",
    "to_timestamp_ntz": "SELECT id, to_timestamp_ntz(l) AS v FROM src",
    "literal": (
        "SELECT id, CAST(TIMESTAMP_LTZ '2024-11-03 06:30:00 UTC' AS TIMESTAMP) AS v FROM src "
        "WHERE id = 1"
    ),
    "round_trip": "SELECT id, CAST(CAST(l AS TIMESTAMP) AS TIMESTAMP_LTZ) AS v FROM src",
    "subtract": "SELECT id, l - CAST(l AS TIMESTAMP) AS v FROM src",
    "column_cast": "",
    "column_try_cast": "",
    "select_expr": "",
    "naive_literal": "",
    "naive_literal_cast": "",
    "naive_literal_ntz": "",
    "in_subquery": "SELECT id, v FROM (SELECT id, n AS v FROM src) WHERE v IN (SELECT l FROM src)",
}
STORES = ("insert_values", "insert_select", "ctas", "write_to", "merge")
TARGETS = ("TIMESTAMP_NTZ", "TIMESTAMP")
NAMES: dict[str, tuple[str, ...]] = {
    "n11": ("CAST(n AS TIMESTAMP_LTZ)", "CAST(s AS TIMESTAMP)", "CAST(d AS TIMESTAMP_LTZ)"),
    "n14": ("CAST(l AS TIMESTAMP_LTZ)", "TRY_CAST(s AS TIMESTAMP_LTZ)"),
    "a15": ("id", "CAST(n AS TIMESTAMP_LTZ)", "CAST(s AS TIMESTAMP) AS b"),
}
GROUPED: dict[str, str] = {
    "b06_distinct": "SELECT DISTINCT CAST(dbl AS TIMESTAMP_LTZ) AS k FROM sc.ns.t",
    "b09_intersect_all": (
        "SELECT CAST(dbl AS TIMESTAMP_LTZ) AS k FROM sc.ns.t INTERSECT ALL "
        "SELECT CAST(dbl AS TIMESTAMP_LTZ) FROM sc.ns.t"
    ),
    "b25_union": (
        "SELECT CAST(dbl AS TIMESTAMP_LTZ) AS k FROM sc.ns.t UNION "
        "SELECT CAST(dbl AS TIMESTAMP_LTZ) FROM sc.ns.t"
    ),
    "v02_group_by_view": "SELECT b, count(*) AS c FROM vb GROUP BY b",
    "b08_intersect_all_wall": (
        "SELECT CAST(l AS TIMESTAMP) AS k FROM sc.ns.t INTERSECT ALL "
        "SELECT CAST(l AS TIMESTAMP) FROM sc.ns.t"
    ),
    "b26_group_by_wall": (
        "SELECT k, count(*) AS c FROM (SELECT CAST(l AS TIMESTAMP) AS k FROM sc.ns.t) GROUP BY k"
    ),
}
CLASS = re.compile(r"\[([A-Z][A-Z0-9_]+(?:\.[A-Z0-9_]+)*)\]")


def _cells() -> dict[str, dict[str, Any]]:
    cells: dict[str, dict[str, Any]] = {}
    for zone in (NY, LH):
        tag = zone.split("/")[1].lower()
        for shape in SHAPES:
            for ansi in ("false", "true"):
                cells[f"wall_{shape}_{tag}_ansi_{ansi}"] = {
                    "group": "wall",
                    "shape": shape,
                    "session": "blt",
                    "zone": zone,
                    "ansi": ansi,
                }
            cells[f"stored_{shape}_{tag}"] = {
                "group": "stored",
                "shape": shape,
                "session": "blt",
                "zone": zone,
                "ansi": "false",
            }
        for name in NAMES:
            cells[f"names_{name}_{tag}"] = {
                "group": "names",
                "name": name,
                "session": "blt",
                "zone": zone,
                "ansi": "false",
            }
        for name in GROUPED:
            cells[f"grouped_{name}_{tag}"] = {
                "group": "grouped",
                "name": name,
                "session": "blt",
                "zone": zone,
                "ansi": "false",
            }
    for kind in KINDS:
        for zone in (UTC, NY, LH):
            tag = zone.split("/")[-1].lower()
            for producer in PRODUCERS:
                cells[f"producer_{producer}_{kind}_{tag}"] = {
                    "group": "producer",
                    "producer": producer,
                    "session": kind,
                    "zone": zone,
                    "ansi": "false",
                }
            for store in STORES:
                for target in TARGETS:
                    cells[f"store_{store}_{target.lower()}_{kind}_{tag}"] = {
                        "group": "store",
                        "store": store,
                        "target": target,
                        "session": kind,
                        "zone": zone,
                        "ansi": "false",
                    }
    return cells


CELLS: dict[str, dict[str, Any]] = _cells()


def _seed(session: Any, work: Path) -> Any:
    import pyarrow as pa
    import pyarrow.parquet as pq

    folder = work / "src"
    folder.mkdir(parents=True, exist_ok=True)
    rows = len(INSTANTS)
    dates = [None if wall is None else datetime.date.fromisoformat(wall[:10]) for wall in WALLS]
    naive = [None if wall is None else datetime.datetime.fromisoformat(wall) for wall in WALLS]
    table = pa.table(
        {
            "id": pa.array(range(1, rows + 1), pa.int32()),
            "l": pa.array(INSTANTS, pa.timestamp("us", tz="UTC")),
            "n": pa.array(naive, pa.timestamp("us")),
            "s": pa.array(WALLS, pa.string()),
            "d": pa.array(dates, pa.date32()),
            "dbl": pa.array([1.5 + index * 86400.25 for index in range(rows)], pa.float64()),
        }
    )
    pq.write_table(table, folder / "0.parquet")
    frame = session.read.parquet(str(folder))
    frame.createOrReplaceTempView("src")
    session.sql("CREATE NAMESPACE IF NOT EXISTS sc.ns")
    for name in ("t", "w", "u"):
        session.sql(f"DROP TABLE IF EXISTS sc.ns.{name}")
    session.sql("CREATE TABLE sc.ns.t USING iceberg AS SELECT * FROM src")
    session.sql(
        "CREATE OR REPLACE TEMP VIEW v1 AS SELECT id, CAST(l AS TIMESTAMP) AS w, l FROM sc.ns.t"
    )
    session.sql(
        "CREATE OR REPLACE TEMP VIEW vb AS SELECT id, CAST(dbl AS TIMESTAMP_LTZ) AS b FROM sc.ns.t"
    )
    cached = session.sql("SELECT id, CAST(l AS TIMESTAMP) AS w, l FROM sc.ns.t").cache()
    cached.count()
    cached.createOrReplaceTempView("v3")
    return frame


def _plain(value: Any) -> Any:
    if isinstance(value, datetime.timedelta):
        return (value.days * 86_400 + value.seconds) * 1_000_000 + value.microseconds
    if isinstance(value, (datetime.date, datetime.datetime)):
        return value.isoformat()
    return value


def _shown(frame: Any) -> list[Any]:
    columns: list[str] = []
    for field in frame.schema.fields:
        name = f"`{field.name}`"
        kind = field.dataType.simpleString()
        if kind in ("timestamp", "timestamp_ntz"):
            columns.append(f"CAST({name} AS STRING)")
            if kind == "timestamp":
                columns.append(f"unix_micros({name})")
        else:
            columns.append(name)
    rows = [[_plain(value) for value in row] for row in frame.selectExpr(*columns).collect()]
    return sorted(rows, key=lambda row: [(value is None, str(value)) for value in row])


def _answer(frame: Any) -> list[Any]:
    kinds = [field.dataType.simpleString() for field in frame.schema.fields]
    return [kinds, _shown(frame)]


def _shape_frame(session: Any, functions: Any, shape: str) -> Any:
    if shape == "w06_cached_frame":
        cached = session.table("v3")
        return cached.select("id", functions.coalesce(cached.w, cached.l).alias("v"))
    return session.sql(SHAPES[shape])


def _producer_frame(session: Any, functions: Any, producer: str, frame: Any) -> Any:
    naive = datetime.datetime(2024, 3, 10, 2, 30, 0)
    if producer == "column_cast":
        return frame.select("id", functions.col("l").cast("timestamp").alias("v"))
    if producer == "column_try_cast":
        return frame.select("id", functions.col("l").try_cast("timestamp").alias("v"))
    if producer == "select_expr":
        return frame.selectExpr("id", "CAST(l AS TIMESTAMP) AS v")
    if producer == "naive_literal":
        return frame.where("id = 1").select("id", functions.lit(naive).alias("v"))
    if producer == "naive_literal_cast":
        return frame.where("id = 1").select("id", functions.lit(naive).cast("timestamp").alias("v"))
    if producer == "naive_literal_ntz":
        literal = functions.lit(naive).cast("timestamp_ntz")
        return frame.where("id = 1").select("id", literal.alias("v"))
    return session.sql(PRODUCERS[producer])


def _stored_table(session: Any, query: str, table: str) -> list[Any]:
    session.sql(f"CREATE TABLE {table} USING iceberg AS {query}")
    return _answer(session.table(table))


def _store(session: Any, cell: dict[str, Any]) -> list[Any]:
    store, target, table = cell["store"], cell["target"], "sc.ns.u"
    source = "SELECT id, l AS v FROM src"
    if store == "ctas":
        session.sql(
            f"CREATE TABLE {table} USING iceberg AS SELECT id, CAST(l AS {target}) AS v FROM src"
        )
        return _answer(session.table(table))
    session.sql(f"CREATE TABLE {table} (id INT, v {target}) USING iceberg")
    if store == "insert_values":
        values = ", ".join(
            f"({index}, TIMESTAMP_LTZ '{instant} UTC')"
            for index, instant in enumerate(INSTANTS, start=1)
            if instant is not None
        )
        session.sql(f"INSERT INTO {table} VALUES {values}")
    elif store == "insert_select":
        session.sql(f"INSERT INTO {table} {source}")
    elif store == "write_to":
        session.sql(source).writeTo(table).append()
    else:
        session.sql(
            f"MERGE INTO {table} t USING ({source}) x ON t.id = x.id "
            "WHEN NOT MATCHED THEN INSERT (id, v) VALUES (x.id, x.v)"
        )
    return _answer(session.table(table))


def _grouped(session: Any, name: str) -> list[Any]:
    frame = session.sql(GROUPED[name])
    kinds = [field.dataType.simpleString() for field in frame.schema.fields]
    return [frame.columns, kinds, len(frame.collect())]


def _names(frame: Any, name: str) -> list[Any]:
    projected = frame.selectExpr(*NAMES[name])
    picked = projected.select(projected.columns[1])
    return [projected.columns, picked.columns, len(picked.collect())]


def measure(session: Any, functions: Any, cell: dict[str, Any], work: Path) -> list[Any]:
    try:
        frame = _seed(session, work)
        group = cell["group"]
        if group == "wall":
            return _answer(_shape_frame(session, functions, cell["shape"]))
        if group == "stored":
            shaped = _shape_frame(session, functions, cell["shape"])
            shaped.createOrReplaceTempView("shaped")
            return _stored_table(session, "SELECT * FROM shaped", "sc.ns.w")
        if group == "producer":
            return _answer(_producer_frame(session, functions, cell["producer"], frame))
        if group == "names":
            return _names(frame, cell["name"])
        if group == "grouped":
            return _grouped(session, cell["name"])
        return _store(session, cell)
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
    return spark


def main() -> int:
    from pyspark.sql import functions

    kind = sys.argv[sys.argv.index("--kind") + 1]
    os.environ["TZ"] = "UTC"
    time.tzset()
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
            spark.catalog.clearCache()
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
