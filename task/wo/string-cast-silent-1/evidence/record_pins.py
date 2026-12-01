import json
import os
import re
import shutil
import sys

engine, out_path, wh = sys.argv[1], sys.argv[2], sys.argv[3]
shutil.rmtree(wh, ignore_errors=True)
os.makedirs(wh, exist_ok=True)
SOURCE = "ice.ns.src"
SOURCES = {"column": "s", "expression": "concat(s, '')"}
TYPES = ["FLOAT", "DOUBLE"]
DOORS = ["insert_select", "insert_into", "write_to_append", "save_as_table_append"]

if engine == "spark":
    from pyspark.sql import SparkSession
    s = (SparkSession.builder.master("local[2]").config("spark.ui.enabled", "false")
         .config("spark.jars", os.environ["SPARK_ICEBERG_JAR"])
         .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
         .config("spark.sql.catalog.ice", "org.apache.iceberg.spark.SparkCatalog")
         .config("spark.sql.catalog.ice.type", "hadoop").config("spark.sql.catalog.ice.warehouse", wh).getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
else:
    from repark import ReparkSession
    import repark._native as nat
    print("native", nat.__file__)
    s = ReparkSession.builder.getOrCreate()
    s.register_memory_catalog("ice", wh)

s.sql("CREATE NAMESPACE IF NOT EXISTS ice.ns").collect()
s.sql(f"CREATE TABLE {SOURCE} (id INT, s STRING) USING iceberg").collect()
s.sql(f"INSERT INTO {SOURCE} VALUES (2, '2.5')").collect()
counter = [0]


def target(dtype):
    counter[0] += 1
    name = f"ice.ns.t{counter[0]}"
    s.sql(f"CREATE TABLE {name} (id INT, d {dtype}) USING iceberg").collect()
    s.sql(f"INSERT INTO {name} VALUES (0, CAST(0 AS {dtype}))").collect()
    return name


def rows(name):
    return [[r[0], r[1]] for r in s.sql(f"SELECT id, CAST(d AS STRING) FROM {name} ORDER BY id").collect()]


def frame(source):
    return s.sql(f"SELECT id, {source} AS d FROM {SOURCE}")


def door(kind, name, source):
    if kind == "insert_select":
        s.sql(f"INSERT INTO {name} SELECT id, {source} FROM {SOURCE}").collect()
    elif kind == "insert_into":
        frame(source).write.insertInto(name)
    elif kind == "write_to_append":
        frame(source).writeTo(name).append()
    else:
        frame(source).write.mode("append").saveAsTable(name)


def cls(e):
    t = str(e)
    m = re.search(r"\[([A-Z][A-Z0-9_]+(?:\.[A-Z0-9_]+)*)\]", t)
    if m:
        return m.group(1)
    if "INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST" in t:
        return "INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST"
    return type(e).__name__ + ":" + t.splitlines()[0][:120]


def cell(fn, dtype):
    name = target(dtype)
    try:
        fn(name)
        status = "ok"
    except Exception as e:
        status = "ERR:" + cls(e)
        exc = type(e).__name__
    else:
        exc = None
    return {"status": status, "exc": exc, "rows": rows(name)}


out = {}
for ansi in ("true", "false"):
    s.conf.set("spark.sql.ansi.enabled", ansi)
    for dtype in TYPES:
        for src in sorted(SOURCES):
            for kind in DOORS:
                out[f"ansi_{ansi}|refuse|{kind}|{src}|{dtype}"] = cell(lambda n: door(kind, n, SOURCES[src]), dtype)
        out[f"ansi_{ansi}|literal|insert_select|lit|{dtype}"] = cell(
            lambda n: s.sql(f"INSERT INTO {n} SELECT 2 AS id, '2.5' AS d").collect(), dtype)
        for kind in DOORS:
            for cast in TYPES:
                out[f"ansi_{ansi}|ecast|{kind}|cast_{cast.lower()}|{dtype}"] = cell(
                    lambda n: door(kind, n, f"CAST(s AS {cast})"), dtype)
        out[f"ansi_{ansi}|overwrite|insert_overwrite|column|{dtype}"] = cell(
            lambda n: s.sql(f"INSERT OVERWRITE {n} SELECT id, s FROM {SOURCE}").collect(), dtype)
json.dump(out, open(out_path, "w"), indent=1, sort_keys=True)
print("cells", len(out))
