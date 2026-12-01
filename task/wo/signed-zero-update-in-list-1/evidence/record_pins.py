from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
from typing import Any

MODES = {"cow": "copy-on-write", "mor": "merge-on-read"}
PAIRS = [
    ("-0.0", "0.0"),
    ("0.0", "-0.0"),
    ("NaN", "-NaN"),
    ("1.5", "1.5"),
    ("1.5", "-1.0"),
    (None, "0.0"),
    ("-0.0", None),
]
PREDICATES = {
    f"{name}{tag}": template.format(x=x, y=y)
    for x, y, tag in (("v", "w", ""), ("w", "v", "_swapped"))
    for name, template in (
        ("in1", "{x} IN ({y})"),
        ("in_lit_after", "{x} IN ({y}, 5.0D)"),
        ("in_lit_before", "{x} IN (5.0D, {y})"),
        ("not_not_in", "NOT ({x} NOT IN ({y}))"),
    )
}
STATEMENTS = {
    "delete": "DELETE FROM {t} WHERE {p}",
    "update": "UPDATE {t} SET id = id + 100 WHERE {p}",
}
QUIRK_ROWS = "(1, CAST('-0.0' AS DOUBLE), 1.0), (2, CAST('0.0' AS DOUBLE), 2.0), (3, 1.5, 3.0)"


def value(text: str | None, dtype: str) -> str:
    if text is None:
        return f"CAST(NULL AS {dtype})"
    if text == "-NaN":
        return f"-CAST('NaN' AS {dtype})"
    return f"CAST('{text}' AS {dtype})"


def cells() -> list[dict[str, str]]:
    out = []
    for ansi in ("true", "false"):
        for dtype in ("DOUBLE", "FLOAT"):
            for mode in MODES:
                for statement, template in STATEMENTS.items():
                    for name, predicate in {**PREDICATES, "eq": "v = w"}.items():
                        out.append(
                            {
                                "id": f"{statement}/{name}/{dtype}/{mode}/ansi={ansi}",
                                "ansi": ansi,
                                "dtype": dtype,
                                "mode": mode,
                                "sql": template.format(t="{t}", p=predicate),
                            }
                        )
            for name, predicate in (("in1", "v IN (w)"), ("eq", "v = w")):
                out.append(
                    {
                        "id": f"select/{name}/{dtype}/-/ansi={ansi}",
                        "ansi": ansi,
                        "dtype": dtype,
                        "mode": "cow",
                        "sql": f"SELECT id FROM {{t}} WHERE {predicate}",
                    }
                )
        for mode in MODES:
            out.append(
                {
                    "id": f"quirk/delete_neg_zero_lit/DOUBLE/{mode}/ansi={ansi}",
                    "ansi": ansi,
                    "dtype": "DOUBLE",
                    "mode": mode,
                    "sql": "DELETE FROM {t} WHERE v IN (-0.0D)",
                    "partitioned": "v",
                }
            )
    return out


def session(engine: str, warehouse: Path) -> Any:
    if engine == "spark":
        from pyspark.sql import SparkSession

        builder = (
            SparkSession.builder.master("local[2]")
            .config("spark.ui.enabled", "false")
            .config("spark.jars", os.environ["SPARK_ICEBERG_JAR"])
            .config(
                "spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
            )
        )
    else:
        from repark.spark import SparkSession

        builder = SparkSession.builder
    return (
        builder.appName("signed-zero-update-in-list-1")
        .config("spark.sql.catalog.g", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.g.type", "hadoop")
        .config("spark.sql.catalog.g.warehouse", str(warehouse))
        .getOrCreate()
    )


def measure(spark: Any, index: int, cell: dict[str, str]) -> dict[str, Any]:
    name = f"g.ns.t{index}"
    write = MODES[cell["mode"]]
    dtype = cell["dtype"]
    spark.conf.set("spark.sql.ansi.enabled", cell["ansi"])
    spark.sql(
        f"CREATE TABLE {name} (id INT, v {dtype}, w {dtype}) USING iceberg"
        f"{' PARTITIONED BY (v)' if cell.get('partitioned') else ''} TBLPROPERTIES "
        f"('format-version'='2','write.delete.mode'='{write}','write.update.mode'='{write}',"
        f"'write.merge.mode'='{write}')"
    ).collect()
    if cell.get("partitioned"):
        rows = QUIRK_ROWS
    else:
        rows = ", ".join(
            f"({index}, {value(v, dtype)}, {value(w, dtype)})"
            for index, (v, w) in enumerate(PAIRS, start=1)
        )
    spark.sql(f"INSERT INTO {name} VALUES {rows}").collect()
    statement = cell["sql"].format(t=name)
    record: dict[str, Any] = {"id": cell["id"], "sql": cell["sql"]}
    try:
        got = spark.sql(statement).collect()
        if not statement.startswith("SELECT"):
            got = spark.sql(f"SELECT id FROM {name}").collect()
        record["ids"] = sorted(int(row[0]) for row in got)
    except Exception as error:
        record["error"] = str(error).splitlines()[0][:200]
    return record


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("engine", choices=("spark", "repark"))
    parser.add_argument("out", type=Path)
    parser.add_argument("warehouse", type=Path)
    args = parser.parse_args()
    spark = session(args.engine, args.warehouse)
    spark.sql("CREATE NAMESPACE IF NOT EXISTS g.ns").collect()
    records = [measure(spark, index, cell) for index, cell in enumerate(cells(), start=1)]
    spark.conf.unset("spark.sql.ansi.enabled")
    spark.stop()
    args.out.write_text(json.dumps(records, indent=1) + "\n")


if __name__ == "__main__":
    main()
