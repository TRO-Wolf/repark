from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path
from typing import Any

COLUMNS = {
    "b": ("BOOLEAN", "true", "false", "STRING"),
    "i": ("INT", "5", "9", "BIGINT"),
    "l": ("BIGINT", "5", "9", "DOUBLE"),
    "f": ("FLOAT", "CAST(1.5 AS FLOAT)", "CAST(2.5 AS FLOAT)", "DOUBLE"),
    "d": ("DOUBLE", "CAST(1.5 AS DOUBLE)", "CAST(2.5 AS DOUBLE)", "FLOAT"),
    "dec": ("DECIMAL(15,2)", "0.05", "0.07", "DECIMAL(20,4)"),
    "dec_int": ("DECIMAL(15,2)", "24", "25", "DOUBLE"),
    "dt": ("DATE", "DATE '1994-01-01'", "DATE '1995-01-01'", "TIMESTAMP"),
    "ts": (
        "TIMESTAMP",
        "TIMESTAMP '1994-01-01 00:00:00'",
        "TIMESTAMP '1995-01-01 00:00:00'",
        "DATE",
    ),
    "s": ("STRING", "'abc'", "'abe'", "VARCHAR(10)"),
    "bin": ("BINARY", "X'01'", "X'02'", "STRING"),
}
FORMS = {
    "=": "{c} = {a}",
    "literal =": "{a} = {c}",
    "<>": "{c} <> {a}",
    "<": "{c} < {a}",
    "literal <": "{a} < {c}",
    "<=": "{c} <= {a}",
    ">": "{c} > {a}",
    ">=": "{c} >= {a}",
    "IN": "{c} IN ({a}, {b})",
    "NOT IN": "{c} NOT IN ({a}, {b})",
    "IS NULL": "{c} IS NULL",
    "IS NOT NULL": "{c} IS NOT NULL",
    "BETWEEN": "{c} BETWEEN {a} AND {b}",
    "AND": "{c} >= {a} AND {c} < {b}",
    "OR": "{c} = {a} OR {c} = {b}",
    "NOT": "NOT ({c} = {a})",
    "cast": "CAST({c} AS {t}) = CAST({a} AS {t})",
}
STRING_FORMS = {"LIKE 'prefix%'": "{c} LIKE 'ab%'", "NOT LIKE 'prefix%'": "{c} NOT LIKE 'ab%'"}
SCAN = re.compile(r"IcebergTableScan .*?predicate:\[(.*?)\] (?:snapshot_id=\d+ )?N=")


def column_name(key: str) -> str:
    """Return the physical column a probe key reads."""
    return "dec" if key == "dec_int" else key


def open_sessions(warehouse: Path) -> dict[str, Any]:
    """Open a Spark-door session and a native-door session on one hadoop catalog."""
    from repark import _native
    from repark.spark import SparkSession

    settings = {
        "spark.sql.catalog.hc": "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.hc.type": "hadoop",
        "spark.sql.catalog.hc.warehouse": str(warehouse),
    }
    builder = SparkSession.builder
    for key, value in settings.items():
        builder = builder.config(key, value)
    return {
        "spark": builder.getOrCreate(),
        "native": _native.PyReparkSession.native(config=settings),
    }


def create_table(spark: Any) -> None:
    """Create the probe table with one column of each type and a few rows."""
    columns = ", ".join(
        f"{name} {kind}" for name, (kind, *_rest) in COLUMNS.items() if name != "dec_int"
    )
    spark.sql("CREATE NAMESPACE IF NOT EXISTS hc.p").collect()
    spark.sql("DROP TABLE IF EXISTS hc.p.t").collect()
    spark.sql(f"CREATE TABLE hc.p.t ({columns}) USING iceberg").collect()
    spark.sql(
        "INSERT INTO hc.p.t VALUES (true, 5, 5, CAST(1.5 AS FLOAT), CAST('NaN' AS DOUBLE), 0.05, "
        "DATE '1994-06-01', TIMESTAMP '1994-06-01 00:00:00', 'abc', X'01'), "
        "(NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)"
    ).collect()


def explain_lines(door: str, session: Any, text: str) -> list[str]:
    """Return the physical plan lines of one query on one door."""
    if door == "spark":
        rows = session.sql(f"EXPLAIN {text}").collect()
    else:
        from repark.spark.dataframe import DataFrame

        rows = DataFrame(session.sql(f"EXPLAIN {text}"), session, {"alive": True}).collect()
    return [line for row in rows for value in row for line in str(value).split("\n")]


def probe(door: str, session: Any, key: str, form: str, template: str) -> dict[str, Any]:
    """Explain one filter and report what reached the scan."""
    _kind, first, second, target = COLUMNS[key]
    condition = template.format(c=column_name(key), a=first, b=second, t=target)
    text = f"SELECT * FROM hc.p.t WHERE {condition}"
    row: dict[str, Any] = {"door": door, "column": key, "form": form, "where": condition}
    try:
        lines = explain_lines(door, session, text)
    except Exception as error:
        row["error"] = f"{type(error).__name__}: {str(error).splitlines()[0][:160]}"
        return row
    pushed = [match.group(1) for line in lines if (match := SCAN.search(line))]
    filters = [line.strip()[:200] for line in lines if "FilterExec" in line]
    row["scan_predicate"] = pushed[0] if pushed else None
    row["filter_above"] = filters[0] if filters else None
    return row


def main() -> int:
    """Write one JSON row per door, column and filter form."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--warehouse", type=Path, required=True)
    args = parser.parse_args()
    sessions = open_sessions(args.warehouse.resolve())
    create_table(sessions["spark"])
    for door, session in sessions.items():
        for key in COLUMNS:
            forms = dict(FORMS, **STRING_FORMS) if key == "s" else FORMS
            for form, template in forms.items():
                print(json.dumps(probe(door, session, key, form, template)), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
