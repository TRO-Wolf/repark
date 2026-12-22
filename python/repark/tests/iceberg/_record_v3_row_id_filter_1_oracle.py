"""Record Spark's answers for `test_v3_row_id_filter_1.py`. Pytest does not collect this module.

Run it with Java 17 and an interpreter that has PySpark 4.1.2::

    SPARK_LOCAL_IP=127.0.0.1 SPARK_ICEBERG_JAR=<jar> \\
        python python/repark/tests/iceberg/_record_v3_row_id_filter_1_oracle.py --rewrite

Without `--rewrite` it compares with the stored answers and fails on a difference.
"""

from __future__ import annotations

import json
import os
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

from _v3_row_id_filter_1_cells import QUERIES, TABLES, answer, prepare  # noqa: E402

ORACLE = HERE / "v3_row_id_filter_1_spark_oracle.json"


def main() -> int:
    """Record or compare every cell."""
    from pyspark.sql import SparkSession

    catalog = "spark.sql.catalog.rec"
    with tempfile.TemporaryDirectory() as warehouse:
        session = (
            SparkSession.builder.master("local[1]")
            .config("spark.ui.enabled", "false")
            .config("spark.jars", os.environ["SPARK_ICEBERG_JAR"])
            .config(
                "spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
            )
            .config(catalog, "org.apache.iceberg.spark.SparkCatalog")
            .config(f"{catalog}.type", "hadoop")
            .config(f"{catalog}.warehouse", warehouse)
            .config(f"{catalog}.cache-enabled", "false")
            .config("spark.sql.shuffle.partitions", "2")
            .getOrCreate()
        )
        prepare(session, "rec.ns")
        cells = {
            f"{table}: {query}": answer(session, "rec.ns", table, query)
            for table in TABLES
            for query in QUERIES
        }
        session.stop()
    lines = [f"{json.dumps(name)}: {json.dumps(cells[name])}" for name in sorted(cells)]
    text = "{\n" + ",\n".join(lines) + "\n}\n"
    if "--rewrite" in sys.argv:
        ORACLE.write_text(text, encoding="utf-8")
        return 0
    return int(ORACLE.read_text(encoding="utf-8") != text)


if __name__ == "__main__":
    sys.exit(main())
