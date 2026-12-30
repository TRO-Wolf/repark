from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import pytest

PROCESSES = 4
TIMEOUT_SECONDS = 300
FILES = 4
ROWS = 20_000
ROADS = ("direct", "sql_view", "view_of_view", "filtered_view", "frame_over_view")

SESSION = """
import sys

from repark.spark import SparkSession

spark = (
    SparkSession.builder.config("repark.target.partitions", sys.argv[2])
    .config("spark.sql.shuffle.partitions", sys.argv[2])
    .config("spark.sql.catalog.rw", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.rw.type", "hadoop")
    .config("spark.sql.catalog.rw.warehouse", sys.argv[1])
    .getOrCreate()
)
"""

SETUP = (
    SESSION
    + f"""
spark.sql("CREATE NAMESPACE IF NOT EXISTS rw.db").collect()
spark.sql("CREATE TABLE rw.db.t (id BIGINT, k BIGINT) USING iceberg").collect()
for low in range(0, {FILES * ROWS}, {ROWS}):
    spark.sql(
        f"INSERT INTO rw.db.t SELECT id, id % 7 AS k FROM range({{low}}, {{low + {ROWS}}})"
    ).collect()
print(spark.sql("SELECT count(*) AS c FROM rw.db.t.files").toArrow().column(0)[0].as_py())
"""
)

READ = (
    SESSION
    + """
import hashlib
import json

spark.sql("CREATE TEMP VIEW sql_view AS SELECT * FROM rw.db.t").collect()
spark.sql("CREATE TEMP VIEW view_of_view AS SELECT * FROM sql_view").collect()
spark.sql("CREATE TEMP VIEW filtered_view AS SELECT * FROM rw.db.t WHERE id >= 0").collect()
spark.table("sql_view").createOrReplaceTempView("frame_over_view")
sources = {
    "direct": "rw.db.t",
    "sql_view": "sql_view",
    "view_of_view": "view_of_view",
    "filtered_view": "filtered_view",
    "frame_over_view": "frame_over_view",
}
answers = {}
for road, source in sources.items():
    rows = spark.sql(
        f"SELECT id, first_value(id) OVER () AS f, last_value(id) OVER () AS l FROM {source}"
    ).toArrow().to_pylist()
    answers[road] = hashlib.sha256(repr(rows).encode()).hexdigest()
print(json.dumps(answers))
"""
)


def _last_line(source: str, warehouse: Path, partitions: int) -> str:
    completed = subprocess.run(
        [sys.executable, "-c", source, str(warehouse), str(partitions)],
        capture_output=True,
        text=True,
        timeout=TIMEOUT_SECONDS,
        check=False,
    )
    assert completed.returncode == 0, completed.stdout + completed.stderr
    return completed.stdout.strip().splitlines()[-1]


@pytest.fixture(scope="module")
def warehouse(tmp_path_factory: pytest.TempPathFactory) -> Path:
    root = tmp_path_factory.mktemp("view_read_same_bytes")
    assert _last_line(SETUP, root, 1) == str(FILES)
    return root


def test_an_unordered_window_through_every_view_road_answers_the_direct_read_in_every_process(
    warehouse: Path,
) -> None:
    answers = [json.loads(_last_line(READ, warehouse, 16)) for _ in range(PROCESSES)]
    direct = {answer["direct"] for answer in answers}
    assert len(direct) == 1, answers
    for road in ROADS:
        assert {answer[road] for answer in answers} == direct, (road, answers)
