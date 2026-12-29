from __future__ import annotations

import json
import os
import sys
from pathlib import Path
from typing import Any

import pytest
from _merge_source_pinned_cases import (
    FORMS,
    LISTED,
    MODES,
    REPARK_VIEW,
    ROWS,
    create_target,
    first_line,
    judge,
    merge,
    seed,
    source_of,
    start_thread,
    start_writer,
    stop_thread,
    stop_writer,
)

pytestmark = pytest.mark.slow

RUNS = int(os.environ.get("MERGE_SOURCE_PINNED_RUNS", "20"))
RECORDED = json.loads((Path(__file__).parent / "merge_source_pinned_spark.json").read_text())
SPARK_CANNOT = {"frame-view-load|cow", "frame-view-write|cow", "filtered-frame-view-load|cow"}
SPARK_PLANNING_FAILED = "[INTERNAL_ERROR] The Spark SQL phase planning failed"


def session(warehouse: Path, ansi: str = "true") -> Any:
    from repark.spark import SparkSession

    return (
        SparkSession.builder.config("datafusion.execution.target_partitions", "16")
        .config("spark.sql.ansi.enabled", ansi)
        .config("spark.sql.catalog.hc", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.hc.type", "hadoop")
        .config("spark.sql.catalog.hc.warehouse", str(warehouse))
        .getOrCreate()
    )


@pytest.fixture
def warehouse(tmp_path: Path) -> Path:
    return tmp_path / "warehouse"


def run_row(spark: Any, warehouse: Path, name: str, mode: str) -> list[dict[str, Any]]:
    from repark.spark import functions

    row = ROWS[name]
    source = source_of(spark, row["source"], REPARK_VIEW)
    stop = warehouse.parent / f"stop-{name}-{mode}"
    writer = None
    if row["thread"] == "load":
        writer = start_writer(sys.executable, warehouse, stop)
    state = start_thread(spark, row["thread"], REPARK_VIEW)
    verdicts = []
    try:
        for run in range(RUNS):
            table = f"hc.pin.t_{name.replace('-', '_')}_{mode}_{run}"
            create_target(spark, table, mode)
            merge(spark, functions, row["source"], source, table)
            verdicts.append(judge(spark, table))
            spark.sql(f"DROP TABLE {table}")
    finally:
        worked = stop_thread(state)
        flips = stop_writer(writer, stop) if writer is not None else None
    assert worked["done"] > 0 and not worked["alive"], worked
    assert flips is None or flips > 0, flips
    return verdicts


def test_the_recording_is_spark_on_every_row_and_form() -> None:
    assert RECORDED["engine"] == "spark 4.1.2 + iceberg-spark-runtime-4.1_2.13 1.11.0"
    assert RECORDED["runs"] == 20
    assert set(RECORDED["rows"]) == {f"{name}|{mode}" for name in ROWS for mode in MODES}
    assert set(RECORDED["forms"]) == {
        f"{name}|ansi={ansi}" for name in FORMS for ansi in ("true", "false")
    }
    cannot = set()
    for key, entry in RECORDED["rows"].items():
        if entry["right_runs"] == RECORDED["runs"]:
            continue
        assert entry["failed_runs"] == RECORDED["runs"], (key, entry["right_runs"])
        assert all(SPARK_PLANNING_FAILED in verdict["error"] for verdict in entry["runs"]), key
        cannot.add(key)
    assert cannot == SPARK_CANNOT


@pytest.mark.parametrize("mode", list(MODES))
@pytest.mark.parametrize("name", list(ROWS))
def test_every_pass_reads_one_snapshot_while_the_session_moves(
    warehouse: Path, name: str, mode: str
) -> None:
    spark = session(warehouse)
    try:
        seed(spark, REPARK_VIEW)
        verdicts = run_row(spark, warehouse, name, mode)
    finally:
        spark.stop()
    wrong = [verdict for verdict in verdicts if not verdict["right"]]
    assert not wrong, f"{name} {mode}: {len(wrong)} of {len(verdicts)} runs wrong, first {wrong[0]}"
    key = f"{name}|{mode}"
    assert key in SPARK_CANNOT or RECORDED["rows"][key]["right_runs"] == RECORDED["runs"]


def outcome(spark: Any, text: str, table: str) -> dict[str, Any]:
    try:
        spark.sql(text)
    except Exception as error:
        return {"class": type(error).__name__, "message": first_line(error)}
    stored = spark.sql(
        f"SELECT count(*) AS n, sum(CASE WHEN s LIKE 'upd-%' THEN 1 ELSE 0 END) AS updated, "
        f"sum(CASE WHEN s LIKE 'new-%' THEN 1 ELSE 0 END) AS inserted FROM {table}"
    ).collect()[0]
    return {"rows": stored[0], "updated": stored[1], "inserted": stored[2]}


@pytest.mark.parametrize("ansi", ["true", "false"])
@pytest.mark.parametrize("name", list(FORMS))
def test_a_column_list_is_refused_as_spark_refuses_it(
    warehouse: Path, name: str, ansi: str
) -> None:
    spark = session(warehouse, ansi)
    try:
        seed(spark, REPARK_VIEW)
        table = f"hc.pin.l_{name.replace('-', '_')}"
        create_target(spark, table, "mor")
        found = outcome(spark, FORMS[name].format(t=table, src=LISTED), table)
        left = spark.sql(f"SELECT count(*) FROM {table} WHERE s = 'old'").collect()[0][0]
    finally:
        spark.stop()
    recorded = RECORDED["forms"][f"{name}|ansi={ansi}"]
    assert found == recorded["answer"], (found, recorded)
    if "class" in recorded["answer"]:
        assert left == 10000
