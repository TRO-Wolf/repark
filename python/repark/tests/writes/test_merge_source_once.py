from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

import pytest
from _merge_source_once_cases import CASES, COW, MOR, judge, prepare

pytestmark = pytest.mark.slow

RUNS = int(os.environ.get("MERGE_SOURCE_ONCE_RUNS", "20"))
PARTITIONS = os.environ.get("MERGE_SOURCE_ONCE_PARTITIONS", "16")
RECORDED = json.loads((Path(__file__).parent / "merge_source_once_spark.json").read_text())
SOURCE = "hc.db.src"
SOURCE_BOUND_KEY = "repark.merge.max-source-fraction"
HELD_TODAY = ["limit-upsert", "ties-limit-upsert", "order-dependent-aggregate", "clock-in-source"]


@pytest.fixture(params=["true", "false"], ids=["ansi", "legacy"])
def spark(request: pytest.FixtureRequest, tmp_path: Path) -> Any:
    from repark.spark import SparkSession

    warehouse = tmp_path / "warehouse"
    session = (
        SparkSession.builder.config("datafusion.execution.target_partitions", PARTITIONS)
        .config("spark.sql.ansi.enabled", request.param)
        .config("spark.sql.catalog.hc", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.hc.type", "hadoop")
        .config("spark.sql.catalog.hc.warehouse", str(warehouse))
        .getOrCreate()
    )
    session.sql("CREATE NAMESPACE IF NOT EXISTS hc.db")
    session.sql(
        f"CREATE TABLE {SOURCE} (id INT, k INT, s STRING) USING iceberg "
        "TBLPROPERTIES ('format-version'='2')"
    )
    for part in range(16):
        session.sql(
            f"INSERT INTO {SOURCE} SELECT CAST(id AS INT), CAST(id % 7 AS INT), "
            f"concat('s', CAST(id AS STRING)) FROM range({part * 200}, {part * 200 + 200})"
        )
    yield session
    session.stop()


def run_case(
    spark: Any, name: str, case: dict[str, Any], properties: str, held: bool
) -> list[dict[str, Any]]:
    prepare(spark, case, SOURCE)
    verdicts = []
    for run in range(RUNS * case.get("repeat", 1)):
        table = f"hc.db.t_{name.replace('-', '_')}_{'held' if held else 'plain'}_{run}"
        spark.sql(
            f"CREATE TABLE {table} (id INT, k INT, s STRING) USING iceberg "
            f"TBLPROPERTIES ('format-version'='2', {properties})"
        )
        spark.sql(f"INSERT INTO {table} SELECT id, k, 'old' FROM {SOURCE} WHERE {case['seed']}")
        before = spark.sql(f"SELECT count(*) FROM {table}").collect()[0][0]
        text = case["sql"].format(t=table, src=SOURCE)
        if held:
            source_sql = text.split("USING (", 1)[1].rsplit(") u ON", 1)[0]
            frame = spark.sql(source_sql).cache()
            frame.count()
            frame.createOrReplaceTempView("held_source")
            text = text.replace(f"({source_sql})", "held_source", 1)
        spark.sql(text)
        verdicts.append(judge(spark, table, case, before))
        spark.sql(f"DROP TABLE {table}")
    return verdicts


def assert_spark_and_repark_agree(spark: Any, name: str, verdicts: list[dict[str, Any]]) -> None:
    ansi = spark.conf.get("spark.sql.ansi.enabled")
    recorded = RECORDED["cases"][f"{name}|ansi={ansi}"]
    assert recorded["right_runs"] == RECORDED["runs"], f"{name}: Spark itself breaks the bar"
    wrong = [verdict for verdict in verdicts if not verdict["right"]]
    assert not wrong, (
        f"{name}: {len(wrong)} of {len(verdicts)} runs break the bar, first {wrong[0]}"
    )


def test_the_recording_is_spark_on_every_case_and_mode() -> None:
    assert RECORDED["engine"] == "spark 4.1.2 + iceberg-spark-runtime-4.1_2.13 1.11.0"
    assert RECORDED["runs"] == 20
    assert set(RECORDED["cases"]) == {
        f"{name}|ansi={ansi}" for name in CASES for ansi in ("true", "false")
    }
    for key, entry in RECORDED["cases"].items():
        assert entry["sql"] == CASES[key.split("|", 1)[0]]["sql"], key


@pytest.mark.parametrize("name", list(CASES))
def test_merge_reads_its_source_once_merge_on_read(spark: Any, name: str) -> None:
    verdicts = run_case(spark, name, CASES[name], MOR, held=False)
    assert_spark_and_repark_agree(spark, name, verdicts)


@pytest.mark.parametrize("name", list(CASES))
def test_merge_reads_its_source_once_copy_on_write(spark: Any, name: str) -> None:
    verdicts = run_case(spark, name, CASES[name], COW, held=False)
    assert_spark_and_repark_agree(spark, name, verdicts)


@pytest.mark.parametrize("name", HELD_TODAY)
def test_a_held_source_meets_the_bar_today(spark: Any, name: str) -> None:
    verdicts = run_case(spark, name, CASES[name], MOR, held=True)
    assert_spark_and_repark_agree(spark, name, verdicts)


def bounded_session(warehouse: Path, keys: dict[str, str]) -> Any:
    from repark.spark import SparkSession

    builder = (
        SparkSession.builder.config("datafusion.execution.target_partitions", PARTITIONS)
        .config("datafusion.runtime.memory_limit", "512M")
        .config("spark.sql.catalog.hc", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.hc.type", "hadoop")
        .config("spark.sql.catalog.hc.warehouse", str(warehouse))
    )
    for key, value in keys.items():
        builder = builder.config(key, value)
    return builder.getOrCreate()


@pytest.mark.parametrize("value", ["-0.1", "abc", "inf"])
def test_the_source_bound_refuses_an_invalid_fraction_at_build(tmp_path: Path, value: str) -> None:
    from repark.errors import IllegalArgumentException

    with pytest.raises(IllegalArgumentException) as raised:
        bounded_session(tmp_path, {SOURCE_BOUND_KEY: value})
    assert SOURCE_BOUND_KEY in str(raised.value)


def test_the_source_bound_is_set_at_build_and_refused_at_runtime(tmp_path: Path) -> None:
    from repark.errors import IllegalArgumentException

    session = bounded_session(tmp_path, {SOURCE_BOUND_KEY: "0.000001"})
    try:
        with pytest.raises(IllegalArgumentException) as raised:
            session.conf.set(SOURCE_BOUND_KEY, "0.5")
        message = str(raised.value)
        assert SOURCE_BOUND_KEY in message
        assert "build-time" in message
        session.sql("CREATE NAMESPACE IF NOT EXISTS hc.db")
        session.sql(
            f"CREATE TABLE {SOURCE} (id INT, k INT, s STRING) USING iceberg "
            "TBLPROPERTIES ('format-version'='2')"
        )
        session.sql(
            f"INSERT INTO {SOURCE} SELECT CAST(id AS INT), CAST(id % 7 AS INT), "
            "concat('s', CAST(id AS STRING)) FROM range(0, 3200)"
        )
        for properties in (MOR, COW):
            name = "limit-upsert"
            table = f"hc.db.t_spilled_{'mor' if properties == MOR else 'cow'}"
            session.sql(
                f"CREATE TABLE {table} (id INT, k INT, s STRING) USING iceberg "
                f"TBLPROPERTIES ('format-version'='2', {properties})"
            )
            session.sql(f"INSERT INTO {table} SELECT id, k, 'old' FROM {SOURCE} WHERE id % 3 = 0")
            before = session.sql(f"SELECT count(*) FROM {table}").collect()[0][0]
            session.sql(CASES[name]["sql"].format(t=table, src=SOURCE))
            verdict = judge(session, table, CASES[name], before)
            assert verdict["right"], verdict
    finally:
        session.stop()
