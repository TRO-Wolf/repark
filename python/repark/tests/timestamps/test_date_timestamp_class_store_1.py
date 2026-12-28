from __future__ import annotations

import json
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from _date_timestamp_class_store_1_cells import (
    CATALOG,
    READ_ZONES,
    WRITE_ZONE,
    files_of,
    read_all,
    tables,
    write_all,
)

from repark import ReparkSession
from repark.spark import functions
from repark.spark.session import _reset_active_session_for_tests

FIXTURE = Path(__file__).with_name("date_timestamp_class_store_1_spark_oracle.json")
ORACLE: dict[str, Any] = json.loads(FIXTURE.read_text(encoding="utf-8"))
ISO_TEXT = {name for name in tables() if name.startswith("b4array_")}


def _reads(found: dict[str, Any], name: str) -> list[dict[str, Any]]:
    reads = [found[f"{zone}/{name}"] for zone in READ_ZONES]
    if name not in ISO_TEXT:
        return reads
    return [{key: value for key, value in read.items() if key != "text"} for read in reads]


@pytest.fixture(scope="module")
def stored(tmp_path_factory: pytest.TempPathFactory) -> Iterator[dict[str, Any]]:
    work = tmp_path_factory.mktemp("date-timestamp-class-store-1")
    _reset_active_session_for_tests()
    session = (
        ReparkSession.builder.appName("date-timestamp-class-store-1")
        .config(f"spark.sql.catalog.{CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{CATALOG}.type", "hadoop")
        .config(f"spark.sql.catalog.{CATALOG}.warehouse", str(work / "ice"))
        .config("spark.sql.session.timeZone", WRITE_ZONE)
        .getOrCreate()
    )
    writes = write_all(session, functions, work / "seed")
    reads = read_all(session)
    session.stop()
    _reset_active_session_for_tests()
    yield {"writes": writes, "reads": reads, "files": files_of(work / "ice")}


def test_the_oracle_holds_sparks_writes_and_its_reads_of_its_own_files() -> None:
    assert set(ORACLE["writes"]) == set(tables())
    assert set(ORACLE["writes"].values()) == {"stored"}
    assert set(ORACLE["spark_reads"]) == {
        f"{zone}/{name}" for zone in READ_ZONES for name in tables()
    }
    assert set(ORACLE["spark_files"]) == set(tables())


@pytest.mark.parametrize("name", tables())
def test_each_table_is_stored_with_sparks_values(stored: dict[str, Any], name: str) -> None:
    assert stored["writes"][name] == ORACLE["writes"][name]
    assert stored["files"][name] == ORACLE["spark_files"][name]
    assert _reads(stored["reads"], name) == _reads(ORACLE["spark_reads"], name)
    texts = [stored["reads"][f"{zone}/{name}"]["text"] for zone in READ_ZONES]
    spark_texts = [ORACLE["spark_reads"][f"{zone}/{name}"]["text"] for zone in READ_ZONES]
    assert (texts != spark_texts) == (name in ISO_TEXT)
