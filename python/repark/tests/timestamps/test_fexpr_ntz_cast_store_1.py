from __future__ import annotations

import json
import re
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from _fexpr_ntz_cast_store_1_cells import (
    CATALOG,
    PATHS,
    READ_ZONES,
    SPARK_TYPES,
    WRITE_ZONE,
    read_all,
    write_all,
)

from repark import ReparkSession
from repark.spark import functions
from repark.spark.session import _reset_active_session_for_tests

FIXTURE = Path(__file__).with_name("fexpr_ntz_cast_store_1_spark_oracle.json")
ORACLE: dict[str, dict[str, Any]] = json.loads(FIXTURE.read_text(encoding="utf-8"))
RENDERED_AS_ISO = {f"{zone}/c_{path}" for zone in READ_ZONES for path in PATHS}


def _iso_render(text: str | None) -> str | None:
    if text is None:
        return None
    text = re.sub(r"(\d{4}-\d{2}-\d{2}) (\d{2}:\d{2})", r"\1T\2", text)
    return re.sub(r"(?<=[\[ ])null(?=[,\]])", "", text)


@pytest.fixture(scope="module")
def stored(tmp_path_factory: pytest.TempPathFactory) -> Iterator[dict[str, dict[str, Any]]]:
    work = tmp_path_factory.mktemp("fexpr-ntz-cast-store-1")
    _reset_active_session_for_tests()
    session = (
        ReparkSession.builder.appName("fexpr-ntz-cast-store-1")
        .config(f"spark.sql.catalog.{CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{CATALOG}.type", "hadoop")
        .config(f"spark.sql.catalog.{CATALOG}.warehouse", str(work / "ice"))
        .config("spark.sql.session.timeZone", WRITE_ZONE)
        .getOrCreate()
    )
    answers = {"writes": write_all(session, functions, work / "seed"), "reads": read_all(session)}
    session.stop()
    _reset_active_session_for_tests()
    yield answers


def test_every_write_stores_sparks_type_and_values(stored: dict[str, dict[str, Any]]) -> None:
    names = {f"{key}_{path}" for key in SPARK_TYPES for path in PATHS}
    assert set(ORACLE["writes"]) == names
    assert set(ORACLE["reads"]) == {f"{zone}/{name}" for zone in READ_ZONES for name in names}
    assert set(ORACLE["writes"].values()) == {"stored"}
    assert stored["writes"] == ORACLE["writes"]
    expected = {
        key: {**read, "text": [_iso_render(text) for text in read["text"]]}
        if key in RENDERED_AS_ISO
        else read
        for key, read in ORACLE["reads"].items()
    }
    still_iso = sorted(
        key
        for key in RENDERED_AS_ISO
        if stored["reads"][key]["text"] != ORACLE["reads"][key]["text"]
    )
    assert still_iso == sorted(RENDERED_AS_ISO)
    differ = sorted(key for key, read in expected.items() if stored["reads"][key] != read)
    assert differ == []
