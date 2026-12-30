from __future__ import annotations

import json
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import _merge_source_null_order_1_cells as cells
import pytest

from repark.spark import SparkSession as ReparkSession
from repark.spark import functions

_HERE = Path(__file__).resolve().parent
_ORACLE = json.loads(
    (_HERE / "merge_source_null_order_1_spark_oracle.json").read_text(encoding="utf-8")
)


@pytest.fixture
def session(tmp_path: Path) -> Iterator[Any]:
    spark = (
        ReparkSession.builder.appName("merge-source-null-order-1")
        .config(f"spark.sql.catalog.{cells.CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{cells.CATALOG}.type", "hadoop")
        .config(f"spark.sql.catalog.{cells.CATALOG}.warehouse", str(tmp_path / "wh"))
        .config("spark.sql.session.timeZone", "UTC")
        .config("repark.sql.allowCreateFormatVersion3", "true")
        .getOrCreate()
    )
    cells.seed_source(spark)
    yield spark
    spark.stop()


@pytest.mark.parametrize("mode", sorted(cells.MODES))
@pytest.mark.parametrize("layout", sorted(cells.LAYOUTS))
def test_merge_with_a_bare_sort_key_stores_sparks_rows(
    session: Any, layout: str, mode: str
) -> None:
    keys = {key.rsplit(".", 2)[0] for key in _ORACLE if key.endswith(f".{layout}.{mode}")}
    assert keys == set(cells.CELLS)
    spark = {key: _ORACLE[f"{key}.{layout}.{mode}"] for key in cells.CELLS}
    repark = {key: cells.run_cell(session, functions, key, layout, mode) for key in cells.CELLS}
    differ = sorted(key for key in cells.CELLS if repark[key] != spark[key])
    assert not differ, {key: (repark[key], spark[key]) for key in differ}
