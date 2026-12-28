from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import _temp_view_keeps_limit_1_cells as cells
import pytest

from repark.spark import SparkSession as ReparkSession
from repark.spark.session import _reset_active_session_for_tests

pytestmark = pytest.mark.xdist_group("test_temp_view_keeps_limit_1")

_HERE = Path(__file__).resolve().parent
_ORACLE = json.loads(
    (_HERE / "temp_view_keeps_limit_1_spark_oracle.json").read_text(encoding="utf-8")
)


@pytest.fixture(scope="module")
def measured(tmp_path_factory: pytest.TempPathFactory) -> dict[str, Any]:
    scratch = tmp_path_factory.mktemp("temp-view-keeps-limit-1")
    _reset_active_session_for_tests()
    spark = (
        ReparkSession.builder.appName("temp-view-keeps-limit-1")
        .config("spark.sql.warehouse.dir", str(scratch / "session"))
        .config(f"spark.sql.catalog.{cells.CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{cells.CATALOG}.type", "hadoop")
        .config(f"spark.sql.catalog.{cells.CATALOG}.warehouse", str(scratch / "wh"))
        .config("repark.target.partitions", "16")
        .getOrCreate()
    )
    try:
        return cells.all_cells(spark, scratch)
    finally:
        spark.stop()
        _reset_active_session_for_tests()


def test_the_oracle_holds_every_cell_in_both_modes() -> None:
    assert set(_ORACLE) == {f"{key}.{mode}" for key in cells.CELLS for mode in cells.MODES}


@pytest.mark.parametrize("mode", sorted(cells.MODES))
@pytest.mark.parametrize("key", sorted(cells.DEFECTS))
def test_a_temp_view_made_by_sql_keeps_its_limit(
    measured: dict[str, Any], key: str, mode: str
) -> None:
    assert measured[f"{key}.{mode}"] == _ORACLE[f"{key}.{mode}"]


@pytest.mark.parametrize("mode", sorted(cells.MODES))
@pytest.mark.parametrize("key", sorted(cells.CONTROLS))
def test_what_holds_sparks_rows_today_keeps_them(
    measured: dict[str, Any], key: str, mode: str
) -> None:
    assert measured[f"{key}.{mode}"] == _ORACLE[f"{key}.{mode}"]
