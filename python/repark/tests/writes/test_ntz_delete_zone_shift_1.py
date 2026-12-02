from __future__ import annotations

import json
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import _ntz_delete_zone_shift_1_cells as cells
import pytest

from repark.spark import SparkSession as ReparkSession

_HERE = Path(__file__).resolve().parent
_ORACLE = json.loads(
    (_HERE / "ntz_delete_zone_shift_1_spark_oracle.json").read_text(encoding="utf-8")
)
_KEYS = sorted(cells.CELLS)


@pytest.fixture
def session(tmp_path: Path) -> Iterator[Any]:
    warehouse = tmp_path / "wh"
    spark = (
        ReparkSession.builder.appName("ntz-delete-zone-shift-1")
        .config(f"spark.sql.catalog.{cells.CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{cells.CATALOG}.type", "hadoop")
        .config(f"spark.sql.catalog.{cells.CATALOG}.warehouse", str(warehouse))
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {cells.CATALOG}.db").collect()
    yield spark
    spark.stop()


def test_the_oracle_holds_every_cell_in_both_ansi_modes() -> None:
    assert set(_ORACLE) == {f"{key}.{mode}" for key in cells.CELLS for mode in ("on", "off")}
    assert all(answer["ok"] for answer in _ORACLE.values())


@pytest.mark.parametrize("ansi", [True, False], ids=["ansi_on", "ansi_off"])
@pytest.mark.parametrize("key", _KEYS)
def test_delete_with_an_ntz_cast_leaves_sparks_rows(session: Any, key: str, ansi: bool) -> None:
    spark = _ORACLE[f"{key}.{'on' if ansi else 'off'}"]
    assert cells.run_cell(session, key, ansi) == spark, (key, cells.CELLS[key])


def test_new_york_equality_deletes_the_wall_row_not_the_shifted_one(session: Any) -> None:
    left = cells.run_cell(session, "op.eq", True)
    assert [row[0] for row in left["rows"]] == [0, 1, 2, 4, 5, 6, 7]
