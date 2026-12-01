from __future__ import annotations

import json
import shutil
import time
from collections.abc import Iterator
from contextlib import contextmanager, suppress
from pathlib import Path
from typing import Any

import _pre_epoch_day_partition_1_cells as cells
import pytest

from repark.spark import SparkSession as ReparkSession

_HERE = Path(__file__).resolve().parent
_ORACLE = json.loads((_HERE / "pre_epoch_day_partition_1_oracle.json").read_text(encoding="utf-8"))
_FIXTURE = _HERE.parent / "fixtures" / "pre_epoch_day_partition_1"
_LOCK = Path(str(cells.FIXTURE_ROOT) + ".lock")


@contextmanager
def _staged_fixture() -> Iterator[dict[str, Path]]:
    started = time.monotonic()
    while True:
        try:
            _LOCK.mkdir(parents=True)
            break
        except FileExistsError:
            if time.monotonic() - started > 120:
                raise TimeoutError(f"fixture lock {_LOCK} held for 2 minutes") from None
            time.sleep(0.05)
    try:
        yield cells.stage_fixture(_FIXTURE)
    finally:
        with suppress(OSError):
            shutil.rmtree(cells.FIXTURE_ROOT)
        with suppress(OSError):
            _LOCK.rmdir()


@pytest.fixture
def session(tmp_path: Path) -> Iterator[Any]:
    builder = ReparkSession.builder.appName("pre-epoch-day-partition-1")
    for name, warehouse in (
        (cells.CATALOG, tmp_path / "wh"),
        (cells.OLD_CATALOG, cells.FIXTURE_ROOT / "wh"),
    ):
        builder = (
            builder.config(f"spark.sql.catalog.{name}", "org.apache.iceberg.spark.SparkCatalog")
            .config(f"spark.sql.catalog.{name}.type", "hadoop")
            .config(f"spark.sql.catalog.{name}.warehouse", str(warehouse))
        )
    spark = builder.config("spark.sql.session.timeZone", "UTC").getOrCreate()
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {cells.CATALOG}.db").collect()
    yield spark
    spark.stop()


def _assert_cells(answers: dict[str, Any], prefix: str) -> None:
    expected = {key: value for key, value in _ORACLE.items() if key.startswith(prefix)}
    assert set(answers) == set(expected)
    for key, spark in expected.items():
        head = answers[key]
        assert head["ok"] == spark["ok"], (key, head, spark)
        if spark["ok"]:
            assert head["rows"] == spark["rows"], key


def test_day_partition_values_and_reads_on_a_head_table(session: Any) -> None:
    answers = cells.partition_cells(session)
    _assert_cells({k: v for k, v in answers.items() if k.startswith("partition.")}, "partition.")
    _assert_cells({k: v for k, v in answers.items() if k.startswith("read_head.")}, "read_head.")
    assert answers["partition.ts"]["rows"] == [
        ["1968-12-31", 1],
        ["1969-12-30", 4],
        ["1969-12-31", 2],
        ["1970-01-02", 1],
    ]


def test_reads_and_delete_find_rows_in_old_value_files(session: Any) -> None:
    with _staged_fixture() as latest:
        session.sql(f"CREATE NAMESPACE IF NOT EXISTS {cells.OLD_CATALOG}.db").collect()
        answers = cells.old_value_cells(session, latest, register=True)
    _assert_cells({k: v for k, v in answers.items() if k.startswith("read_old.")}, "read_old.")
    _assert_cells({k: v for k, v in answers.items() if k.startswith("delete_old.")}, "delete_old.")
    assert answers["delete_old.ts"]["rows"] == [[1], [2], [3], [4], [8]]


def test_overwrite_and_delete_over_a_pre_epoch_day(session: Any) -> None:
    _assert_cells(cells.dml_cells(session), "dml.")


def test_wide_decimal_past_its_precision_is_refused(session: Any, tmp_path: Path) -> None:
    answers = cells.decimal_cells(session, cells.write_decimal_sources(tmp_path / "src"))
    _assert_cells({k: v for k, v in answers.items() if k.startswith("decimal.")}, "decimal.")
    for key in ("decimal.38_0.none", "decimal.38_0.counts", "decimal.38_0.column_101"):
        assert "Cannot write value as decimal(38,0), too large" in answers[key]["error"], key
    assert "decimal(38,38), too large" in answers["decimal.38_38.column_none"]["error"]


def test_narrow_decimal_and_precision_maxima_commit(session: Any, tmp_path: Path) -> None:
    answers = cells.decimal_cells(session, cells.write_decimal_sources(tmp_path / "src"))
    _assert_cells(
        {k: v for k, v in answers.items() if k.startswith("decimal_max.")}, "decimal_max."
    )
    for key in ("decimal.10_2.none", "decimal.10_2.counts", "decimal.18_4.column_none"):
        assert answers[key] == {"ok": True, "rows": [[[2]], [[2]]]}, key
