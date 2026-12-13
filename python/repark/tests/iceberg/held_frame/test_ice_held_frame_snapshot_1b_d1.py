from __future__ import annotations

import json
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from _ice_held_frame_snapshot_1b_d1_cells import LOUD_D1, SPARK_SERVES_ITS_CACHE_D1, CellsD1

from repark import ReparkSession
from repark.spark.session import _reset_active_session_for_tests
from repark.spark.sql import functions

pytestmark = pytest.mark.xdist_group("ice_held_frame_snapshot_1b")
ORACLE = json.loads(
    Path(__file__).with_name("ice_held_frame_snapshot_1b_d1_spark_oracle.json").read_text()
)
KEYS = [
    (ansi, key)
    for ansi in sorted(ORACLE)
    for key in sorted(ORACLE[ansi])
    if key not in SPARK_SERVES_ITS_CACHE_D1
]
SERVED = [(ansi, key) for ansi in sorted(ORACLE) for key in SPARK_SERVES_ITS_CACHE_D1]
REFUSAL = "ERROR UNSUPPORTED_FEATURE.HELD_FRAME_REPLAN"


def _expected(ansi: str, key: str) -> Any:
    spark = ORACLE[ansi][key]
    answered = not (isinstance(spark, str) and spark.startswith("ERROR"))
    return REFUSAL if key in LOUD_D1 and answered else spark


@pytest.fixture(scope="module")
def measured(tmp_path_factory: pytest.TempPathFactory) -> Iterator[dict[str, Any]]:
    found = {}
    for ansi in sorted(ORACLE):
        root = tmp_path_factory.mktemp("held-1b-d1-" + ansi)
        session = (
            ReparkSession.builder.appName("ice-held-frame-snapshot-1b-d1")
            .config("spark.sql.catalog.lc", "org.apache.iceberg.spark.SparkCatalog")
            .config("spark.sql.catalog.lc.type", "hadoop")
            .config("spark.sql.catalog.lc.warehouse", str(root / "lc"))
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.ansi.enabled", ansi)
            .getOrCreate()
        )
        found[ansi] = CellsD1(session, functions).run()
        session.stop()
        _reset_active_session_for_tests()
    yield found


@pytest.mark.parametrize(("ansi", "key"), KEYS)
def test_a_cached_udf_or_literal_frame_writes_as_spark_or_refuses_by_name(
    measured: dict[str, Any], ansi: str, key: str
) -> None:
    assert measured[ansi][key] == _expected(ansi, key), (ansi, key, measured[ansi][key])


@pytest.mark.parametrize(("ansi", "key"), SERVED)
def test_spark_serves_its_cache_and_repark_refuses_as_a_declared_divergence(
    measured: dict[str, Any], ansi: str, key: str
) -> None:
    spark = ORACLE[ansi][key]
    assert not (isinstance(spark, str) and spark.startswith("ERROR")), (ansi, key, spark)
    assert measured[ansi][key] == REFUSAL, (ansi, key, measured[ansi][key])
