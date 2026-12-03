from __future__ import annotations

import json
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from _ice_held_frame_snapshot_1b_cells import LOUD, WRITERS, Cells1b

from repark import ReparkSession
from repark.spark.session import _reset_active_session_for_tests
from repark.spark.sql import functions

pytestmark = pytest.mark.xdist_group("ice_held_frame_snapshot_1b")
ORACLE = json.loads(
    Path(__file__).with_name("ice_held_frame_snapshot_1b_spark_oracle.json").read_text()
)
KEYS = [(ansi, key) for ansi in sorted(ORACLE) for key in sorted(ORACLE[ansi])]
REFUSAL = "ERROR UNSUPPORTED_FEATURE.HELD_FRAME_REPLAN"
LOUD_KEYS = {src + "|" + change + "|" + writer for src, change in LOUD for writer in WRITERS}
BY_NAME = {"tbl|reorder|" + writer for writer in ("app", "owp", "owf", "mrg")}


def _session(root: Path, ansi: str) -> ReparkSession:
    return (
        ReparkSession.builder.appName("ice-held-frame-snapshot-1b")
        .config("spark.sql.catalog.lc", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lc.type", "hadoop")
        .config("spark.sql.catalog.lc.warehouse", str(root / "lc"))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.ansi.enabled", ansi)
        .getOrCreate()
    )


def _expected(ansi: str, key: str) -> Any:
    spark = ORACLE[ansi][key]
    answered = not (isinstance(spark, str) and spark.startswith("ERROR"))
    if key in LOUD_KEYS and key not in BY_NAME and answered:
        return REFUSAL
    return spark


@pytest.fixture(scope="module")
def measured(tmp_path_factory: pytest.TempPathFactory) -> Iterator[dict[str, Any]]:
    found = {}
    for ansi in sorted(ORACLE):
        session = _session(tmp_path_factory.mktemp("held-1b-" + ansi), ansi)
        found[ansi] = Cells1b(session, functions).run()
        session.stop()
        _reset_active_session_for_tests()
    yield found


@pytest.mark.parametrize(("ansi", "key"), KEYS)
def test_a_held_bare_frame_writes_as_spark_or_refuses_by_name(
    measured: dict[str, Any], ansi: str, key: str
) -> None:
    assert measured[ansi][key] == _expected(ansi, key), (ansi, key, measured[ansi][key])
