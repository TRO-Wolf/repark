from __future__ import annotations

import gzip
import json
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from _older_causes import cells_off_spark, load_older_causes
from _record_fexpr_ntz_cast_date_1 import NTZ_TYPE, ORACLE_FILE, ZONES, cells

from repark import ReparkSession
from repark.spark.session import _reset_active_session_for_tests
from repark_parity.scoreboard.classify import classify_pair
from repark_parity.scoreboard.encoding import encode_line
from repark_parity.scoreboard.engine import execute, start

with gzip.open(ORACLE_FILE, "rt", encoding="utf-8") as oracle:
    ROWS: list[dict[str, Any]] = [json.loads(line) for line in oracle]
OLDER = load_older_causes(ORACLE_FILE.with_name("fexpr_ntz_cast_date_1_older_causes.json"))


def _answers(built: dict[str, str] | None, work: Path) -> dict[str, dict[str, Any]]:
    _reset_active_session_for_tests()
    builder = (
        ReparkSession.builder.appName("spark-door-audit")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.ansi.enabled", "true")
    )
    for key, value in (built or {}).items():
        builder = builder.config(key, value)
    builder.getOrCreate()
    session, env, _ = start("repark", work)
    found = {}
    for index, row in enumerate(ROWS):
        cell = row["cell"]
        if cell.get("built") != built:
            continue
        measured = execute(cell, env, work / str(index))
        answer = json.loads(encode_line({"id": cell["id"], **measured}))
        found[cell["id"]] = classify_pair({"id": cell["id"], **row["spark"]}, answer)
    session.stop()
    return found


@pytest.fixture(scope="module")
def verdicts(tmp_path_factory: pytest.TempPathFactory) -> Iterator[dict[str, dict[str, Any]]]:
    found = _answers(None, tmp_path_factory.mktemp("fexpr-ntz-cast-date-1"))
    found.update(_answers(NTZ_TYPE, tmp_path_factory.mktemp("fexpr-ntz-cast-date-1-built")))
    _reset_active_session_for_tests()
    yield found


def test_every_cell_equals_spark_or_differs_only_by_its_named_older_cause(
    verdicts: dict[str, dict[str, Any]],
) -> None:
    assert [row["cell"] for row in ROWS] == cells()
    assert {row["cell"]["zone"] for row in ROWS} == set(ZONES)
    assert sorted(verdicts) == sorted(row["cell"]["id"] for row in ROWS)
    assert cells_off_spark(verdicts, OLDER) == []
