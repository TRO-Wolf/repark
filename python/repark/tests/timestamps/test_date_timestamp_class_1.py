from __future__ import annotations

import gzip
import json
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from _date_timestamp_class_1_cells import NTZ_TYPE, ROWS_RULE, cells
from _older_causes import cells_off_spark, load_older_causes
from _record_date_timestamp_class_1 import ORACLE_FILE

from repark import ReparkSession
from repark.spark.session import _reset_active_session_for_tests
from repark_parity.scoreboard.classify import classify_pair
from repark_parity.scoreboard.encoding import encode_line
from repark_parity.scoreboard.engine import execute, start

with gzip.open(ORACLE_FILE, "rt", encoding="utf-8") as oracle:
    ROWS: list[dict[str, Any]] = [json.loads(line) for line in oracle]
OLDER = load_older_causes(ORACLE_FILE.with_name("date_timestamp_class_1_older_causes.json"))
FAMILIES = sorted({row["cell"]["id"].split(".")[1] for row in ROWS})
ANSWERED = {"EQUAL", "NULLABILITY-ONLY", "WRONG-TYPE", "WRONG-VALUE"}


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


def _keeps_sparks_rows(verdict: dict[str, Any]) -> bool:
    if verdict["class"] == "BOTH-REFUSED":
        return True
    return verdict["class"] in ANSWERED and verdict.get("primary_value_diff") is False


@pytest.fixture(scope="module")
def verdicts(tmp_path_factory: pytest.TempPathFactory) -> Iterator[dict[str, dict[str, Any]]]:
    found = _answers(None, tmp_path_factory.mktemp("date-timestamp-class-1"))
    found.update(_answers(NTZ_TYPE, tmp_path_factory.mktemp("date-timestamp-class-1-built")))
    _reset_active_session_for_tests()
    yield found


def test_the_oracle_holds_every_cell_with_a_spark_answer() -> None:
    assert [row["cell"] for row in ROWS] == cells()
    assert {row["spark"]["outcome"] for row in ROWS} <= {"answered", "refused"}


@pytest.mark.parametrize("family", [name for name in FAMILIES if not name.startswith(ROWS_RULE)])
def test_each_family_answers_as_spark(verdicts: dict[str, dict[str, Any]], family: str) -> None:
    chosen = {key: verdict for key, verdict in verdicts.items() if key.split(".")[1] == family}
    assert chosen
    named = {key: causes for key, causes in OLDER["cells"].items() if key in chosen}
    assert cells_off_spark(chosen, {**OLDER, "cells": named}) == []


def test_every_named_older_cause_belongs_to_a_cell() -> None:
    assert set(OLDER["cells"]) <= {row["cell"]["id"] for row in ROWS}


@pytest.mark.parametrize("family", [name for name in FAMILIES if name.startswith(ROWS_RULE)])
def test_each_rows_family_keeps_sparks_rows(
    verdicts: dict[str, dict[str, Any]], family: str
) -> None:
    chosen = {key: verdict for key, verdict in verdicts.items() if key.split(".")[1] == family}
    assert chosen
    off = [
        (key, verdict["class"])
        for key, verdict in chosen.items()
        if not _keeps_sparks_rows(verdict)
    ]
    assert sorted(off) == []
