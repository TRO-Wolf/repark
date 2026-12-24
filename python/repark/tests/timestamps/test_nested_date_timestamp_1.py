from __future__ import annotations

import gzip
import json
from collections.abc import Iterator
from typing import Any

import pytest
from _record_nested_date_timestamp_1 import ORACLE_FILE, ZONES, cells

from repark.spark.session import _reset_active_session_for_tests
from repark_parity.scoreboard.classify import classify_pair
from repark_parity.scoreboard.encoding import encode_line
from repark_parity.scoreboard.engine import execute, start

with gzip.open(ORACLE_FILE, "rt", encoding="utf-8") as oracle:
    ROWS: list[dict[str, Any]] = [json.loads(line) for line in oracle]
ANSWERED = ("EQUAL", "NULLABILITY-ONLY", "WRONG-VALUE")


@pytest.fixture(scope="module")
def verdicts(tmp_path_factory: pytest.TempPathFactory) -> Iterator[dict[str, dict[str, Any]]]:
    _reset_active_session_for_tests()
    work = tmp_path_factory.mktemp("nested-date-timestamp-1")
    session, env, _ = start("repark", work)
    found = {}
    for index, row in enumerate(ROWS):
        cell = row["cell"]
        measured = execute(cell, env, work / str(index))
        answer = json.loads(encode_line({"id": cell["id"], **measured}))
        found[cell["id"]] = classify_pair({"id": cell["id"], **row["spark"]}, answer)
    yield found
    session.stop()
    _reset_active_session_for_tests()


def test_the_oracle_holds_every_cell_in_both_modes_and_zones() -> None:
    assert [row["cell"] for row in ROWS] == cells()
    modes = {(row["cell"]["ansi"], row["cell"]["zone"]) for row in ROWS}
    assert modes == {(ansi, zone) for ansi in (True, False) for zone in ZONES}
    assert all(row["spark"]["id"] == row["cell"]["id"] for row in ROWS)


def test_spark_answers_the_nested_shapes_in_microseconds() -> None:
    answered = [row for row in ROWS if row["spark"]["outcome"] == "answered"]
    assert len(answered) > len(ROWS) // 2
    assert all("timestamp_ns" not in json.dumps(row["spark"]["schema"]) for row in answered)


def _gives_sparks_type_and_values(verdict: dict[str, Any]) -> bool:
    if verdict["class"] == "BOTH-REFUSED":
        return True
    return (
        verdict["class"] in ANSWERED
        and verdict.get("type_or_name_diff") is False
        and verdict.get("primary_value_diff") is False
    )


def test_every_cell_gives_sparks_type_and_values_or_its_refusal(
    verdicts: dict[str, dict[str, Any]],
) -> None:
    disagree = sorted(
        (key, verdict["class"])
        for key, verdict in verdicts.items()
        if not _gives_sparks_type_and_values(verdict)
    )
    assert disagree == []


def test_every_shared_refusal_names_sparks_error_class(
    verdicts: dict[str, dict[str, Any]],
) -> None:
    refused = [verdict for verdict in verdicts.values() if verdict["class"] == "BOTH-REFUSED"]
    assert refused
    assert [verdict["id"] for verdict in refused if verdict["error_class_match"] is False] == []
