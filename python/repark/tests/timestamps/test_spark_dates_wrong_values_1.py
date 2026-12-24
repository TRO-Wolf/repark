from __future__ import annotations

import gzip
import json
from collections.abc import Iterator
from typing import Any

import pytest
from _record_spark_dates_wrong_values_1 import GRIDS, ORACLE_FILE

from repark.spark.session import _reset_active_session_for_tests
from repark_parity.scoreboard.classify import classify_pair
from repark_parity.scoreboard.encoding import encode_line
from repark_parity.scoreboard.engine import execute, start

with gzip.open(ORACLE_FILE, "rt", encoding="utf-8") as oracle:
    ROWS: list[dict[str, Any]] = [json.loads(line) for line in oracle]
VALUE_AGREES = ("EQUAL", "BOTH-REFUSED", "NULLABILITY-ONLY")
ZONES = ("UTC", "America/Los_Angeles", "Asia/Kolkata")
SEATS = ("sql-literal", "sql-column", "expr-column", "typed-column", "expr-literal", "sql-filter")


@pytest.fixture(scope="module")
def verdicts(tmp_path_factory: pytest.TempPathFactory) -> Iterator[dict[str, dict[str, Any]]]:
    _reset_active_session_for_tests()
    work = tmp_path_factory.mktemp("spark-dates-wrong-values-1")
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


def test_the_oracle_holds_every_zone_mode_and_seat_of_every_grid() -> None:
    seen: dict[str, set[tuple[str, bool, str]]] = {}
    for row in ROWS:
        cell = row["cell"]
        assert row["spark"]["id"] == cell["id"]
        seen.setdefault(cell["id"].split(".")[1], set()).add(
            (cell["zone"], cell["ansi"], cell["seat"])
        )
    assert sorted(seen) == sorted(grid[0] for grid in GRIDS)
    for key, *_, seats in GRIDS:
        expected = {
            (zone, ansi, seat)
            for zone in ZONES
            for ansi in (True, False)
            for seat in (seats or SEATS)
        }
        assert seen[key] == expected, key
    assert len(ROWS) == sum(len(cells) for cells in seen.values())


def test_every_cell_answers_spark_values(verdicts: dict[str, dict[str, Any]]) -> None:
    disagree = sorted(
        (key, verdict["class"])
        for key, verdict in verdicts.items()
        if verdict["class"] not in VALUE_AGREES
    )
    assert disagree == []


def test_every_shared_refusal_names_sparks_error_class(
    verdicts: dict[str, dict[str, Any]],
) -> None:
    refused = [verdict for verdict in verdicts.values() if verdict["class"] == "BOTH-REFUSED"]
    assert refused
    assert [verdict["id"] for verdict in refused if verdict["error_class_match"] is False] == []
