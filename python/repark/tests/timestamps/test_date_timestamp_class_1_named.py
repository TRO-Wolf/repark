from __future__ import annotations

import gzip
import json
from collections.abc import Iterator
from typing import Any

import pytest
from _date_timestamp_class_1_cells import NTZ_TYPE
from _date_timestamp_class_1_named_cells import (
    APPEND_KINDS,
    NAMED_FILE,
    ORACLE_FILE,
    answers_of,
    append_all,
    compared_parts,
    named_cells,
    named_problems,
)
from _record_date_timestamp_class_1_named import open_session

from repark.spark.session import _reset_active_session_for_tests

with gzip.open(ORACLE_FILE, "rt", encoding="utf-8") as oracle:
    ROWS: list[dict[str, Any]] = [json.loads(line) for line in oracle]
NAMED: dict[str, Any] = json.loads(NAMED_FILE.read_text(encoding="utf-8"))
FAMILIES = sorted({row["cell"]["id"].split(".")[1] for row in ROWS})


@pytest.fixture(scope="module")
def answers(tmp_path_factory: pytest.TempPathFactory) -> Iterator[dict[str, dict[str, Any]]]:
    found = answers_of(ROWS, None, tmp_path_factory.mktemp("date-timestamp-class-1-named"))
    built = tmp_path_factory.mktemp("date-timestamp-class-1-named-built")
    found.update(answers_of(ROWS, NTZ_TYPE, built))
    _reset_active_session_for_tests()
    yield found


@pytest.fixture(scope="module")
def appended(tmp_path_factory: pytest.TempPathFactory) -> Iterator[dict[str, str]]:
    work = tmp_path_factory.mktemp("date-timestamp-class-1-named-appends")
    found = {}
    for kinds in (("def", "rt"), ("blt",)):
        warehouse = str(work / "ice" / kinds[0])
        session, functions = open_session("repark", warehouse, APPEND_KINDS[kinds[0]])
        found.update(append_all(session, functions, kinds, work / "seed" / kinds[0]))
        session.stop()
    _reset_active_session_for_tests()
    yield found


def test_the_oracle_holds_every_named_cell_and_the_file_names_each_cause() -> None:
    assert [row["cell"] for row in ROWS] == named_cells()
    assert {row["spark"]["outcome"] for row in ROWS} == {"answered"}
    assert set(NAMED["cells"]) <= {row["cell"]["id"] for row in ROWS}
    entries = [*NAMED["cells"].values(), *NAMED["appends"].values()]
    assert {cause for entry in entries for cause in entry["causes"]} == set(NAMED["causes"])
    assert {entry["spark"]["outcome"] for entry in NAMED["appends"].values()} == {"stored"}


@pytest.mark.parametrize("family", FAMILIES)
def test_each_named_family_keeps_todays_answer_beside_sparks(
    answers: dict[str, dict[str, Any]], family: str
) -> None:
    problems = []
    for row in ROWS:
        cell_id = row["cell"]["id"]
        if cell_id.split(".")[1] == family:
            spark, head = compared_parts(row["spark"], answers[cell_id])
            problems.extend(named_problems(cell_id, spark, head, NAMED["cells"].get(cell_id)))
    assert problems == []


@pytest.mark.parametrize("name", sorted(NAMED["appends"]))
def test_each_named_append_keeps_todays_refusal_beside_sparks_store(
    appended: dict[str, str], name: str
) -> None:
    entry = NAMED["appends"][name]
    assert appended[name] != entry["spark"]["outcome"], (
        f"{name} is now stored, so this named difference has closed; compare its reads with "
        "Spark's reads in this file and move the table to the Spark side"
    )
    assert appended[name] == entry["today"]["outcome"]
