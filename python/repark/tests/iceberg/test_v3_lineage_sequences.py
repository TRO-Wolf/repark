from __future__ import annotations

import json
from collections.abc import Iterator
from itertools import pairwise
from pathlib import Path
from typing import Any

import pytest
from _v3_lineage_sequences_cells import COPIED_FROM, SEED, SEQUENCES, run, sequences

from repark import ReparkSession

ORACLE = json.loads(
    (Path(__file__).parent / "v3_lineage_sequences_spark_oracle.json").read_text(encoding="utf-8")
)
GENERATED = sequences()
Row = list[Any]


@pytest.fixture(scope="module")
def answers(tmp_path_factory: pytest.TempPathFactory) -> Iterator[dict[str, Any]]:
    warehouse = tmp_path_factory.mktemp("lineage-sequences")
    session = (
        ReparkSession.builder.config("repark.sql.allowCreateFormatVersion3", "true")
        .config("spark.sql.catalog.rec.type", "hadoop")
        .config("spark.sql.catalog.rec.warehouse", str(warehouse))
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    try:
        session.sql("CREATE NAMESPACE rec.ns")
        yield {sequence["name"]: run(session, "rec.ns", sequence) for sequence in GENERATED}
    finally:
        session.stop()


def copied(state: list[Row]) -> tuple[list[Row], list[Any]]:
    rows = [row for row in state if row[0] >= COPIED_FROM]
    values = sorted([row[:3] + row[4:5] for row in rows], key=lambda row: row[0])
    row_ids = sorted((row[3] for row in rows), key=lambda value: (value is None, value))
    return values, row_ids


def kept(state: list[Row]) -> dict[int, Row]:
    return {row[0]: row for row in state if row[0] < COPIED_FROM}


def inherited(before: list[Row], after: list[Row]) -> list[int]:
    earlier = kept(before)
    return [
        key
        for key, row in kept(after).items()
        if key in earlier and earlier[key][3] is None and row[3] is not None
    ]


def in_file_order(before: list[Row], after: list[Row], keys: list[int]) -> bool:
    earlier, later = kept(before), kept(after)
    files: dict[tuple[int, int], list[tuple[int, int]]] = {}
    for key in keys:
        group = (earlier[key][5], later[key][5])
        files.setdefault(group, []).append((earlier[key][6], later[key][3]))
    return all(
        all(left[1] < right[1] for left, right in pairwise(rows))
        for rows in (sorted(group) for group in files.values())
    )


def test_the_oracle_holds_every_generated_sequence() -> None:
    assert (SEED, SEQUENCES) == (20261223, 40)
    assert set(ORACLE) == {sequence["name"] for sequence in GENERATED}


def test_no_two_live_rows_share_a_row_id(answers: dict[str, Any]) -> None:
    for name, answer in answers.items():
        for step, state in enumerate(answer["states"]):
            row_ids = [row[3] for row in state if row[3] is not None]
            assert len(row_ids) == len(set(row_ids)), (name, step, state)


def test_a_row_a_statement_did_not_change_keeps_its_lineage(answers: dict[str, Any]) -> None:
    for name, answer in answers.items():
        states = answer["states"]
        for step in range(1, len(states)):
            before = {row[0]: row for row in states[step - 1]}
            for row in states[step]:
                old = before.get(row[0])
                if old is None or old[1:3] != row[1:3] or old[3] is None:
                    continue
                assert old[3:5] == row[3:5], (name, step, old, row)


def test_rows_that_take_an_id_keep_the_order_of_their_file(answers: dict[str, Any]) -> None:
    for name, answer in answers.items():
        states = answer["states"]
        for step in range(1, len(states)):
            keys = inherited(states[step - 1], states[step])
            assert in_file_order(states[step - 1], states[step], keys), (name, step)


@pytest.mark.parametrize("sequence", GENERATED, ids=[sequence["name"] for sequence in GENERATED])
def test_rows_and_lineage_equal_spark(answers: dict[str, Any], sequence: dict[str, Any]) -> None:
    ours = answers[sequence["name"]]
    spark = ORACLE[sequence["name"]]
    assert ours["errors"] == spark["errors"]
    assert len(ours["states"]) == len(spark["states"])
    renamed: dict[int, int] = {}
    for step, (mine, theirs) in enumerate(zip(ours["states"], spark["states"], strict=True)):
        assert copied(mine) == copied(theirs), step
        left, right = kept(mine), kept(theirs)
        assert [row[:3] + row[4:5] for row in left.values()] == [
            row[:3] + row[4:5] for row in right.values()
        ], step
        keys = inherited(ours["states"][step - 1], mine) if step else []
        if any(left[key][3] != right[key][3] for key in keys):
            assert sorted(left[key][3] for key in keys) == sorted(right[key][3] for key in keys)
            assert in_file_order(ours["states"][step - 1], mine, keys), step
            assert in_file_order(spark["states"][step - 1], theirs, keys), step
            renamed.update({left[key][3]: right[key][3] for key in keys})
        for key, row in left.items():
            if row[3] is not None:
                assert renamed.get(row[3], row[3]) == right[key][3], (step, key)
