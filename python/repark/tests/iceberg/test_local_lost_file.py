from __future__ import annotations

import json
from collections.abc import Iterator
from pathlib import Path

import pytest
from _local_lost_file_cells import ROW_LEVEL_GAP, cell_names, run

from repark import ReparkSession

ORACLE = json.loads(
    (Path(__file__).parent / "local_lost_file_spark_oracle.json").read_text(encoding="utf-8")
)


@pytest.fixture
def answers(tmp_path: Path) -> Iterator[dict[str, str]]:
    opened = (
        ReparkSession.builder.config("spark.sql.catalog.lost.type", "hadoop")
        .config("spark.sql.catalog.lost.warehouse", str(tmp_path))
        .getOrCreate()
    )
    yield run(opened, "lost", "ns")
    opened.stop()


def _same(seen: str, recorded: str) -> bool:
    return seen == recorded or (seen.startswith("error") and recorded.startswith("error"))


def _different(answers: dict[str, str], gap: bool) -> dict[str, str]:
    assert sorted(ORACLE) == sorted(cell_names())
    return {
        name: answers[name]
        for name in ORACLE
        if name.startswith(ROW_LEVEL_GAP) == gap and not _same(answers[name], ORACLE[name])
    }


def test_writes_beside_a_lost_data_file_answer_as_spark(answers: dict[str, str]) -> None:
    assert _different(answers, gap=False) == {}


@pytest.mark.xfail(
    strict=True,
    reason="a row-level UPDATE or DELETE with a partition predicate opens the files of the "
    "other partitions, and fails on the lost one",
)
def test_a_row_level_write_of_another_partition_answers_as_spark(
    answers: dict[str, str],
) -> None:
    assert _different(answers, gap=True) == {}
