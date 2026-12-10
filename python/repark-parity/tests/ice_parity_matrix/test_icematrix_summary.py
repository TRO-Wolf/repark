from __future__ import annotations

from typing import Any

import pytest

from repark_parity.icematrix.store import MATRICES, read_json
from repark_parity.icematrix.summary import (
    agree,
    compare_matrices,
    percent,
    render_comparison,
    render_summary,
    spark_answered,
    split,
    surface,
)


def row(
    cid: str, verdict: str, group: str = "READ", family: str = "read", v: int = 2
) -> dict[str, Any]:
    return {"id": cid, "verdict": verdict, "group": group, "family": family, "v": v}


def matrix(*rows: dict[str, Any]) -> dict[str, Any]:
    return {"meta": {"date": "2026-12-10", "commit": "abc", "profile": "p"}, "cells": list(rows)}


def test_percent_has_one_decimal_and_an_empty_whole() -> None:
    assert percent(704, 842) == "83.6"
    assert percent(704, 710) == "99.2"
    assert percent(1, 0) == "n/a"


def test_spark_answered_leaves_out_spark_cannot_and_not_measured() -> None:
    assert (
        spark_answered({"EQUAL": 704, "DIFFERENT": 1, "REFUSED-REGISTERED": 5, "SPARK-CANNOT": 132})
        == 710
    )
    assert spark_answered({"EQUAL": 2, "SPARK-CANNOT": 1, "NOT-MEASURED": 3}) == 2


def test_the_summary_states_both_percentages_and_each_split() -> None:
    rows = (
        row("R-MT-A", "EQUAL"),
        row("R-TT-B", "EQUAL", v=3),
        row("W-INSERT-C", "DIFFERENT", group="WRITE", family="write"),
        row("D-D", "SPARK-CANNOT", group="DDL", family="ddl"),
    )
    text = render_summary(matrix(*rows))
    assert "EQUAL 2 of 4 cells = 50.0 %; 2 of 3 cells Spark answers = 66.7 %." in text
    for title in ("family", "group", "surface", "format version"):
        assert f"## By {title}" in text
    assert "| READ metadata tables | 1 | 1 | 0 |" in text
    assert "| format v3 | 1 | 1 |" in text
    assert "| DDL | 1 | 0 | 0 | 0 | 0 | 0 | 1 | 0 | 0.0 | n/a |" in text


def test_split_counts_each_key() -> None:
    rows = [row("A", "EQUAL"), row("B", "EQUAL"), row("C", "DIFFERENT", family="proc")]
    counts = split(rows, lambda r: r["family"])
    assert counts == {"proc": {"DIFFERENT": 1}, "read": {"EQUAL": 2}}


@pytest.mark.parametrize(
    ("cid", "group", "expected"),
    [
        ("R-MT-FILES", "READ", "READ metadata tables"),
        ("R-REF-SEL-TAG", "READ", "READ time travel/refs"),
        ("R-FILTER", "READ", "READ other"),
        ("W-DFMERGE-X", "WRITE", "WRITE MERGE"),
        ("W-DF-SAVE", "WRITE", "WRITE DataFrame writer"),
        ("W-STREAM", "WRITE", "WRITE other"),
        ("P-X", "PROC", "PROC"),
    ],
)
def test_surface_splits_reads_and_writes_by_statement(cid, group, expected) -> None:
    assert surface({"id": cid, "group": group}) == expected


def test_comparing_two_matrices_lists_moves_and_cells_that_left_equal() -> None:
    base = matrix(
        row("A", "EQUAL"), row("B", "REFUSED-UNREGISTERED"), row("C", "EQUAL"), row("D", "EQUAL")
    )
    head = matrix(row("A", "DIFFERENT"), row("B", "EQUAL"), row("C", "EQUAL"), row("E", "EQUAL"))
    result = compare_matrices(base, head)
    assert result["moved"] == [
        {"id": "A", "from": "EQUAL", "to": "DIFFERENT"},
        {"id": "B", "from": "REFUSED-UNREGISTERED", "to": "EQUAL"},
    ]
    assert result["left_equal"] == ["A"]
    assert result["transitions"] == {"EQUAL -> DIFFERENT": 1, "REFUSED-UNREGISTERED -> EQUAL": 1}
    assert (result["only_base"], result["only_head"]) == (["D"], ["E"])
    text = render_comparison(result)
    assert "Moved: 2 cells; left EQUAL: 1." in text
    assert "| A | EQUAL | DIFFERENT |" in text


def test_agree_separates_raw_normalised_and_real_differences() -> None:
    left = {
        "A": {"status": "ok", "obs": {"r": [1]}},
        "B": {"status": "ok", "obs": {"r": [["S0", 1796864278809], ["S1", 1796864278906]]}},
        "C": {"status": "ok", "obs": {"r": [1]}},
        "D": {"status": "error", "obs": {}},
        "F": {"status": "ok", "obs": {"r": [1], "layout.snapshots": [{"added-data-files": "1"}]}},
    }
    right = {
        "A": {"status": "ok", "obs": {"r": [1]}},
        "B": {"status": "ok", "obs": {"r": [["S0", 1789783816782], ["S1", 1789783816889]]}},
        "C": {"status": "ok", "obs": {"r": [2]}},
        "D": {"status": "ok", "obs": {}},
        "F": {"status": "ok", "obs": {"r": [1], "layout.snapshots": [{"added-data-files": "2"}]}},
    }
    overrides = {"B": {"normalise": {"r": ["epoch_ms_rank:1"]}, "why": "ruled"}}
    result = agree(left, right, overrides, ["A", "B", "C", "D", "E", "F"])
    assert result["same"] == ["A"]
    assert result["normalised"] == [{"id": "B", "keys": ["r"], "after_overrides": []}]
    assert result["layout"] == [
        {"id": "F", "keys": ["layout.snapshots"], "after_overrides": ["layout.snapshots"]}
    ]
    assert [d["id"] for d in result["different"]] == ["C", "D"]
    assert result["missing"] == ["E"]


def test_the_committed_matrix_summary_reads_todays_numbers() -> None:
    text = render_summary(read_json(MATRICES / "2026-12-10-a93d0bed.json.gz"))
    assert "EQUAL 704 of 842 cells = 83.6 %; 704 of 710 cells Spark answers = 99.2 %." in text
