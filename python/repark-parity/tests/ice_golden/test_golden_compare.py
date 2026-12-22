from __future__ import annotations

import copy
from typing import Any

import pytest

from repark_parity.icegolden import cli
from repark_parity.icegolden.compare import compare, expand, logical, reduce, report

METADATA = {
    "format-version": 2,
    "schemas": [{"schema-id": 0, "fields": [{"id": 1, "name": "a", "type": "decimal(9, 2)"}]}],
    "current-schema-id": 0,
    "partition-specs": [{"spec-id": 0, "fields": []}],
    "default-spec-id": 0,
    "sort-orders": [{"order-id": 0, "fields": []}],
    "default-sort-order-id": 0,
    "refs": {"main": {"type": "branch", "snapshot-id": "S2"}},
    "snapshots": [
        {"snapshot-id": "S1", "summary": {"operation": "append"}},
        {"snapshot-id": "S2", "parent-snapshot-id": "S1", "summary": {"operation": "delete"}},
    ],
}


def _recording() -> dict[str, Any]:
    first = {
        "step": "DELETE",
        "outcome": "ok",
        "metadata": METADATA,
        "added": {"M1": {"header": {"schema": "#1"}}},
        "refs": {"main": {"snapshot": "S2", "count": 1, "sha256": "x"}},
    }
    second = {**copy.deepcopy(first), "step": "SELECT", "metadata": "unchanged", "added": {}}
    tables = {"t": [{"step": ["conf", "k", "v"]}, first, second]}
    return {"format": 1, "shared": {"#1": {"id": 1}}, "tables": tables}


def test_equal_recordings_have_no_differences() -> None:
    assert compare(_recording(), _recording()) == []
    assert compare(_recording(), _recording(), "logical") == []


def test_logical_form_holds_the_operation_chain_and_the_table_shape() -> None:
    steps = expand(_recording()["tables"]["t"])
    assert logical(steps[0]) == {}
    answer = logical(steps[2])
    assert answer["refs"]["main"] == {
        "kind": "branch",
        "operations": ["append", "delete"],
        "count": 1,
        "sha256": "x",
    }
    assert answer["current-schema"] == [[{"id": 1, "name": "a", "type": "decimal(9,2)"}]]


def test_a_missing_snapshot_differs_at_both_levels_and_a_layout_only_at_one() -> None:
    changed = _recording()
    steps = changed["tables"]["t"]
    steps[1]["metadata"] = copy.deepcopy(METADATA)
    steps[1]["metadata"]["refs"]["main"]["snapshot-id"] = "S1"
    for step in steps[1:]:
        step["refs"]["main"]["snapshot"] = "S1"
    assert {item.number for item in compare(_recording(), changed)} == {1, 2}
    (first, _) = compare(_recording(), changed, "logical")
    assert first.changes[0].path == "refs.main.operations"
    layout = _recording()
    layout["shared"] = {"#2": {"id": 2}}
    layout["tables"]["t"][1]["added"]["M1"]["header"]["schema"] = "#2"
    (only,) = compare(_recording(), layout)
    assert only.changes[0] == ("added.M1.header.schema.id", 1, 2)
    assert compare(_recording(), layout, "logical") == []


def test_reduced_recordings_compare_like_full_ones() -> None:
    changed = _recording()
    changed["tables"]["t"][2]["refs"]["main"]["sha256"] = "y"
    reference = reduce(_recording())
    assert compare(reference, _recording(), "logical") == []
    assert [item.number for item in compare(reference, changed, "logical")] == [2]
    with pytest.raises(ValueError, match="level"):
        compare(reference, changed, "loose")


def test_refuse_recordings_of_different_scripts() -> None:
    other = _recording()
    other["tables"]["t"][1]["step"] = "UPDATE"
    with pytest.raises(ValueError, match="script changed"):
        compare(_recording(), other)
    other = _recording()
    other["tables"]["u"] = []
    with pytest.raises(ValueError, match="different scripts"):
        compare(_recording(), other)


def test_the_report_shows_the_first_step_and_rows_before_files() -> None:
    changed = _recording()
    for step in changed["tables"]["t"][1:]:
        step["refs"]["main"]["count"] = 2
        step["added"] = {"D1": {}}
    lines = report(compare(_recording(), changed), limit=1)
    assert lines == [
        "t step 1: DELETE",
        "  refs.main.count: 1 -> 2",
        "  and 2 more values in this step",
        "  and 1 later steps",
    ]


def test_findings_name_the_table_and_step() -> None:
    content = _recording()
    content["tables"]["t"][2]["findings"] = ["main: bad"]
    assert cli.findings(content) == ["t step 2: main: bad"]
