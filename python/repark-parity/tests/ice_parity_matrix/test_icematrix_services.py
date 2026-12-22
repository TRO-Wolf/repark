from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from repark_parity.icematrix.cells import load_cells
from repark_parity.icematrix.service_verdict import (
    AS_LOCAL,
    BOOK,
    DIFFERENCE,
    DIFFERENT,
    EQUAL,
    GAP,
    NOT_APPLICABLE,
    SECTIONS,
    SPARK_ON_GLUE,
    judge,
    read_book,
    render_judgements,
)
from repark_parity.icematrix.services import BucketPath, object_key
from repark_parity.icematrix.store import machine_path_problems, read_answers, read_json

CELL = {"id": "X-1", "family": "ddl", "group": "DDL", "title": "t", "reg": [], "v": 2}
HOME = "s3://" + "0" * 40 + "--table-s3"


def ok(**obs: Any) -> dict[str, Any]:
    return {"status": "ok", "obs": obs, "unanswered": []}


def refused(message: str, kind: str = "PySparkException", **obs: Any) -> dict[str, Any]:
    return {
        "status": "error",
        "obs": obs,
        "error": {"type": kind, "msg": message},
        "unanswered": [],
    }


def verdict(
    local: dict[str, Any],
    service: dict[str, Any] | None,
    entry: dict[str, Any] | None = None,
    spark: dict[str, Any] | None = None,
) -> tuple[str, str, bool]:
    entries = {"X-1": {"why": "w", **entry}} if entry else {}
    row = judge(CELL, spark or local, local, service, {}, entries)
    return row.verdict, row.known, row.unexpected()


def test_the_same_answer_is_equal_and_layout_does_not_count() -> None:
    assert verdict(ok(data=[1]), ok(data=[1])) == (EQUAL, "", False)
    assert verdict(ok(**{"layout.files": 1}), ok(**{"layout.files": 2})) == (EQUAL, "", False)
    assert verdict(ok(data=[1]), ok(data=[2])) == (DIFFERENT, "", True)
    assert verdict(ok(data=[1]), refused("no")) == (DIFFERENT, "", True)


def test_refusals_compare_by_kind_and_text_without_ids() -> None:
    first = refused("snapshot 5391550068913212444 at 2026-12-22 18:56:34.892000")
    second = refused("snapshot 6289097707639096530 at 2026-12-22 19:02:32.140000")
    assert verdict(first, second) == (EQUAL, "", False)
    assert verdict(first, refused(second["error"]["msg"], "AnalysisException"))[0] == DIFFERENT
    assert verdict(first, refused("another reason"))[0] == DIFFERENT


def test_an_answer_that_spark_does_not_give_is_different_on_every_catalog() -> None:
    assert verdict(ok(data=[1]), ok(data=[1]), spark=ok(data=[9])) == (DIFFERENT, AS_LOCAL, False)
    assert verdict(refused("a"), refused("a"), spark=refused("b")) == (EQUAL, "", False)


def test_what_the_stand_in_did_not_answer_is_a_gap_even_when_registered() -> None:
    silent = {**ok(data=[1]), "unanswered": ["S3 POST ['uploads']"]}
    assert verdict(ok(data=[1]), silent) == (GAP, "", True)
    assert verdict(ok(data=[1]), silent, {"id": "e", "verdict": DIFFERENCE}) == (GAP, "", True)
    assert verdict(ok(data=[1]), None) == (GAP, "", True)
    assert verdict(ok(data=[1]), None, {"id": "e", "verdict": NOT_APPLICABLE}) == (
        NOT_APPLICABLE,
        "e",
        False,
    )


def test_a_registered_refusal_covers_that_refusal_alone() -> None:
    entry = {"id": "e", "verdict": DIFFERENCE, "error": ["PySparkException", "status: 405"]}
    assert verdict(ok(data=[1]), refused("at list, status: 405"), entry) == (DIFFERENCE, "e", False)
    assert verdict(ok(data=[1]), refused("at list, status: 403"), entry) == (DIFFERENT, "", True)
    assert verdict(ok(data=[1]), ok(data=[2]), entry) == (DIFFERENT, "", True)
    assert verdict(ok(data=[1]), ok(data=[1]), entry) == (DIFFERENT, "", True)


def test_a_registered_observation_covers_that_observation_alone() -> None:
    entry = {"id": "e", "verdict": DIFFERENCE, "obs": {"X-1": {"kept": [False]}}}
    local = ok(kept=[True], data=[1])
    assert verdict(local, ok(kept=[False], data=[1]), entry) == (DIFFERENCE, "e", False)
    assert verdict(local, ok(kept=[False], data=[2]), entry) == (DIFFERENT, "", True)
    assert verdict(local, ok(kept=None, data=[1]), entry) == (DIFFERENT, "", True)


def test_a_registered_address_leaves_the_rest_of_the_answer_compared() -> None:
    entry = {"id": "e", "verdict": DIFFERENCE, "rules": ["home", "metadata_file"]}
    uuid = "5358cab3-f209-4e8b-8413-a00fa0598a28"
    local = ok(row=["file:<wh>/hc/ns/t_x/metadata/v4.metadata.json", 3])
    assert verdict(local, ok(row=[f"{HOME}/metadata/00003-{uuid}.metadata.json", 3]), entry) == (
        DIFFERENCE,
        "e",
        False,
    )
    for other in (
        [f"{HOME}/metadata/00004-{uuid}.metadata.json", 3],
        [f"{HOME}/metadata/00003-{uuid}.metadata.json", 4],
        [f"{HOME}/data/00003-{uuid}.metadata.json", 3],
    ):
        assert verdict(local, ok(row=other), entry) == (DIFFERENT, "", True)


def test_a_cell_that_stops_at_the_hadoop_files_is_compared_up_to_there() -> None:
    entry = {"id": "e", "verdict": DIFFERENCE, "stops": "vNone.metadata", "without": "disk."}
    local = ok(second=[1], **{"disk.hint": "3"})
    stop = "No such file: vNone.metadata.json"
    assert verdict(local, refused(stop, second=[1]), entry) == (DIFFERENCE, "e", False)
    assert verdict(local, refused(stop, second=[2]), entry) == (DIFFERENT, "", True)
    assert verdict(local, refused(stop), entry) == (DIFFERENT, "", True)
    assert verdict(local, refused("another stop", second=[1]), entry) == (DIFFERENT, "", True)


def test_an_unstable_finding_stays_one_when_the_order_agrees_by_chance() -> None:
    entry = {
        "id": "f",
        "verdict": DIFFERENT,
        "unstable": True,
        "normalise": {"lineage": ["row_id_unordered"]},
    }
    local = ok(lineage=[[1, "a", 5], [2, "b", 4]])
    assert verdict(local, local, entry) == (DIFFERENT, "f", False)
    assert verdict(local, ok(lineage=[[1, "a", 4], [2, "b", 5]]), entry) == (DIFFERENT, "f", False)
    assert verdict(local, ok(lineage=[[1, "a", 4], [2, "c", 5]]), entry) == (DIFFERENT, "", True)


def test_every_entry_names_cells_a_reason_and_an_exact_answer() -> None:
    known = {cell["id"] for cell in load_cells()}
    names = []
    for section in SECTIONS:
        for entry in read_json(BOOK)[section]:
            names.append(entry["id"])
            assert set(entry["cells"]) <= known, entry["id"]
            assert set(entry["catalogs"]) <= {"glue", "s3tables"}
            assert entry["why"].endswith(".")
            pinned = {"error", "obs", "rules", "stops", "unstable"} & set(entry)
            assert (section == "not_applicable") == (not pinned), entry["id"]
            assert ("evidence" in entry) == (section == "differences"), entry["id"]
    assert len(names) == len(set(names))


def test_spark_on_the_stand_in_backs_every_entry_that_cites_it() -> None:
    answers = read_answers([SPARK_ON_GLUE])
    assert machine_path_problems(SPARK_ON_GLUE) == []
    cited = [
        entry
        for section in ("differences", "findings")
        for entry in read_json(BOOK)[section]
        if "glue" in entry["catalogs"]
        and "Spark on the stand-in" in entry["why"] + entry.get("evidence", "")
    ]
    assert len(cited) == 10
    for entry in cited:
        for cid in entry["cells"]:
            answer = answers[cid]
            error = answer.get("error", {"type": "", "msg": ""})
            text = f"{error['type']}: {error['msg']}"
            if "obs" in entry:
                assert answer["status"] == "ok", cid
            if entry["id"].startswith("SVC-"):
                assert not all(part in text for part in entry.get("error", [text])), cid
    for cid in ("W-INSERT-BRANCH", "W-UPDATE-BRANCH", "W-MERGE-BRANCH", "LC-CREATED"):
        assert answers[cid]["status"] == "ok"
    assert "Creating a view is not supported" in answers["D-VIEW-CREATE"]["error"]["msg"]
    assert "Invalid table identifier" in answers["LC-QUOTED"]["error"]["msg"]
    assert "TABLE_OR_VIEW_NOT_FOUND" in answers["D-DROP-TABLE-MISSING-ERR"]["error"]["msg"]


def test_a_cell_registered_twice_is_refused(tmp_path: Path) -> None:
    entry = {"id": "a", "catalogs": ["glue"], "cells": ["X-1"], "why": "w."}
    book = {"differences": [entry], "not_applicable": [], "findings": [{**entry, "id": "b"}]}
    path = tmp_path / "book.json"
    path.write_text(json.dumps(book))
    with pytest.raises(ValueError, match="X-1 on glue: registered twice"):
        read_book(path)


def test_the_report_names_what_nothing_explains() -> None:
    row = judge(CELL, ok(data=[1]), ok(data=[1]), ok(data=[2]), {}, {})
    report = render_judgements("stand-in-glue", [row])
    assert "DIFFERENT 1, STAND-IN-GAP 0; total 1." in report
    assert "| DIFFERENT | UNEXPECTED: data | 1 | X-1 |" in report


def test_a_bucket_path_reads_as_an_address_and_opens_a_file(tmp_path: Path) -> None:
    root = BucketPath(tmp_path / "warehouse", buckets=tmp_path)
    folder = root / "ns" / "t"
    assert str(folder) == "s3://warehouse/ns/t"
    assert folder + "/data" == "s3://warehouse/ns/t/data"
    folder.mkdir(parents=True)
    (folder / "a").write_text("x")
    assert (tmp_path / "warehouse/ns/t/a").read_text() == "x"
    assert Path(folder) == tmp_path / "warehouse/ns/t"
    assert object_key("s3://warehouse/ns/t") == "/warehouse/ns/t"
