from __future__ import annotations

import json
import re
from pathlib import Path

import pytest

_REPO = Path(__file__).resolve().parents[3]
_LEDGERS = _REPO / "task/ledgers"
_NORTHSTAR = _REPO / "task/roadmap/epic-term/v1-0-iceberg-v3-northstar.md"
_CENSUS = _REPO / "task/wo/write-spine-1/census-2026-10-24.md"
_TIMESTAMPS = _REPO / "python/repark/tests/timestamps"
_CENSUS_EXTRACT = _TIMESTAMPS / "write_spine_1_census_recount.json"
_U9_ORACLE = _TIMESTAMPS / "u9_types_1_spark_oracle.json"
_U9_LEDGER = _LEDGERS / "staging/u9-types-1-ledger.md"
_RECOUNT_HEADING = "## Recount 2026-10-27"
_RECOUNT_SIDES = re.compile(r"^\| Side \| (.+) \|$", re.MULTILINE)
_RECOUNT_FAMILY_ROW = re.compile(r"^\| (F\d) \| ([\d,]+) \| (F\d) \| ([\d,]+) \|$", re.MULTILINE)
_V3_6_C001_MATRIX: tuple[str, ...] = (
    "arrow.parquet.variant",
    "UNSUPPORTED_DATATYPE",
    "cannot visit arrow data type: null",
    "setting default values in Spark is currently unsupported",
    "missing column",
)
_V3_TRANSCRIPTS: dict[str, tuple[str, tuple[str, ...]]] = {
    "v3-7-merge-lineage-ledger.md": (
        "/tmp/v3-7-oracle",
        (
            "| COW matched-UPDATE |",
            "| MoR matched-UPDATE |",
            "(1,a,0,1),(2,m,1,2),(3,c,2,1)",
        ),
    ),
    "v3-8-subquery-where-lineage-ledger.md": (
        "/tmp/v3-8-oracle",
        (
            "| COW DELETE … IN |",
            "| COW UPDATE … IN |",
            "(1,a,0,1),(3,c,2,1)",
            "(1,a,0,1),(2,m,1,2),(3,c,2,1)",
        ),
    ),
    "v3-9-mor-predicate-dml-dv-ledger.md": (
        "/tmp/opus-v39-oracle",
        (
            "| MoR DELETE … IN |",
            "| MoR UPDATE … IN |",
            "(1,a,0,1),(3,c,2,1)",
            "(1,a,0,1),(2,m,1,2),(3,c,2,1)",
        ),
    ),
}


def _parse_number(text: str) -> int:
    return int(text.replace(",", ""))


def _read_recount() -> str:
    text = _CENSUS.read_text(encoding="utf-8")
    _, _, recount = text.partition(_RECOUNT_HEADING)
    assert recount, _RECOUNT_HEADING
    return recount


def _capture_numbers(pattern: str, text: str) -> list[int]:
    found = re.search(pattern, text)
    assert found is not None, pattern
    return [_parse_number(group) for group in found.groups()]


def _find_ledger(name: str) -> Path:
    candidates = [
        _LEDGERS / "staging" / name,
        _LEDGERS / "completed" / name,
        *sorted((_LEDGERS / "archive").glob(f"*/*-{name}")),
    ]
    found = [path for path in candidates if path.is_file()]
    assert len(found) == 1, found
    return found[0]


def test_census_extract_equals_the_census_recount() -> None:
    recount = _read_recount()
    [cells] = _capture_numbers(r"and ([\d,]+) cells after", recount)
    base = _capture_numbers(
        r"\| base `59d104d9` \| ([\d,]+) \| ([\d,]+) \| ([\d,]+) \| "
        r"([\d,]+) \| ([\d,]+) \| ([\d,]+) \|",
        recount,
    )
    sides = _RECOUNT_SIDES.search(recount)
    assert sides is not None, _RECOUNT_SIDES.pattern
    columns = sides.group(1).split(" | ")
    assert columns[-1] == "Total", columns
    [red] = _capture_numbers(r"Total RED ([\d,]+) on the base", recount)
    families = {
        family: _parse_number(count)
        for match in _RECOUNT_FAMILY_ROW.finditer(recount)
        for family, count in (
            (match.group(1), match.group(2)),
            (match.group(3), match.group(4)),
        )
    }
    extract = json.loads(_CENSUS_EXTRACT.read_text(encoding="utf-8"))
    assert extract == {
        "cells": cells,
        "base_status_counts": dict(zip(columns[:-1], base[:-1], strict=True)),
        "base_total": base[-1],
        "red": red,
        "families": families,
    }


def test_v3_6_ledger_keeps_the_c001_type_matrix() -> None:
    text = _find_ledger("v3-6-v3-types-ledger.md").read_text(encoding="utf-8")
    for marker in _V3_6_C001_MATRIX:
        assert marker in text, f"C-001 matrix must stay in the ledger: {marker}"


@pytest.mark.parametrize("name", sorted(_V3_TRANSCRIPTS))
def test_v3_lineage_ledger_keeps_its_transcript(name: str) -> None:
    scratch, rows = _V3_TRANSCRIPTS[name]
    ledger = _find_ledger(name).read_text(encoding="utf-8")
    assert scratch not in ledger
    for row in rows:
        assert row in ledger, row


def test_v3e_5_records_keep_the_landing_verdict() -> None:
    text = _find_ledger("v3e-5-nightly-v3-oracle-ledger.md").read_text(encoding="utf-8")
    assert "VERDICT: PASS" in text
    assert "Nightly oracle: v3 leg" in _NORTHSTAR.read_text(encoding="utf-8")
    assert (_LEDGERS / "archive/2026-08/2026-08-27-production-file-size-ledger.md").is_file()
    assert (_LEDGERS / "archive/2026-08/2026-08-27-rust-catalog-registration-ledger.md").is_file()


def test_every_u9_residue_is_a_row_of_the_u9_ledger() -> None:
    ledger = _U9_LEDGER.read_text(encoding="utf-8")
    oracle = json.loads(_U9_ORACLE.read_text(encoding="utf-8"))
    for step in oracle["steps"]:
        residue = step.get("residue")
        if residue is None:
            continue
        assert f"| {residue['id']} |" in ledger, residue["id"]
