from __future__ import annotations

from collections import Counter
from pathlib import Path
from typing import Any

import pytest

from repark_parity.icematrix.cells import FAMILIES, RECORDING_RUNS, load_cells, source_digest
from repark_parity.icematrix.corpus import check_corpus, cited_rows, override_problems
from repark_parity.icematrix.store import (
    MATRICES,
    SPARK_ANSWERS,
    machine_path_problems,
    read_answers,
    read_json,
    read_overrides,
)
from repark_parity.icematrix.verdict import Registry, read_registry

EXPECTED_CELLS = 842
FIRST_MATRIX = MATRICES / "2026-12-10-a93d0bed.json.gz"


@pytest.fixture(scope="module")
def cells() -> list[dict[str, Any]]:
    return load_cells(FAMILIES)


@pytest.fixture(scope="module")
def registry() -> Registry:
    return read_registry()


def test_corpus_holds_842_cells_with_unique_ids(cells) -> None:
    ids = [c["id"] for c in cells]
    assert len(ids) == EXPECTED_CELLS
    assert len(set(ids)) == EXPECTED_CELLS


def test_every_family_defines_cells_and_the_runs_cover_each_once(cells) -> None:
    per_family = Counter(c["family"] for c in cells)
    assert set(per_family) == set(FAMILIES)
    assert all(per_family[f] > 0 for f in FAMILIES)
    assert sorted(f for run in RECORDING_RUNS.values() for f in run) == sorted(FAMILIES)


def test_the_stored_corpus_has_no_problem(registry) -> None:
    assert check_corpus(registry) == []


def test_the_committed_answers_cover_every_cell_and_bind_to_its_source(cells) -> None:
    answers = read_answers([SPARK_ANSWERS])
    assert set(answers) == {c["id"] for c in cells}
    assert {a["engine"] for a in answers.values()} == {"spark"}
    digests = {f: source_digest(f) for f in FAMILIES}
    assert all(answers[c["id"]]["source_sha256"] == digests[c["family"]] for c in cells)


def test_every_override_names_a_real_cell_with_a_reason(cells, registry) -> None:
    overrides = read_overrides()
    ids = {c["id"] for c in cells}
    assert set(overrides) <= ids
    assert all(
        entry["why"] and "ruling" in entry and "record" in entry for entry in overrides.values()
    )
    assert override_problems(overrides, ids, registry) == []


def test_the_override_check_flags_a_missing_cell_a_bad_rule_and_a_bad_verdict(registry) -> None:
    bad = {
        "NO-SUCH-CELL": {"why": "x", "normalise": {"k": ["sideways"]}},
        "A": {"why": "", "verdict": "DIFFERENT", "registry": ["NO-SUCH-ROW-1"]},
    }
    problems = override_problems(bad, {"A"}, registry)
    assert any("names no cell" in p for p in problems)
    assert any("unknown rules" in p for p in problems)
    assert any("no reason" in p for p in problems)
    assert any("is not allowed" in p for p in problems)
    assert any("NO-SUCH-ROW-1" in p for p in problems)


def test_every_registry_row_the_comparison_cites_exists(registry) -> None:
    matrices = sorted(MATRICES.glob("*.json.gz"))
    assert matrices
    for path in matrices:
        cited = cited_rows(read_json(path))
        assert cited
        assert cited <= set(registry), cited - set(registry)
    for entry in read_overrides().values():
        assert set(entry.get("registry", [])) <= set(registry)


def test_the_first_committed_matrix_is_todays_run(cells) -> None:
    matrix = read_json(FIRST_MATRIX)
    assert matrix["meta"]["commit"].startswith("a93d0bed")
    assert matrix["meta"]["profile"] == "release-fast"
    assert matrix["counts"] == {
        "EQUAL": 704,
        "DIFFERENT": 1,
        "REFUSED-REGISTERED": 5,
        "SPARK-CANNOT": 132,
    }
    assert [r["id"] for r in matrix["cells"] if r["verdict"] == "DIFFERENT"] == ["L-CTAS-SOURCE"]
    assert {r["id"] for r in matrix["cells"]} == {c["id"] for c in cells}


def test_a_machine_path_in_stored_text_is_found(tmp_path: Path) -> None:
    stored = tmp_path / "answers.jsonl"
    stored.write_text('{"msg": "no file at file:' + str(tmp_path) + '/x"}\n')
    clean = tmp_path / "clean.jsonl"
    clean.write_text('{"msg": "no file at <wh>/ns/t/x"}\n')
    assert machine_path_problems(stored) == ["answers.jsonl:1: machine path"]
    assert machine_path_problems(clean) == []
