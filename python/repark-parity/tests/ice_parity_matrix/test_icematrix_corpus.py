from __future__ import annotations

from collections import Counter
from pathlib import Path
from typing import Any

import pytest

from repark_parity.icematrix.cells import FAMILIES, RECORDING_RUNS, load_cells, source_digest
from repark_parity.icematrix.corpus import (
    check_corpus,
    cited_rows,
    matrix_problems,
    override_problems,
)
from repark_parity.icematrix.store import (
    MATRICES,
    SPARK_ANSWERS,
    machine_path_problems,
    read_answers,
    read_json,
    read_overrides,
)
from repark_parity.icematrix.summary import compare_matrices
from repark_parity.icematrix.verdict import Registry, read_registry

EXPECTED_CELLS = 983
FIRST_MATRIX = MATRICES / "2026-12-10-a93d0bed.json.gz"
V3_MATRIX = MATRICES / "2026-12-22-9f29821d.json.gz"
LOCAL_MATRIX = MATRICES / "2026-12-22-local-dbcfb211.json.gz"
PARITY1_MATRIX = MATRICES / "2026-12-22-parity1-cb582fd3.json.gz"
ROW_LEVEL_MATRIX = MATRICES / "2026-12-23-ipar2-e43f0e80.json.gz"
DROP_REFUSALS = {
    "LD-HOLDS-TABLE",
    "LD-LINK-OUTSIDE",
    "LD-LINK-TO-NAMESPACE",
    "LD-LINK-TO-ROOT",
    "LD-NAMESPACE-OUTSIDE",
}
LOCAL_REFUSALS = {
    "LC-ABSENT-NAMESPACE": "HADOOP-LOCAL-DISCOVERY-1",
    "LC-DAMAGED-GAP-WRITE": "HADOOP-LOCAL-DISCOVERY-1",
    "LC-ESCAPE": "HADOOP-LOCAL-DISCOVERY-1",
    "LC-NESTED-SELECT": "NS-2",
    "LC-NESTED-SHOW-NAMESPACES": "NS-2",
    "LC-NESTED-SHOW-TABLES": "NS-2",
}
NANOSECOND_CELLS = {
    "V3-NS-ADD-COLUMN",
    "V3-NS-CREATE",
    "V3-NS-CREATE-TZ",
    "V3-NS-DELETE",
    "V3-NS-INSERT",
    "V3-NS-PARTITION-DAY",
}
ROW_LEVEL_CLOSED = {
    "L-CTAS-SOURCE",
    "V3-DV-DELETE-NO-MATCH",
    "V3-DV-DELETE-SAME-ROW",
    "V3-DV-MERGE-ONLY-ADDS",
    "V3-DV-UPDATE-NO-MATCH",
    "V3-RL-BRANCH",
    "V3-RL-UPGRADE-UPDATE",
}
KNOWN_V3_GAPS = {
    "V3-DV-DELETE-NO-MATCH",
    "V3-DV-DELETE-SAME-ROW",
    "V3-DV-MERGE-ONLY-ADDS",
    "V3-DV-UPDATE-NO-MATCH",
    "V3-NS-ADD-COLUMN",
    "V3-NS-CREATE",
    "V3-NS-CREATE-TZ",
    "V3-NS-DELETE",
    "V3-NS-INSERT",
    "V3-NS-PARTITION-DAY",
    "V3-RL-REWRITE-MANIFESTS",
    "V3-RL-UPGRADE-UPDATE",
}


@pytest.fixture(scope="module")
def cells() -> list[dict[str, Any]]:
    return load_cells(FAMILIES)


@pytest.fixture(scope="module")
def registry() -> Registry:
    return read_registry()


def test_corpus_holds_983_cells_with_unique_ids(cells) -> None:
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


def test_the_first_committed_matrix_holds_the_cells_before_v3(cells) -> None:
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
    assert {r["id"] for r in matrix["cells"]} == {
        c["id"] for c in cells if c["family"] not in {"v3", "local", "drop"}
    }


def test_the_v3_matrix_moves_no_older_cell_and_reports_every_gap(cells) -> None:
    matrix = read_json(V3_MATRIX)
    assert matrix["meta"]["commit"].startswith("9f29821d")
    assert {r["id"] for r in matrix["cells"]} == {
        c["id"] for c in cells if c["family"] not in {"local", "drop"}
    }
    moved = compare_matrices(read_json(FIRST_MATRIX), matrix)
    assert moved["moved"] == []
    assert moved["left_equal"] == []
    verdicts = {r["id"]: r["verdict"] for r in matrix["cells"] if r["family"] == "v3"}
    assert len(verdicts) == 54
    assert {c for c, v in verdicts.items() if v == "DIFFERENT"} == KNOWN_V3_GAPS
    refused = {c for c, v in verdicts.items() if v == "REFUSED-UNREGISTERED"}
    assert refused == {"V3-RL-BRANCH", "V3-RL-FILTER"}
    assert set(verdicts) & set(read_overrides()) == NANOSECOND_CELLS


def test_the_nanosecond_cells_are_the_extension_the_owner_approved() -> None:
    overrides = read_overrides()
    for cell in NANOSECOND_CELLS:
        entry = overrides[cell]
        assert entry["verdict"] == "SPARK-CANNOT", cell
        assert entry["ruling"] == "owner, 2026-12-07", cell
        assert entry["registry"] == ["ICE-TSNS-SQL-1"], cell
        assert entry["record"] == "docs/design/row-level-commit-parity-2026-12-22.md", cell


def test_the_local_matrix_moves_no_older_cell_and_refuses_only_registered_ones(cells) -> None:
    matrix = read_json(LOCAL_MATRIX)
    assert matrix["meta"]["commit"].startswith("dbcfb211")
    assert {r["id"] for r in matrix["cells"]} == {c["id"] for c in cells if c["family"] != "drop"}
    moved = compare_matrices(read_json(V3_MATRIX), matrix)
    assert moved["moved"] == []
    assert moved["left_equal"] == []
    rows = {r["id"]: r for r in matrix["cells"] if r["family"] == "local"}
    assert len(rows) == 67
    refused = {c: r["why"] for c, r in rows.items() if r["verdict"] == "REFUSED-REGISTERED"}
    assert refused == LOCAL_REFUSALS
    assert {r["verdict"] for c, r in rows.items() if c not in refused} == {"EQUAL"}
    assert not set(rows) & set(read_overrides())


def test_the_drop_matrix_moves_only_the_row_id_filter(cells) -> None:
    matrix = read_json(PARITY1_MATRIX)
    assert matrix["meta"]["commit"].startswith("cb582fd3")
    assert {r["id"] for r in matrix["cells"]} == {c["id"] for c in cells}
    moved = compare_matrices(read_json(LOCAL_MATRIX), matrix)
    assert [row["id"] for row in moved["moved"]] == ["V3-RL-FILTER"]
    assert moved["left_equal"] == []
    rows = {r["id"]: r for r in matrix["cells"]}
    assert rows["V3-RL-FILTER"]["verdict"] == "EQUAL"
    refused = {c for c, r in rows.items() if r["why"] == "HADOOP-LOCAL-DROP-1"}
    assert refused == DROP_REFUSALS
    assert {rows[c]["verdict"] for c in refused} == {"REFUSED-REGISTERED"}
    drops = {c for c, r in rows.items() if r["family"] == "drop"}
    assert {rows[c]["verdict"] for c in drops - refused} == {"EQUAL"}


def test_the_row_level_matrix_moves_only_the_cells_it_closes_and_registers(cells) -> None:
    matrix = read_json(ROW_LEVEL_MATRIX)
    assert matrix["meta"]["commit"].startswith("e43f0e80")
    assert {r["id"] for r in matrix["cells"]} == {c["id"] for c in cells}
    moved = compare_matrices(read_json(PARITY1_MATRIX), matrix)
    assert moved["left_equal"] == []
    assert {row["id"]: row["to"] for row in moved["moved"]} == {
        **dict.fromkeys(ROW_LEVEL_CLOSED, "EQUAL"),
        **dict.fromkeys(NANOSECOND_CELLS, "SPARK-CANNOT"),
    }
    assert [r["id"] for r in matrix["cells"] if r["verdict"] == "DIFFERENT"] == [
        "V3-RL-REWRITE-MANIFESTS"
    ]
    assert matrix["counts"] == {
        "EQUAL": 827,
        "DIFFERENT": 1,
        "REFUSED-REGISTERED": 16,
        "SPARK-CANNOT": 139,
    }


def test_only_the_newest_matrix_must_hold_every_cell(cells, registry) -> None:
    ids = {c["id"] for c in cells}
    assert matrix_problems(FIRST_MATRIX, ids, registry, False) == []
    assert matrix_problems(V3_MATRIX, ids, registry, False) == []
    assert matrix_problems(LOCAL_MATRIX, ids, registry, False) == []
    assert matrix_problems(PARITY1_MATRIX, ids, registry, False) == []
    assert matrix_problems(ROW_LEVEL_MATRIX, ids, registry, True) == []
    assert matrix_problems(V3_MATRIX, ids, registry, True)
    assert matrix_problems(V3_MATRIX, ids - {"V3-DV-DELETE"}, registry, False)


def test_v3_cells_cover_vectors_lineage_and_nanoseconds(cells) -> None:
    groups = Counter(c["group"] for c in cells if c["family"] == "v3")
    assert groups == {"V3-DV": 29, "V3-LINEAGE": 18, "V3-NANOS": 7}
    assert Counter(c["v"] for c in cells)[3] == 22 + 53


def test_local_cells_cover_names_lists_sessions_damage_and_creation(cells) -> None:
    groups = Counter(c["group"] for c in cells if c["family"] == "local")
    assert groups == {
        "LOCAL-NAMES": 31,
        "LOCAL-LISTING": 6,
        "LOCAL-SESSIONS": 6,
        "LOCAL-DAMAGED": 20,
        "LOCAL-CREATION": 4,
    }


def test_drop_cells_cover_files_followers_and_refusals(cells) -> None:
    groups = Counter(c["group"] for c in cells if c["family"] == "drop")
    assert groups == {"DROP-FILES": 11, "DROP-AFTER": 4, "DROP-REFUSED": 5}


def test_a_machine_path_in_stored_text_is_found(tmp_path: Path) -> None:
    stored = tmp_path / "answers.jsonl"
    stored.write_text('{"msg": "no file at file:' + str(tmp_path) + '/x"}\n')
    clean = tmp_path / "clean.jsonl"
    clean.write_text('{"msg": "no file at <wh>/ns/t/x"}\n')
    assert machine_path_problems(stored) == ["answers.jsonl:1: machine path"]
    assert machine_path_problems(clean) == []
