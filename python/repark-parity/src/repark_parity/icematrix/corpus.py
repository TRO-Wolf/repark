from __future__ import annotations

from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from repark_parity.icematrix.cells import FAMILIES, RECORDING_RUNS, Cell, load_cells, source_digest
from repark_parity.icematrix.store import (
    MATRICES,
    SPARK_ANSWERS,
    checksum_problems,
    encode_lines,
    machine_path_problems,
    read_answers,
    read_json,
    read_overrides,
    stored_files,
    write_checksums,
    write_text,
)
from repark_parity.icematrix.verdict import (
    EPOCH_RANK,
    NORMALISERS,
    OVERRIDE_VERDICTS,
    REPO_ROOT,
    Registry,
    check_bound,
)

CITING_VERDICTS = frozenset({"REFUSED-REGISTERED", "NOT-PARSED"})


def override_problems(overrides: Mapping[str, Any], ids: set[str], registry: Registry) -> list[str]:
    """Return every override that names no cell, lacks a reason, or uses an unknown rule."""
    problems: list[str] = []
    for cid, entry in sorted(overrides.items()):
        if cid not in ids:
            problems.append(f"override {cid}: names no cell")
        if not entry.get("why"):
            problems.append(f"override {cid}: no reason")
        if ("verdict" in entry) == ("normalise" in entry):
            problems.append(f"override {cid}: needs exactly one of verdict and normalise")
        if "verdict" in entry and entry["verdict"] not in OVERRIDE_VERDICTS:
            problems.append(f"override {cid}: verdict {entry['verdict']!r} is not allowed")
        for key, rules in entry.get("normalise", {}).items():
            unknown = [r for r in rules if r not in NORMALISERS and not r.startswith(EPOCH_RANK)]
            if unknown:
                problems.append(f"override {cid}.{key}: unknown rules {unknown}")
        record = entry.get("record")
        if record and not (REPO_ROOT / record.split("#")[0]).is_file():
            problems.append(f"override {cid}: record {record} is not a file")
        problems += [
            f"override {cid}: registry row {r} is missing"
            for r in entry.get("registry", [])
            if r not in registry
        ]
    return problems


def cited_rows(matrix: Mapping[str, Any]) -> set[str]:
    """Return the registry rows a matrix's refusal verdicts cite."""
    rows = {r["why"] for r in matrix["cells"] if r["verdict"] in CITING_VERDICTS and r["why"]}
    hints = {
        r["why"].split()[1]
        for r in matrix["cells"]
        if r["verdict"] == "REFUSED-UNREGISTERED" and r["why"].startswith("hint ")
    }
    return rows | hints


def matrix_problems(path: Path, ids: set[str], registry: Registry, newest: bool) -> list[str]:
    """Return a matrix's problems. Only the newest must hold the cells that were added later."""
    matrix = read_json(path)
    cells = {r["id"] for r in matrix["cells"]}
    holds = cells == ids if newest else cells < ids or cells == ids
    problems = [] if holds else [f"{path.name}: cell set differs from the corpus"]
    missing = sorted(r for r in cited_rows(matrix) if r not in registry)
    return problems + [f"{path.name}: cites registry row {r}, not in the registry" for r in missing]


def check_corpus(registry: Registry) -> list[str]:
    """Return every problem in the stored corpus; an empty list means it holds."""
    problems = checksum_problems()
    cells = load_cells(FAMILIES)
    ids = {c["id"] for c in cells}
    present = {c["family"] for c in cells}
    problems += [f"family {f}: no cells" for f in FAMILIES if f not in present]
    run_families = [f for run in RECORDING_RUNS.values() for f in run]
    if sorted(run_families) != sorted(FAMILIES):
        problems.append("recording runs do not cover every family exactly once")
    try:
        answers = read_answers([SPARK_ANSWERS])
        check_bound(cells, answers, {f: source_digest(f) for f in FAMILIES}, "spark")
    except ValueError as exc:
        problems.append(f"spark answers: {exc}")
        answers = {}
    problems += [f"spark answers: none for {c}" for c in sorted(ids - set(answers))]
    problems += override_problems(read_overrides(), ids, registry)
    matrices = sorted(MATRICES.glob("*.json.gz"))
    for path in matrices:
        problems += matrix_problems(path, ids, registry, path == matrices[-1])
    for path in stored_files():
        problems += machine_path_problems(path)
    return problems


def ingest(cells: Sequence[Cell], answers: Mapping[str, dict[str, Any]], replace: bool) -> int:
    """Store a whole Spark recording as the committed answers and rewrite the checksums."""
    if SPARK_ANSWERS.exists() and not replace:
        raise FileExistsError(
            f"{SPARK_ANSWERS.name} exists; pass --replace to store a new recording"
        )
    check_bound(cells, answers, {f: source_digest(f) for f in FAMILIES}, "spark")
    missing = sorted({c["id"] for c in cells} - set(answers))
    if missing:
        raise ValueError(
            f"a stored recording covers every cell; missing {len(missing)}: {missing[:5]}"
        )
    write_text(SPARK_ANSWERS, encode_lines(answers[c["id"]] for c in cells))
    found = machine_path_problems(SPARK_ANSWERS)
    if found:
        SPARK_ANSWERS.unlink()
        raise ValueError(f"refused: {found[:5]}")
    write_checksums()
    return len(cells)
