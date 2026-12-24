from __future__ import annotations

import importlib
import re
import sys
from pathlib import Path
from types import ModuleType

import pytest

_REPO = Path(__file__).resolve().parents[3]
_SCRIPTS = _REPO / "scripts"
_WORKFLOWS = _REPO / ".github" / "workflows"


def _load(name: str) -> ModuleType:
    if str(_SCRIPTS) not in sys.path:
        sys.path.insert(0, str(_SCRIPTS))
    return importlib.import_module(name)


facade_shards = _load("facade_shards")

_MATRIX = "    strategy:\n      matrix:\n        shard: [0, 1, 2]\n"


def _tree(root: Path, files: tuple[str, ...], rows: tuple[str, ...]) -> Path:
    for name in files:
        path = root / "python/repark/tests" / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("def test_x() -> None:\n    pass\n", encoding="utf-8")
    workflow = root / ".github/workflows/smoke.yml"
    workflow.parent.mkdir(parents=True, exist_ok=True)
    workflow.write_text(f"jobs:\n  facade:\n{_MATRIX}", encoding="utf-8")
    table = root / "python/repark/tests/facade_shards.tsv"
    table.parent.mkdir(parents=True, exist_ok=True)
    table.write_text("\n".join(("path\tshard\tseconds", *rows)) + "\n", encoding="utf-8")
    return root


_FILES = ("test_a.py", "sql/test_b.py", "iceberg/deep/test_c.py")
_ROWS = (
    "python/repark/tests/test_a.py\t0\t10",
    "python/repark/tests/sql/test_b.py\t1\t20.5",
    "python/repark/tests/iceberg/deep/test_c.py\t2\t5",
)


def test_the_committed_table_covers_the_tree() -> None:
    rows, _, problems = facade_shards._findings(_REPO)
    assert problems == []
    assert sorted(row.path for row in rows) == sorted(facade_shards._tree_files(_REPO))


def test_the_table_names_exactly_the_shards_the_facade_job_runs() -> None:
    rows, shards, _ = facade_shards._findings(_REPO)
    assert shards == [0, 1, 2, 3, 4, 5, 6, 7, 8, 9]
    assert {row.shard for row in rows} == set(shards)


def test_a_clean_seeded_tree_passes(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    root = _tree(tmp_path, _FILES, _ROWS)
    assert facade_shards._main(root, ["check"]) == 0
    assert "3 test files, each in one of 3 shards (0=10s, 1=20s, 2=5s)" in capsys.readouterr().out
    assert facade_shards._main(root, ["files", "1"]) == 0
    assert capsys.readouterr().out.splitlines() == ["python/repark/tests/sql/test_b.py"]


def test_a_seeded_file_in_no_shard_fails(tmp_path: Path) -> None:
    root = _tree(tmp_path, (*_FILES, "writes/test_new.py"), _ROWS)
    _, _, problems = facade_shards._findings(root)
    assert problems == [
        "python/repark/tests/writes/test_new.py is in no shard: add the row "
        "'python/repark/tests/writes/test_new.py\\t2\\t0' to python/repark/tests/facade_shards.tsv"
    ]
    assert facade_shards._main(root, ["check"]) == 1
    assert facade_shards._main(root, ["files", "0"]) == 1


def test_a_seeded_file_in_two_shards_fails(tmp_path: Path) -> None:
    root = _tree(tmp_path, _FILES, (*_ROWS, "python/repark/tests/test_a.py\t2\t10"))
    _, _, problems = facade_shards._findings(root)
    assert problems == [
        "python/repark/tests/test_a.py is in 2 shards (0, 2); a file runs in exactly one"
    ]
    assert facade_shards._main(root, ["files", "2"]) == 1


@pytest.mark.parametrize(
    ("rows", "problem"),
    [
        (
            (*_ROWS, "python/repark/tests/test_gone.py\t0\t1"),
            "python/repark/tests/facade_shards.tsv names python/repark/tests/test_gone.py, "
            "which is no test file in the tree",
        ),
        (
            (*_ROWS[:2], "python/repark/tests/iceberg/deep/test_c.py\t7\t5"),
            "python/repark/tests/iceberg/deep/test_c.py is in shard 7, which no facade job runs",
        ),
        (
            (*_ROWS[:2], "python/repark/tests/iceberg/deep/test_c.py\t1\t5"),
            "shard 2 has no file, so its job would collect nothing",
        ),
        (
            (*_ROWS[:2], "python/repark/tests/iceberg/deep/test_c.py 2 5"),
            "python/repark/tests/facade_shards.tsv:4: expected path<TAB>shard<TAB>seconds, got "
            "'python/repark/tests/iceberg/deep/test_c.py 2 5'",
        ),
    ],
    ids=["stale-row", "shard-no-job-runs", "empty-shard", "malformed-row"],
)
def test_every_other_drift_fails(tmp_path: Path, rows: tuple[str, ...], problem: str) -> None:
    root = _tree(tmp_path, _FILES, rows)
    _, _, problems = facade_shards._findings(root)
    assert problem in problems


def test_the_facade_job_and_the_guards_read_the_table() -> None:
    smoke = (_WORKFLOWS / "smoke.yml").read_text(encoding="utf-8")
    ci = (_WORKFLOWS / "ci.yml").read_text(encoding="utf-8")
    makefile = (_REPO / "Makefile").read_text(encoding="utf-8")
    assert smoke.count('FILES=$(python3 scripts/facade_shards.py files "$SHARD")\n') == 1
    assert "find python/repark/tests" not in smoke
    assert re.search(r"(?m)^        shard: \[0, 1, 2, 3, 4, 5, 6, 7, 8, 9\]$", smoke)
    assert ci.count("run: python3 scripts/facade_shards.py check\n") == 1
    assert "check-facade-shards:\n\tpython3 scripts/facade_shards.py check\n" in makefile
    assert re.search(r"(?m)^ci: .* check-facade-shards ", makefile)


def test_rebalance_uses_all_shards_and_schedules_heavy_files_first(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    files = (*_FILES, "test_d.py", "test_e.py")
    root = _tree(
        tmp_path,
        files,
        (*_ROWS, "python/repark/tests/test_d.py\t1\t1", "python/repark/tests/test_e.py\t2\t2"),
    )
    xml = tmp_path / "report.xml"
    log = tmp_path / "complete.log"
    xml.write_text(
        '<testsuite><testcase file="tests/test_a.py" time="6.25"/>'
        '<testcase file="tests/test_a.py" time="3.75"/>'
        '<testcase file="tests/sql/test_b.py" time="7"/>'
        '<testcase file="tests/iceberg/deep/test_c.py" time="5"/>'
        '<testcase file="tests/test_d.py" time="1"/>'
        '<testcase file="tests/test_e.py" time="3"/></testsuite>',
        encoding="utf-8",
    )
    for shard in range(3):
        assert facade_shards._main(root, ["report", str(shard), str(xml)]) == 0
    lines = capsys.readouterr().out.splitlines()
    log.write_text(
        "other output\n" + "\n".join(f"timestamp {line}" for line in reversed(lines)),
        encoding="utf-8",
    )
    assert facade_shards._main(root, ["rebalance", str(log)]) == 0
    rows, shards, problems = facade_shards._findings(root)
    assert not problems
    assert facade_shards._loads(rows, shards) == {0: 10.0, 1: 8.0, 2: 8.0}
    assert len(rows) == len(files)
    capsys.readouterr()
    assert facade_shards._main(root, ["files", "1"]) == 0
    assert capsys.readouterr().out.splitlines() == [
        "python/repark/tests/sql/test_b.py",
        "python/repark/tests/test_d.py",
    ]


@pytest.mark.parametrize(
    "records",
    [
        _ROWS[:-1],
        (*_ROWS, _ROWS[0]),
        (*_ROWS, "malformed"),
        (*_ROWS[:-1], _ROWS[-1].replace("\t2\t", "\t0\t")),
    ],
)
def test_bad_timings_leave_the_table_untouched(tmp_path: Path, records: tuple[str, ...]) -> None:
    root = _tree(tmp_path, _FILES, _ROWS)
    table = root / facade_shards.TABLE
    initial = table.read_bytes()
    log = root / "bad.log"
    log.write_text("".join(f"facade-time\t{row}\n" for row in records), encoding="utf-8")
    assert facade_shards._main(root, ["rebalance", str(log)]) == 1
    assert table.read_bytes() == initial


def test_missing_pytest_file_is_not_reported_as_a_zero_time(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    root = _tree(tmp_path, _FILES, _ROWS)
    xml = tmp_path / "report.xml"
    xml.write_text('<testsuite><testcase time="0.5"/></testsuite>', encoding="utf-8")
    assert facade_shards._main(root, ["report", "0", str(xml)]) == 0
    output = capsys.readouterr().out
    assert "::warning::" in output
    assert "facade-time" not in output


@pytest.mark.parametrize("content", [None, "<testsuite><testcase"])
def test_a_report_pytest_never_finished_fails_and_names_the_shard(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], content: str | None
) -> None:
    root = _tree(tmp_path, _FILES, _ROWS)
    xml = tmp_path / "report.xml"
    if content is not None:
        xml.write_text(content, encoding="utf-8")
    assert facade_shards._main(root, ["report", "1", str(xml)]) == 1
    output = capsys.readouterr().out
    assert "::error::Shard 1 left no readable JUnit report" in output
    assert "facade-time" not in output


def _log(path: Path, records: tuple[str, ...]) -> Path:
    path.write_text("".join(f"stamp facade-time\t{row}\n" for row in records), encoding="utf-8")
    return path


def test_rebalance_takes_the_median_of_several_runs_and_skips_deleted_files(
    tmp_path: Path,
) -> None:
    root = _tree(tmp_path, _FILES, _ROWS)
    first = _log(tmp_path / "first.log", _ROWS)
    second = _log(
        tmp_path / "second.log",
        (
            "python/repark/tests/test_a.py\t0\t30",
            "python/repark/tests/sql/test_b.py\t1\t1",
            "python/repark/tests/test_gone.py\t2\t99",
        ),
    )
    third = _log(
        tmp_path / "third.log",
        ("python/repark/tests/test_a.py\t0\t20", "python/repark/tests/sql/test_b.py\t1\t3"),
    )
    assert facade_shards._main(root, ["rebalance", str(first), str(second), str(third)]) == 0
    rows, _, problems = facade_shards._findings(root)
    assert not problems
    assert {row.path: row.seconds for row in rows} == {
        "python/repark/tests/test_a.py": 20.0,
        "python/repark/tests/sql/test_b.py": 3.0,
        "python/repark/tests/iceberg/deep/test_c.py": 5.0,
    }


def test_rebalance_fills_a_shard_the_facade_job_gained(tmp_path: Path) -> None:
    extra = "python/repark/tests/test_d.py\t2\t4"
    root = _tree(tmp_path, (*_FILES, "test_d.py"), (*_ROWS, extra))
    workflow = root / ".github/workflows/smoke.yml"
    workflow.write_text(
        workflow.read_text(encoding="utf-8").replace("[0, 1, 2]", "[0, 1, 2, 3]"),
        encoding="utf-8",
    )
    assert facade_shards._main(root, ["check"]) == 1
    log = _log(tmp_path / "run.log", (*_ROWS, extra))
    assert facade_shards._main(root, ["rebalance", str(log)]) == 0
    rows, shards, problems = facade_shards._findings(root)
    assert shards == [0, 1, 2, 3]
    assert not problems
    assert sorted(row.shard for row in rows) == [0, 1, 2, 3]


def test_a_log_of_an_earlier_layout_counts_only_when_asked(tmp_path: Path) -> None:
    root = _tree(tmp_path, _FILES, _ROWS)
    table = root / facade_shards.TABLE
    initial = table.read_bytes()
    moved = (*_ROWS[:-1], _ROWS[-1].replace("\t2\t", "\t0\t"))
    log = root / "earlier.log"
    log.write_text("".join(f"facade-time\t{row}\n" for row in moved), encoding="utf-8")
    assert facade_shards._main(root, ["rebalance", str(log)]) == 1
    assert table.read_bytes() == initial
    assert facade_shards._main(root, ["rebalance", "--any-shard", str(log)]) == 0
    rows, _, problems = facade_shards._findings(root)
    assert problems == []
    assert sorted(row.path for row in rows) == sorted(facade_shards._tree_files(root))
