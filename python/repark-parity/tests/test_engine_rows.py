from __future__ import annotations

import importlib
import sys
from pathlib import Path
from types import ModuleType

import pytest

_REPO = Path(__file__).resolve().parents[3]
_SCRIPTS = _REPO / "scripts"


def _load(name: str) -> ModuleType:
    if str(_SCRIPTS) not in sys.path:
        sys.path.insert(0, str(_SCRIPTS))
    return importlib.import_module(name)


engine_rows = _load("engine_rows")

_S = "S\t{seq}\tuser\tQuery\tbound\t-\t1\t{micros}\t5\tok"


def _block(outcome: str, reason: str, column: str = "a", seq: int = 0) -> str:
    return "\n".join(
        [
            _S.format(seq=seq, micros=seq * 7),
            f"O\t{column}\tint\t1\tint\t1\t{column}",
            "B\tbridged\t12",
            f"C\t{outcome}\t{reason}\ttypes same\t1\t1\t{seq}",
            ".",
        ]
    )


def _facade(root: Path, blocks: list[str]) -> Path:
    root.mkdir(parents=True, exist_ok=True)
    (root / "shadow-1.tsv").write_text("\n".join(blocks) + "\n", encoding="utf-8")
    return root


def _grid(path: Path, rows: list[tuple[str, str, str]]) -> Path:
    lines = ["key\toutcome\treason\tshape"] + [f"{k}\t{o}\t{r}\tx" for k, o, r in rows]
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return path


def _run(tmp_path: Path, command: str, facade: Path, grid: Path) -> int:
    baseline = tmp_path / "rows-baseline.tsv"
    if not baseline.exists():
        baseline.write_text(engine_rows.HEADER + "\n", encoding="utf-8")
    argv = [command, "--baseline", str(baseline), "--facade", str(facade), "--grid", str(grid)]
    return engine_rows.main(argv)


def _base(tmp_path: Path) -> tuple[Path, Path]:
    facade = _facade(
        tmp_path / "base",
        [
            _block("rows equal", "-", seq=1),
            _block("rows differ", "value number", seq=2),
            _block("rows differ", "value number", seq=3),
            _block("rows not compared", "function stable another", seq=4),
        ],
    )
    grid = _grid(
        tmp_path / "base-grid.tsv",
        [("1:question", "rows equal", "-"), ("2:question", "rows differ", "value text")],
    )
    assert _run(tmp_path, "write", facade, grid) == 0
    return facade, grid


def test_the_written_baseline_holds_one_row_per_source_and_reason(tmp_path: Path) -> None:
    _base(tmp_path)
    rows = engine_rows.read_baseline(tmp_path / "rows-baseline.tsv")
    keys = {(row.section, row.source, row.reason): (row.count, row.shapes) for row in rows}
    assert keys[("differ", "facade", "value number")] == (2, 1)
    assert keys[("not compared", "facade", "function stable another")] == (1, 1)
    assert keys[("differ", "grid", "value text")] == (1, 1)
    assert keys[("equal", "grid", "1:question")] == (1, 1)
    assert keys[("total", "facade", "rows equal")] == (1, 1)


def test_the_same_runs_pass(tmp_path: Path) -> None:
    facade, grid = _base(tmp_path)
    assert _run(tmp_path, "check", facade, grid) == 0


def test_a_new_differ_reason_fails(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    _, grid = _base(tmp_path)
    facade = _facade(tmp_path / "head", [_block("rows differ", "value text", seq=9)])
    assert _run(tmp_path, "check", facade, grid) == 1
    assert "a new differ reason 'value text'" in capsys.readouterr().err


def test_a_facade_row_may_rise_only_by_repeat_count_shapes(tmp_path: Path) -> None:
    _, grid = _base(tmp_path)
    repeated = [_block("rows differ", "value number", seq=at) for at in range(5)]
    assert _run(tmp_path, "check", _facade(tmp_path / "more", repeated), grid) == 0
    new_shape = [*repeated, _block("rows differ", "value number", column="b")]
    assert _run(tmp_path, "check", _facade(tmp_path / "shape", new_shape), grid) == 1


def test_a_grid_row_above_its_number_fails(tmp_path: Path) -> None:
    facade, _ = _base(tmp_path)
    grid = _grid(
        tmp_path / "head-grid.tsv",
        [
            ("1:question", "rows equal", "-"),
            ("2:question", "rows differ", "value text"),
            ("3:question", "rows differ", "value text"),
        ],
    )
    assert _run(tmp_path, "check", facade, grid) == 1


def test_a_grid_statement_leaving_rows_equal_fails(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    facade, _ = _base(tmp_path)
    grid = _grid(
        tmp_path / "head-grid.tsv",
        [
            ("1:question", "rows not compared", "old route timeout"),
            ("2:question", "rows differ", "value text"),
        ],
    )
    assert _run(tmp_path, "check", facade, grid) == 1
    assert "statement 1:question left rows equal" in capsys.readouterr().err


def test_a_panic_in_the_comparison_fails(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    _, grid = _base(tmp_path)
    facade = _facade(tmp_path / "panic", [_block("rows not compared", engine_rows.A_PANIC)])
    assert _run(tmp_path, "check", facade, grid) == 1
    assert engine_rows.A_PANIC in capsys.readouterr().err


def test_not_compared_rows_are_tracked_but_not_gated(tmp_path: Path) -> None:
    _, grid = _base(tmp_path)
    facade = _facade(
        tmp_path / "unsure",
        [
            _block("rows not compared", f"function volatile f{at}", column=f"c{at}")
            for at in range(4)
        ],
    )
    assert _run(tmp_path, "check", facade, grid) == 0


def test_a_fall_passes_and_write_keeps_the_other_source(tmp_path: Path) -> None:
    _, grid = _base(tmp_path)
    fewer = _facade(tmp_path / "fewer", [_block("rows equal", "-")])
    assert _run(tmp_path, "check", fewer, grid) == 0
    baseline = tmp_path / "rows-baseline.tsv"
    assert engine_rows.main(["write", "--baseline", str(baseline), "--facade", str(fewer)]) == 0
    rows = engine_rows.read_baseline(baseline)
    assert ("differ", "grid", "value text") in {(r.section, r.source, r.reason) for r in rows}
    assert ("differ", "facade", "value number") not in {
        (r.section, r.source, r.reason) for r in rows
    }


def test_a_malformed_baseline_is_refused(tmp_path: Path) -> None:
    bad = tmp_path / "bad.tsv"
    bad.write_text("section\tsource\n", encoding="utf-8")
    with pytest.raises(ValueError, match="first line"):
        engine_rows.read_baseline(bad)


def test_the_repository_baseline_reads() -> None:
    rows = engine_rows.read_baseline(_REPO / engine_rows.BASELINE)
    assert {row.source for row in rows} == {"facade", "grid"}
    assert all(row.reason != engine_rows.A_PANIC for row in rows)


def test_a_facade_differ_shape_swapped_for_a_new_one_at_the_same_count_fails(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    _, grid = _base(tmp_path)
    swapped = [_block("rows differ", "value number", column="z", seq=at) for at in (2, 3)]
    assert _run(tmp_path, "check", _facade(tmp_path / "swapped", swapped), grid) == 1
    assert "'value number' holds a shape the baseline does not list" in capsys.readouterr().err


@pytest.mark.parametrize("reason", engine_rows.PANICS)
def test_a_panic_row_above_its_number_fails(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], reason: str
) -> None:
    facade = _facade(tmp_path / "base", [_block("rows not compared", reason, column="p")])
    grid = _grid(tmp_path / "base-grid.tsv", [("1:question", "rows not compared", reason)])
    assert _run(tmp_path, "write", facade, grid) == 0
    assert _run(tmp_path, "check", facade, grid) == 0
    twice = [_block("rows not compared", reason, column="p", seq=at) for at in (1, 2)]
    assert _run(tmp_path, "check", _facade(tmp_path / "twice", twice), grid) == 1
    assert f"facade: {reason!r} is 2, above its 1" in capsys.readouterr().err
    more = _grid(
        tmp_path / "more-grid.tsv",
        [("1:question", "rows not compared", reason), ("2:question", "rows not compared", reason)],
    )
    assert _run(tmp_path, "check", facade, more) == 1
    assert f"grid: {reason!r} is 2, above its 1" in capsys.readouterr().err
    other = [_block("rows not compared", reason, column="q")]
    assert _run(tmp_path, "check", _facade(tmp_path / "other", other), grid) == 1
    assert f"{reason!r} holds a shape the baseline does not list" in capsys.readouterr().err


def test_a_new_panic_row_fails_from_zero(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    _, grid = _base(tmp_path)
    facade = _facade(tmp_path / "panic", [_block("rows not compared", "old route panic")])
    assert _run(tmp_path, "check", facade, grid) == 1
    assert "facade: 'old route panic' is 1, above its 0" in capsys.readouterr().err


def _equal_run(root: Path, count: int, moved: int = 0) -> Path:
    equal = [_block("rows equal", "-", column="e", seq=at) for at in range(count)]
    gone = [_block("rows not compared", "new plan run error", column="e")] * moved
    return _facade(root, equal + gone)


def _floor(tmp_path: Path, counts: list[int]) -> tuple[int, Path]:
    grid = _grid(tmp_path / "base-grid.tsv", [("1:question", "rows equal", "-")])
    baseline = tmp_path / "rows-baseline.tsv"
    baseline.write_text(engine_rows.HEADER + "\n", encoding="utf-8")
    argv = ["write", "--baseline", str(baseline), "--grid", str(grid)]
    for at, count in enumerate(counts):
        argv += ["--facade", str(_equal_run(tmp_path / f"run{at}", count))]
    code = engine_rows.main(argv)
    return code, grid


def _floor_of(tmp_path: Path) -> list[tuple[int, int]]:
    rows = engine_rows.read_baseline(tmp_path / "rows-baseline.tsv")
    return [(row.count, row.shapes) for row in rows if row.section == "floor"]


def test_the_floor_is_the_lowest_run_less_the_band_and_no_equal_statement_is_held(
    tmp_path: Path,
) -> None:
    assert _floor(tmp_path, [1000, 1004, 1001])[0] == 0
    assert _floor_of(tmp_path) == [(996, 4)]
    rows = engine_rows.read_baseline(tmp_path / "rows-baseline.tsv")
    assert not [row for row in rows if row.section == "equal" and row.source == "facade"]


def test_the_band_is_the_spread_or_five_in_ten_thousand_of_the_lowest() -> None:
    assert engine_rows.band(20_000, 20_003) == 10
    assert engine_rows.band(20_000, 20_030) == 30
    assert engine_rows.band(2_001, 2_001) == 2
    assert engine_rows.band(0, 0) == 0


def test_a_fall_inside_the_band_passes_and_one_more_fails(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    grid = _floor(tmp_path, [1000, 1004, 1001])[1]
    assert _run(tmp_path, "check", _equal_run(tmp_path / "inside", 996, moved=8), grid) == 0
    assert _run(tmp_path, "check", _equal_run(tmp_path / "below", 995, moved=9), grid) == 1
    assert "facade: rows equal is 995, below its floor 996 (band 4)" in capsys.readouterr().err


def test_a_rise_of_more_than_the_band_fails_until_the_floor_is_written_again(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert engine_rows.CEILING_BANDS == 2
    grid = _floor(tmp_path, [1000, 1004, 1001])[1]
    assert _run(tmp_path, "check", _equal_run(tmp_path / "top", 1004), grid) == 0
    assert _run(tmp_path, "check", _equal_run(tmp_path / "lifted", 1005), grid) == 1
    assert "above 1004 (floor 996 + 2 x band 4)" in capsys.readouterr().err
    assert _floor(tmp_path, [1005])[0] == 0
    assert _floor_of(tmp_path) == [(1004, 1)]


def test_with_no_spread_a_lift_of_the_band_passes_and_one_more_fails(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    grid = _floor(tmp_path, [20_000, 20_000])[1]
    assert _floor_of(tmp_path) == [(19_990, 10)]
    assert _run(tmp_path, "check", _equal_run(tmp_path / "band", 20_010), grid) == 0
    assert _run(tmp_path, "check", _equal_run(tmp_path / "more", 20_011), grid) == 1
    assert "above 20010 (floor 19990 + 2 x band 10)" in capsys.readouterr().err


def test_write_refuses_a_spread_above_half_a_percent_and_keeps_the_baseline(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert _floor(tmp_path, [1000, 1006])[0] == 1
    assert "spreads from 1000 to 1006" in capsys.readouterr().err
    assert _floor_of(tmp_path) == []
    assert _floor(tmp_path, [1000, 1005])[0] == 0
    assert _floor_of(tmp_path) == [(995, 5)]


def test_a_baseline_without_a_floor_fails_a_facade_check(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    facade, grid = _base(tmp_path)
    baseline = tmp_path / "rows-baseline.tsv"
    kept = [row for row in engine_rows.read_baseline(baseline) if row.section != "floor"]
    engine_rows.write_baseline(baseline, kept)
    assert _run(tmp_path, "check", facade, grid) == 1
    assert "the baseline holds no floor on rows equal" in capsys.readouterr().err


def test_a_shape_that_moves_between_runs_falls_back_to_its_reason_count(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    grid = _grid(tmp_path / "base-grid.tsv", [("1:question", "rows equal", "-")])
    baseline = tmp_path / "rows-baseline.tsv"
    baseline.write_text(engine_rows.HEADER + "\n", encoding="utf-8")
    runs = [
        _facade(tmp_path / "one", [_block("rows differ", "value number", column="a")] * 2),
        _facade(tmp_path / "two", [_block("rows differ", "value number", column="b")]),
    ]
    argv = ["write", "--baseline", str(baseline), "--grid", str(grid)]
    assert engine_rows.main([*argv, "--facade", str(runs[0]), "--facade", str(runs[1])]) == 0
    assert "'value number' moves between runs, so its count gates it" in capsys.readouterr().out
    rows = engine_rows.read_baseline(baseline)
    assert not [row for row in rows if row.section == "shape"]
    assert ("differ", "facade", "value number", 2, 1) in rows
    other = [_block("rows differ", "value number", column="c")]
    assert _run(tmp_path, "check", _facade(tmp_path / "two-c", other * 2), grid) == 0
    assert _run(tmp_path, "check", _facade(tmp_path / "three-c", other * 3), grid) == 1
    assert "facade: 'value number' is 3, above its 2" in capsys.readouterr().err


def test_check_reads_each_facade_run_and_fails_when_one_fails(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    grid = _floor(tmp_path, [1000])[1]
    good = _equal_run(tmp_path / "good", 1000)
    low = _equal_run(tmp_path / "low", 990)
    baseline = str(tmp_path / "rows-baseline.tsv")
    argv = ["check", "--baseline", baseline, "--grid", str(grid), "--facade", str(good)]
    assert engine_rows.main(argv) == 0
    assert engine_rows.main([*argv, "--facade", str(low)]) == 1
    assert "FAIL run 2 facade: rows equal is 990, below its floor 999" in capsys.readouterr().err


def test_write_round_trips_the_shape_and_floor_rows(tmp_path: Path) -> None:
    facade, grid = _base(tmp_path)
    baseline = tmp_path / "rows-baseline.tsv"
    first = baseline.read_text(encoding="utf-8")
    assert "\nshape\tfacade\t" in first
    assert "\nfloor\tfacade\trows equal\t0\t1\n" in first
    assert _run(tmp_path, "write", facade, grid) == 0
    assert baseline.read_text(encoding="utf-8") == first


def test_equal_values_with_a_type_change_are_a_difference(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    facade, grid = _base(tmp_path)
    path = facade / "shadow-1.tsv"
    path.write_text(path.read_text().replace("types same", "types differ", 1))
    assert _run(tmp_path, "check", facade, grid) == 1
    assert "column types" in capsys.readouterr().err
    assert engine_rows.facade_compared(facade)[0].outcome == engine_rows.DIFFER


@pytest.mark.parametrize("command", ["write", "check"])
@pytest.mark.parametrize(
    "problem",
    [
        "absent",
        "empty",
        "grid",
        "header",
        "outcome",
        "truncated",
        "duplicate",
        "row count",
        "types",
    ],
)
def test_incomplete_evidence_cannot_pass_or_replace_a_baseline(
    tmp_path: Path, command: str, problem: str
) -> None:
    facade, grid = _base(tmp_path)
    baseline = tmp_path / "rows-baseline.tsv"
    expected = baseline.read_bytes()
    path = facade / "shadow-1.tsv"
    if problem == "absent":
        facade = tmp_path / "missing"
    elif problem == "empty":
        path.write_text("")
    elif problem == "grid":
        grid.write_text(engine_rows.GRID_HEADER + "\n")
    elif problem == "header":
        grid.write_text(grid.read_text().replace("shape", "counts", 1))
    elif problem == "outcome":
        grid.write_text(grid.read_text().replace("rows differ", "unknown"))
    elif problem == "truncated":
        path.write_text(path.read_text().removesuffix(".\n"))
    elif problem == "duplicate":
        path.write_text(
            path.read_text().replace("\n.\n", "\nC\trows equal\t-\ttypes same\t1\t1\t0\n.\n", 1)
        )
    elif problem == "row count":
        path.write_text(path.read_text().replace("types same\t1\t1", "types same\t1\t0", 1))
    elif problem == "types":
        path.write_text(path.read_text().replace("types same", "-", 1))
    assert _run(tmp_path, command, facade, grid) == 2
    assert baseline.read_bytes() == expected


def test_repeated_grid_keys_preserve_multiplicity(tmp_path: Path) -> None:
    facade, grid = _base(tmp_path)
    line = grid.read_text().splitlines()[1]
    grid.write_text(grid.read_text() + line + "\n")
    assert _run(tmp_path, "write", facade, grid) == 0
    grid.write_text(grid.read_text().removesuffix(line + "\n"))
    assert _run(tmp_path, "check", facade, grid) == 1


@pytest.mark.parametrize("command", ["check", "write"])
@pytest.mark.parametrize("replacement", [None, "3:question", "1:question"])
@pytest.mark.parametrize(
    ("outcome", "reason"),
    [("rows differ", "value text"), ("rows not compared", "function volatile")],
)
def test_record_every_grid_key_even_when_rows_are_not_equal(
    tmp_path: Path, command: str, replacement: str | None, outcome: str, reason: str
) -> None:
    facade, grid = _base(tmp_path)
    rows = [("1:question", "rows equal", "-"), ("2:question", outcome, reason)]
    assert _run(tmp_path, "write", facade, _grid(grid, rows * 2)) == 0
    path = tmp_path / "rows-baseline.tsv"
    saved = path.read_bytes()
    partial = rows + rows[:1]
    if replacement:
        partial.append((replacement, outcome, reason))
    assert _run(tmp_path, command, facade, _grid(grid, partial)) == 1
    assert path.read_bytes() == saved


def test_grid_changes_require_explicit_recording_and_allow_improvements(tmp_path: Path) -> None:
    facade, grid = _base(tmp_path)
    improved = [(key, "rows equal", "-") for key in ("1:question", "2:question")]
    assert _run(tmp_path, "check", facade, _grid(grid, improved)) == 0
    extra = _grid(grid, [*improved, ("3:question", "rows equal", "-")])
    assert _run(tmp_path, "check", facade, extra) == 1
    assert _run(tmp_path, "write", facade, extra) == 0
    assert _run(tmp_path, "check", facade, extra) == 0


def test_a_difference_cannot_move_to_a_previously_uncompared_key(tmp_path: Path) -> None:
    facade, grid = _base(tmp_path)
    rows = [
        ("1:question", "rows equal", "-"),
        ("2:question", "rows differ", "column types"),
        ("3:question", "rows not compared", "new plan run error"),
    ]
    assert _run(tmp_path, "write", facade, _grid(grid, rows)) == 0
    swapped = [rows[0], ("2:question", *rows[2][1:]), ("3:question", *rows[1][1:])]
    assert _run(tmp_path, "check", facade, _grid(grid, swapped)) == 1


def test_partial_baseline_cannot_drop_unresolved_keys(tmp_path: Path) -> None:
    facade, grid = _base(tmp_path)
    path = tmp_path / "rows-baseline.tsv"
    lines = path.read_text().splitlines(keepends=True)
    path.write_text("".join(line for line in lines if not line.startswith("different\t")))
    for command in ("check", "write"):
        assert _run(tmp_path, command, facade, grid) == 2


@pytest.mark.parametrize(
    ("outcome", "first", "second"),
    [
        ("rows differ", "column types", "row count new more"),
        ("rows not compared", "new plan run error", "new plan panic"),
    ],
)
def test_grid_reason_cannot_move_to_another_id(
    tmp_path: Path, outcome: str, first: str, second: str
) -> None:
    facade, grid = _base(tmp_path)
    original = [("1:question", outcome, first), ("2:question", outcome, second)]
    assert _run(tmp_path, "write", facade, _grid(grid, original)) == 0
    swapped = [("1:question", outcome, second), ("2:question", outcome, first)]
    assert _run(tmp_path, "check", facade, _grid(grid, swapped)) == 1
