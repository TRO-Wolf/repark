from __future__ import annotations

import importlib
import subprocess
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


run_doctests = _load("run_doctests")
check_crate_dag = _load("check_crate_dag")
EXCLUDES = tuple(check_crate_dag.engine_exclude_arguments())


class _Recorder:
    def __init__(self) -> None:
        self.calls: list[tuple[tuple[str, ...], Path]] = []

    def __call__(
        self, command: tuple[str, ...], cwd: Path, check: bool
    ) -> subprocess.CompletedProcess[bytes]:
        self.calls.append((tuple(command), cwd))
        return subprocess.CompletedProcess(command, 0)


def _seed(root: Path, source: str, relative: str = "crates/seeded/src/lib.rs") -> Path:
    path = root / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(source, encoding="utf-8")
    return path


def test_the_tree_holds_no_doctest() -> None:
    found, scanned = run_doctests._find_doctest(_REPO)
    assert found is None
    assert scanned > 1000


def test_a_seeded_fence_runs_the_doctests_and_names_the_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _seed(tmp_path, "pub fn f() {}\n", "crates/clean/src/lib.rs")
    _seed(tmp_path, "/// Adds.\n///\n/// ```\n/// assert_eq!(1 + 1, 2);\n/// ```\npub fn f() {}\n")
    recorder = _Recorder()
    monkeypatch.setattr(run_doctests.subprocess, "run", recorder)
    assert run_doctests._main(tmp_path) == 0
    command = ("cargo", "test", "--locked", "--workspace", *EXCLUDES, "--doc")
    assert recorder.calls == [(command, tmp_path)]
    assert "crates/seeded/src/lib.rs:3 holds a Rust code fence" in capsys.readouterr().out


def test_a_tree_without_doctests_never_calls_cargo(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _seed(tmp_path, "/// Plain prose.\n///\n/// ```text\n/// not rust\n/// ```\npub fn f() {}\n")
    recorder = _Recorder()
    monkeypatch.setattr(run_doctests.subprocess, "run", recorder)
    assert run_doctests._main(tmp_path) == 0
    assert recorder.calls == []
    assert "no doctest in 1 Rust files under crates/" in capsys.readouterr().out


@pytest.mark.parametrize(
    ("info", "is_doctest"),
    [
        ("", True),
        ("rust", True),
        ("rust,ignore", True),
        ("ignore", True),
        ("no_run", True),
        ("should_panic", True),
        ("compile_fail,E0277", True),
        ("edition2021", True),
        ("text", False),
        ("sql", False),
        ("python", False),
        ("text,rust", True),
    ],
)
def test_a_fence_runs_the_doctests_exactly_when_rustdoc_reads_it_as_rust(
    tmp_path: Path, info: str, is_doctest: bool
) -> None:
    _seed(tmp_path, f"//! Crate.\n//!\n//! ```{info}\n//! body\n//! ```\n")
    found, _ = run_doctests._find_doctest(tmp_path)
    assert (found is not None) is is_doctest


@pytest.mark.parametrize(
    ("source", "line"),
    [
        ("/// Example:\n///\n///     let x = 1;\npub fn f() {}\n", 3),
        ("/// ~~~\n/// let x = 1;\n/// ~~~\npub fn f() {}\n", 1),
        ("/// ```text\n/// x\n/// ```\n///     let y = 2;\npub fn f() {}\n", 4),
        ('#![doc = include_str!("../README.md")]\n', 1),
        ("/** Adds.\n```\nlet x = 1;\n```\n*/\npub fn f() {}\n", 1),
        ("/*! Crate docs. */\n", 1),
    ],
)
def test_every_rustdoc_test_form_is_found(tmp_path: Path, source: str, line: int) -> None:
    _seed(tmp_path, source)
    found, _ = run_doctests._find_doctest(tmp_path)
    assert found is not None
    assert (found.path, found.line) == ("crates/seeded/src/lib.rs", line)


@pytest.mark.parametrize(
    "source",
    [
        'fn q() -> &\'static str {\n    "SELECT 1 /*! hint */, 2"\n}\n',
        'const A: &str = "#[doc = x]";\n',
        "//// ```\n//// not a doc comment\n//// ```\n",
        "/// ```text\n/// x\n/// ```\n/// prose\n///     a continued paragraph line\n",
    ],
)
def test_strings_comments_and_prose_do_not_run_the_doctests(tmp_path: Path, source: str) -> None:
    _seed(tmp_path, source)
    found, _ = run_doctests._find_doctest(tmp_path)
    assert found is None


def test_an_engine_crate_doctest_is_not_the_old_jobs(tmp_path: Path) -> None:
    fence = "/// Adds.\n///\n/// ```\n/// assert_eq!(1 + 1, 2);\n/// ```\npub fn f() {}\n"
    _seed(tmp_path, fence, "crates/repark-types/src/lib.rs")
    found, scanned = run_doctests._find_doctest(tmp_path)
    assert (found, scanned) == (None, 0)
    _seed(tmp_path, fence, "crates/repark-core/src/lib.rs")
    found, scanned = run_doctests._find_doctest(tmp_path)
    assert found is not None
    assert (found.path, scanned) == ("crates/repark-core/src/lib.rs", 1)
