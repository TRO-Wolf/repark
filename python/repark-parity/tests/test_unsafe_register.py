from __future__ import annotations

import subprocess
import sys
from pathlib import Path

import pytest

_REPO = Path(__file__).resolve().parents[3]
_SCRIPT = _REPO / "scripts" / "check_unsafe_register.py"
_HEADER = "| File | Function | Condition |\n|---|---|---|\n"

_LIB = """
pub fn plain() -> u8 {
    7
}

pub fn reads(pointer: *const u8) -> u8 {
    unsafe { *pointer }
}

#[cfg(test)]
mod tests {
    #[test]
    fn inline_test_code_is_not_scanned() {
        let value = 1u8;
        assert_eq!(unsafe { *(&value as *const u8) }, 1);
    }
}
"""


def _run(repo: Path) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, str(_SCRIPT), "--repo", str(repo)],
        capture_output=True,
        text=True,
        check=False,
    )


def _write(root: Path, name: str, text: str) -> None:
    path = root / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


def _register(*rows: str) -> str:
    return "# Register\n\n" + _HEADER + "".join(f"{row}\n" for row in rows)


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    _write(tmp_path, "crates/ffi/Cargo.toml", '[package]\nname = "ffi"\n')
    _write(tmp_path, "crates/ffi/src/lib.rs", _LIB)
    _write(
        tmp_path,
        "crates/ffi/UNSAFE.md",
        _register("| `src/lib.rs` | `reads` | `pointer` is valid for a read of one byte |"),
    )
    _write(tmp_path, "crates/clean/Cargo.toml", '[package]\nname = "clean"\n')
    _write(tmp_path, "crates/clean/src/lib.rs", "pub fn clean() {}\n")
    _write(tmp_path, "vendor/iceberg-rust/crates/io/Cargo.toml", '[package]\nname = "io"\n')
    _write(tmp_path, "vendor/iceberg-rust/crates/io/src/lib.rs", "pub fn io() {}\n")
    subprocess.run(["git", "init", "-q"], cwd=tmp_path, check=True, capture_output=True)
    return tmp_path


def test_registered_unsafe_code_passes(repo: Path) -> None:
    result = _run(repo)
    assert result.returncode == 0, result.stderr
    assert "crates/ffi 1" in result.stdout


def test_an_unregistered_unsafe_block_fails(repo: Path) -> None:
    _write(
        repo, "crates/ffi/src/extra.rs", "pub fn more(p: *const u8) -> u8 {\n    unsafe { *p }\n}\n"
    )
    _write(repo, "crates/ffi/src/lib.rs", "mod extra;\n" + _LIB)
    result = _run(repo)
    assert result.returncode == 1
    assert "crates/ffi/src/extra.rs: 1 unsafe in `more` (lines 2) not registered" in result.stderr


def test_a_second_block_in_a_registered_function_fails(repo: Path) -> None:
    text = _LIB.replace("unsafe { *pointer }", "unsafe { *pointer } + unsafe { *pointer }")
    _write(repo, "crates/ffi/src/lib.rs", text)
    result = _run(repo)
    assert result.returncode == 1
    assert "1 unsafe in `reads`" in result.stderr


def test_a_stale_row_fails(repo: Path) -> None:
    _write(
        repo,
        "crates/ffi/UNSAFE.md",
        _register(
            "| `src/lib.rs` | `reads` | `pointer` is valid for a read of one byte |",
            "| `src/lib.rs` | `plain` | nothing |",
        ),
    )
    result = _run(repo)
    assert result.returncode == 1
    assert "1 row(s) for `plain` in src/lib.rs (lines 6) point at no unsafe code" in result.stderr


def test_a_row_for_a_missing_file_fails(repo: Path) -> None:
    _write(
        repo,
        "crates/ffi/UNSAFE.md",
        _register(
            "| `src/lib.rs` | `reads` | valid pointer |",
            "| `src/gone.rs` | `reads` | valid pointer |",
        ),
    )
    result = _run(repo)
    assert result.returncode == 1
    assert "in src/gone.rs (lines 6) point at no unsafe code" in result.stderr


def test_unsafe_code_in_a_vendored_crate_without_a_register_fails(repo: Path) -> None:
    _write(
        repo,
        "vendor/iceberg-rust/crates/io/src/lib.rs",
        "pub fn io(b: &[u8]) -> &str {\n    unsafe { std::str::from_utf8_unchecked(b) }\n}\n",
    )
    result = _run(repo)
    assert result.returncode == 1
    assert "vendor/iceberg-rust/crates/io/src/lib.rs: 1 unsafe in `io`" in result.stderr


@pytest.mark.parametrize(
    "text",
    [
        "// unsafe { }\npub fn f() {}\n",
        "/* unsafe /* nested unsafe */ unsafe */\npub fn f() {}\n",
        'pub fn f() -> &\'static str {\n    "unsafe { }"\n}\n',
        'pub fn f() -> &\'static str {\n    r#"unsafe " { "#\n}\n',
        "pub fn f() -> char {\n    '\"'\n}\npub fn g() -> &'static str {\n    \"unsafe\"\n}\n",
        "/// unsafe in a doc comment\npub fn f<'a>(x: &'a u8) -> &'a u8 {\n    x\n}\n",
    ],
)
def test_comments_and_literals_are_not_code(repo: Path, text: str) -> None:
    _write(repo, "crates/clean/src/lib.rs", text)
    result = _run(repo)
    assert result.returncode == 0, result.stderr


def test_test_modules_are_not_scanned(repo: Path) -> None:
    _write(repo, "crates/clean/src/lib.rs", "#[cfg(test)]\nmod checks;\npub fn clean() {}\n")
    _write(repo, "crates/clean/src/checks.rs", "mod deeper;\nfn a() { unsafe {} }\n")
    _write(repo, "crates/clean/src/checks/deeper.rs", "fn b() { unsafe {} }\n")
    _write(repo, "crates/clean/src/gated.rs", "#![cfg(test)]\nfn c() { unsafe {} }\n")
    _write(repo, "crates/clean/tests/outside.rs", "fn d() { unsafe {} }\n")
    _write(
        repo,
        "crates/ffi/src/lib.rs",
        _LIB + '#[cfg(all(test, feature = "x"))]\nfn e() { unsafe {} }\n',
    )
    result = _run(repo)
    assert result.returncode == 0, result.stderr


def test_a_test_gate_inside_an_inline_module_does_not_hide_a_file_of_that_name(repo: Path) -> None:
    _write(
        repo,
        "crates/clean/src/lib.rs",
        "mod shared;\nmod outer {\n    #[cfg(test)]\n    mod shared;\n}\n",
    )
    _write(repo, "crates/clean/src/shared.rs", "fn a() { unsafe {} }\n")
    result = _run(repo)
    assert result.returncode == 1
    assert "crates/clean/src/shared.rs: 1 unsafe in `a`" in result.stderr


def test_code_that_also_builds_outside_tests_is_scanned(repo: Path) -> None:
    _write(
        repo,
        "crates/clean/src/lib.rs",
        '#[cfg(any(test, feature = "test-support"))]\npub fn helper() { unsafe {} }\n',
    )
    result = _run(repo)
    assert result.returncode == 1
    assert "1 unsafe in `helper`" in result.stderr


def test_a_test_gate_on_a_field_does_not_hide_the_code_after_it(repo: Path) -> None:
    _write(
        repo,
        "crates/clean/src/lib.rs",
        "pub struct S {\n    #[cfg(test)]\n    a: u8,\n    b: u8,\n}\n"
        "pub fn after(p: *const u8) -> u8 {\n    unsafe { *p }\n}\n",
    )
    result = _run(repo)
    assert result.returncode == 1
    assert "1 unsafe in `after` (lines 7)" in result.stderr


def test_unsafe_functions_and_impls_are_named(repo: Path) -> None:
    _write(
        repo,
        "crates/clean/src/lib.rs",
        "pub struct S(*const u8);\nunsafe impl<T> Send for S {}\n"
        "pub unsafe fn raw(p: *const u8) -> u8 {\n    unsafe { *p }\n}\n",
    )
    _write(
        repo,
        "crates/clean/UNSAFE.md",
        _register(
            "| `src/lib.rs` | `impl Send for S` | `S` owns no thread-bound state |",
            "| `src/lib.rs` | `raw` | `p` is valid for a read |",
            "| `src/lib.rs` | `raw` | the caller of `raw` keeps `p` valid |",
        ),
    )
    result = _run(repo)
    assert result.returncode == 0, result.stderr


@pytest.mark.parametrize(
    ("register", "message"),
    [
        ("# Register\n\nNo table.\n", "no register table"),
        ("# Register\n\n" + _HEADER, "a register without rows"),
        ("| File | Function |\n|---|---|\n", "the table header must be"),
        (
            _register("| `src/lib.rs` | `reads` |  |"),
            "a row needs a file, a function and a condition",
        ),
    ],
)
def test_a_malformed_register_fails(repo: Path, register: str, message: str) -> None:
    _write(repo, "crates/ffi/UNSAFE.md", register)
    result = _run(repo)
    assert result.returncode == 1
    assert message in result.stderr


def test_the_repository_register_matches_its_code() -> None:
    result = _run(_REPO)
    assert result.returncode == 0, result.stderr
