from __future__ import annotations

import subprocess
import sys
from collections.abc import Callable
from pathlib import Path

import pytest

_REPO = Path(__file__).resolve().parents[3]
_SCRIPT = _REPO / "scripts" / "check_iceberg_vendor.py"
_ROOT = "vendor/iceberg-rust"


def _run(repo: Path, *arguments: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, str(_SCRIPT), "--repo", str(repo), *arguments],
        capture_output=True,
        text=True,
        check=False,
    )


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    root = tmp_path / _ROOT
    (root / "crates/iceberg/src").mkdir(parents=True)
    (root / "LICENSE").write_text("licence\n", encoding="utf-8")
    (root / "crates/iceberg/src/lib.rs").write_text("one\ntwo\n", encoding="utf-8")
    (root / "crates/iceberg/LICENSE").symlink_to("../../LICENSE")
    (tmp_path / ".gitignore").write_text(f"/{_ROOT}/target/\n", encoding="utf-8")
    for arguments in (("init", "-q"), ("add", "-A")):
        subprocess.run(["git", *arguments], cwd=tmp_path, check=True, capture_output=True)
    assert _run(tmp_path, "--write").returncode == 0
    return tmp_path


def _edit(root: Path) -> None:
    (root / "crates/iceberg/src/lib.rs").write_text("one\nTWO\n", encoding="utf-8")


def _delete(root: Path) -> None:
    (root / "crates/iceberg/src/lib.rs").unlink()


def _add(root: Path) -> None:
    (root / "crates/iceberg/src/extra.rs").write_text("three\n", encoding="utf-8")


def _make_executable(root: Path) -> None:
    (root / "crates/iceberg/src/lib.rs").chmod(0o755)


def _replace_link_with_a_copy(root: Path) -> None:
    link = root / "crates/iceberg/LICENSE"
    link.unlink()
    link.write_text("licence\n", encoding="utf-8")


def _empty_manifest(root: Path) -> None:
    (root / "MANIFEST.sha256").write_text("", encoding="utf-8")


def _repeat_a_row(root: Path) -> None:
    manifest = root / "MANIFEST.sha256"
    rows = manifest.read_text(encoding="utf-8").splitlines(keepends=True)
    manifest.write_text("".join([*rows, rows[0]]), encoding="utf-8")


def test_matching_tree_passes_with_counts(repo: Path) -> None:
    result = _run(repo)
    assert result.returncode == 0, result.stderr
    assert "3 files, 3 lines match" in result.stdout


@pytest.mark.parametrize(
    ("change", "finding"),
    [
        (_edit, "crates/iceberg/src/lib.rs: content or mode differs from the manifest"),
        (_delete, "crates/iceberg/src/lib.rs: in the manifest, not in the tree"),
        (_add, "crates/iceberg/src/extra.rs: in the tree, not in the manifest"),
        (_make_executable, "crates/iceberg/src/lib.rs: content or mode differs"),
        (_replace_link_with_a_copy, "crates/iceberg/LICENSE: content or mode differs"),
        (_empty_manifest, "MANIFEST.sha256: empty or lists a file twice"),
        (_repeat_a_row, "MANIFEST.sha256: empty or lists a file twice"),
    ],
)
def test_any_difference_fails_and_names_the_file(
    repo: Path, change: Callable[[Path], None], finding: str
) -> None:
    change(repo / _ROOT)
    result = _run(repo)
    assert result.returncode == 1
    assert finding in result.stderr


def test_missing_manifest_is_an_error(repo: Path) -> None:
    (repo / _ROOT / "MANIFEST.sha256").unlink()
    assert _run(repo).returncode == 2


def test_build_output_and_provenance_are_not_vendored_files(repo: Path) -> None:
    (repo / _ROOT / "target").mkdir()
    (repo / _ROOT / "target/output").write_text("x\n", encoding="utf-8")
    (repo / _ROOT / "PROVENANCE.md").write_text("# Provenance\n", encoding="utf-8")
    assert _run(repo).returncode == 0


def test_the_tree_matches_and_the_guard_is_wired_twice() -> None:
    assert _run(_REPO).returncode == 0
    command = "python3 scripts/check_iceberg_vendor.py\n"
    makefile = (_REPO / "Makefile").read_text(encoding="utf-8")
    assert f"check-iceberg-vendor:\n\t{command}" in makefile
    assert "ci: check-iceberg-vendor\n" in makefile
    workflow = (_REPO / ".github/workflows/ci.yml").read_text(encoding="utf-8")
    assert workflow.count(f"run: {command}") == 1
