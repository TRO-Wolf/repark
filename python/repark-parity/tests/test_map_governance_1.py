"""Map size limits, baseline updates and lockstep warnings."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

_REPO = Path(__file__).resolve().parents[3]


def _git(repo: Path, *args: str) -> str:
    return subprocess.run(
        ["git", "-C", str(repo), *args], capture_output=True, check=True, text=True
    ).stdout


def _write(repo: Path, path: str, text: str) -> None:
    target = repo / path
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(text, encoding="utf-8")


_SIZE = _REPO / "scripts" / "check_map_size.py"
_GUARD = _REPO / "scripts" / "check_map_md.sh"


def _size_repo(tmp_path: Path, table: str) -> Path:
    repo = tmp_path / "sized"
    _git(repo.parent, "init", "-q", "-b", "main", str(repo))
    source = _SIZE.read_text(encoding="utf-8")
    start = source.index("\nEXCEPTIONS: dict[str, tuple[int, int]] = {") + 1
    end = source.index("\n}\n", start) + 3
    _write(repo, "scripts/check_map_size.py", source[:start] + table + source[end:])
    _write(repo, "map.md", "# root\n")
    _write(repo, "big/map.md", "".join(f"- row {n}\n" for n in range(250)))
    for exempt in ("staging", "completed", "archive"):
        _write(repo, f"task/ledgers/{exempt}/map.md", f"# {exempt}\n")
    return repo


def _size(repo: Path, *args: str) -> subprocess.CompletedProcess[str]:
    _git(repo, "add", "-A")
    return subprocess.run(
        [sys.executable, str(repo / "scripts" / "check_map_size.py"), "--repo", str(repo), *args],
        capture_output=True,
        text=True,
        check=False,
    )


def _big_bytes() -> int:
    return len("".join(f"- row {n}\n" for n in range(250)).encode())


def _table(rows: str) -> str:
    return "EXCEPTIONS: dict[str, tuple[int, int]] = {\n" + rows + "}\n"


def test_map_over_the_line_ceiling_goes_red(tmp_path: Path) -> None:
    repo = _size_repo(tmp_path, _table(""))
    result = _size(repo)
    assert result.returncode == 1
    assert "ERROR: big/map.md is 250 lines" in result.stderr


def test_map_over_the_byte_ceiling_goes_red(tmp_path: Path) -> None:
    repo = _size_repo(tmp_path, _table(""))
    _write(repo, "big/map.md", "x" * 16385 + "\n")
    result = _size(repo)
    assert result.returncode == 1
    assert "ERROR: big/map.md is 1 lines and 16386 bytes" in result.stderr


def test_excepted_map_at_its_baseline_is_green(tmp_path: Path) -> None:
    repo = _size_repo(tmp_path, _table(f'    "big/map.md": (250, {_big_bytes()}),\n'))
    result = _size(repo)
    assert result.returncode == 0, result.stderr
    assert "5 maps clean" in result.stdout
    assert "1 exceptions, 3 exempt" in result.stdout


def test_excepted_map_that_grows_goes_red(tmp_path: Path) -> None:
    repo = _size_repo(tmp_path, _table(f'    "big/map.md": (250, {_big_bytes()}),\n'))
    _write(repo, "big/map.md", "".join(f"- row {n}\n" for n in range(250)) + "- one more\n")
    result = _size(repo)
    assert result.returncode == 1
    assert "ERROR: big/map.md grew to 251 lines" in result.stderr
    assert _size(repo, "--update-baselines").returncode == 1
    assert f'"big/map.md": (250, {_big_bytes()}),' in (
        repo / "scripts/check_map_size.py"
    ).read_text(encoding="utf-8")


def test_excepted_map_that_grows_in_bytes_alone_goes_red(tmp_path: Path) -> None:
    repo = _size_repo(tmp_path, _table(f'    "big/map.md": (250, {_big_bytes()}),\n'))
    _write(repo, "big/map.md", "".join(f"- row {n}\n" for n in range(249)) + "- row 2499\n")
    result = _size(repo)
    assert result.returncode == 1
    assert f"ERROR: big/map.md grew to 250 lines and {_big_bytes() + 1} bytes" in result.stderr


def test_excepted_map_that_grows_in_lines_alone_goes_red(tmp_path: Path) -> None:
    repo = _size_repo(tmp_path, _table(f'    "big/map.md": (250, {_big_bytes()}),\n'))
    longer = "".join(f"- row {n}\n" for n in range(249)) + "\n\n"
    assert len(longer.encode()) < _big_bytes()
    _write(repo, "big/map.md", longer)
    result = _size(repo)
    assert result.returncode == 1
    assert "ERROR: big/map.md grew to 251 lines" in result.stderr


def test_excepted_map_that_shrinks_is_green_without_a_row_edit(tmp_path: Path) -> None:
    row = f'    "big/map.md": (250, {_big_bytes()}),\n'
    repo = _size_repo(tmp_path, _table(row))
    _write(repo, "big/map.md", "".join(f"- row {n}\n" for n in range(249)))
    result = _size(repo)
    assert result.returncode == 0, result.stderr
    assert "1 exceptions" in result.stdout
    assert row in (repo / "scripts/check_map_size.py").read_text(encoding="utf-8")


def test_excepted_map_that_shrinks_ratchets_down(tmp_path: Path) -> None:
    repo = _size_repo(tmp_path, _table(f'    "big/map.md": (250, {_big_bytes()}),\n'))
    shrunk = "".join(f"- row {n}\n" for n in range(240))
    _write(repo, "big/map.md", shrunk)
    assert _size(repo).returncode == 0
    updated = _size(repo, "--update-baselines")
    assert updated.returncode == 0, updated.stderr
    script = (repo / "scripts/check_map_size.py").read_text(encoding="utf-8")
    assert f'    "big/map.md": (240, {len(shrunk.encode())}),\n' in script
    assert _size(repo).returncode == 0


def test_excepted_map_within_both_ceilings_retires_its_row(tmp_path: Path) -> None:
    repo = _size_repo(tmp_path, _table(f'    "big/map.md": (250, {_big_bytes()}),\n'))
    _write(repo, "big/map.md", "# small\n")
    assert _size(repo).returncode == 0
    assert _size(repo, "--update-baselines").returncode == 0
    script = (repo / "scripts/check_map_size.py").read_text(encoding="utf-8")
    assert "EXCEPTIONS: dict[str, tuple[int, int]] = {}\n" in script
    assert _size(repo).returncode == 0
    assert _size(repo, "--update-baselines").returncode == 0


def test_update_refuses_a_new_violator(tmp_path: Path) -> None:
    repo = _size_repo(tmp_path, _table(""))
    result = _size(repo, "--update-baselines")
    assert result.returncode == 1
    assert "REFUSED: big/map.md: 250 lines" in result.stderr
    assert "EXCEPTIONS: dict[str, tuple[int, int]] = {\n}\n" in (
        repo / "scripts/check_map_size.py"
    ).read_text(encoding="utf-8")


def test_stale_and_hollow_rows_go_red(tmp_path: Path) -> None:
    rows = f'    "big/map.md": (250, {_big_bytes()}),\n    "gone/map.md": (300, 1),\n'
    repo = _size_repo(tmp_path, _table(rows + '    "map.md": (7, 7),\n'))
    result = _size(repo)
    assert result.returncode == 1
    assert "EXCEPTIONS key is no tracked map: gone/map.md" in result.stderr
    assert "map.md: baseline (7, 7) is within both ceilings" in result.stderr


def test_real_table_is_clean_on_the_tree() -> None:
    result = subprocess.run(
        [sys.executable, str(_SIZE)], capture_output=True, text=True, check=False
    )
    assert result.returncode == 0, result.stderr


def test_lockstep_branch_mode_warns_with_the_advisory_note(tmp_path: Path) -> None:
    repo = tmp_path / "lockstep"
    _git(tmp_path, "init", "-q", "-b", "main", str(repo))
    _write(repo, "pkg/mod.rs", "fn a() {}\n")
    _write(repo, "pkg/map.md", "# pkg\n")
    _git(repo, "add", "-A")
    _git(repo, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-q", "-m", "base")
    base = _git(repo, "rev-parse", "HEAD").strip()
    _write(repo, "pkg/new.rs", "fn b() {}\n")
    _git(repo, "add", "-A")
    _git(repo, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-q", "-m", "work")
    result = subprocess.run(
        ["bash", str(_GUARD), "--base", base], capture_output=True, text=True, check=False, cwd=repo
    )
    assert result.returncode == 0
    lines = result.stderr.splitlines()
    assert lines[0] == "WARNING: pkg/map.md was not updated on this branch (map.md lockstep rule)."
    assert lines[-1].startswith("note: map.md lockstep is advisory")
    assert "ERROR" not in result.stderr


def test_the_ledger_bin_maps_are_exempt_from_the_ratchet(tmp_path: Path) -> None:
    repo = _size_repo(tmp_path, _table(f'    "big/map.md": (250, {_big_bytes()}),\n'))
    for exempt in ("staging", "completed", "archive"):
        _write(repo, f"task/ledgers/{exempt}/map.md", "".join(f"- r{n}\n" for n in range(3000)))
    result = _size(repo)
    assert result.returncode == 0, result.stderr
    assert _size(repo, "--update-baselines").returncode == 0
    script = (repo / "scripts/check_map_size.py").read_text(encoding="utf-8")
    table = script.split("\nEXCEPTIONS: dict[str, tuple[int, int]] = {", 1)[1].split("\n}\n", 1)[0]
    assert "task/ledgers" not in table


def test_the_exempt_list_names_tracked_maps_only(tmp_path: Path) -> None:
    repo = _size_repo(tmp_path, _table(f'    "big/map.md": (250, {_big_bytes()}),\n'))
    (repo / "task/ledgers/archive/map.md").unlink()
    result = _size(repo)
    assert result.returncode == 1
    assert "EXEMPT key is no tracked map: task/ledgers/archive/map.md" in result.stderr


def test_ci_runs_the_map_size_ratchet_and_make_ci_lists_it() -> None:
    workflow = (_REPO / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    guards = workflow.split("\n  guards:", 1)[1]
    step = guards.split("- name: map.md size ratchet guard (check_map_size)", 1)[1]
    run_line = next(line for line in step.splitlines() if line.strip().startswith("run:"))
    assert run_line.strip() == "run: python3 scripts/check_map_size.py"
    makefile = (_REPO / "Makefile").read_text(encoding="utf-8")
    ci_line = next(line for line in makefile.splitlines() if line.startswith("ci:"))
    assert " check-map-size " in ci_line
    lines = [line.strip() for line in makefile.splitlines()]
    assert "python3 scripts/check_map_size.py" in lines


def test_lockstep_refuses_a_bad_base_ref(tmp_path: Path) -> None:
    repo = tmp_path / "badref"
    _git(tmp_path, "init", "-q", "-b", "main", str(repo))
    result = subprocess.run(
        ["bash", str(_GUARD), "--base", "no-such-ref"],
        capture_output=True,
        text=True,
        check=False,
        cwd=repo,
    )
    assert result.returncode == 2
    assert "--base no-such-ref is not a commit" in result.stderr


def test_size_ratchet_exempts_the_archive_month_maps(tmp_path: Path) -> None:
    repo = _size_repo(tmp_path, _table(f'    "big/map.md": (250, {_big_bytes()}),\n'))
    month = "task/ledgers/archive/2026-10/map.md"
    _write(repo, month, "".join(f"- r{n}\n" for n in range(3000)))
    _write(
        repo, "task/ledgers/archive/2026-10/deeper/map.md", "".join(f"- r{n}\n" for n in range(300))
    )
    result = _size(repo)
    assert result.returncode == 1
    assert "task/ledgers/archive/2026-10/deeper/map.md is 300 lines" in result.stderr
    assert month not in result.stderr
    (repo / "task/ledgers/archive/2026-10/deeper/map.md").unlink()
    assert _size(repo).returncode == 0
