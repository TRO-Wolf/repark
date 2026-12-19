from __future__ import annotations

import re
from pathlib import Path

_REPO = Path(__file__).resolve().parents[3]


def test_immediate_gate_is_narrow_and_cap_1_remains_wired() -> None:
    """pins: pr-247-revalidation/C-002, C-005, C-007."""
    makefile = (_REPO / "Makefile").read_text(encoding="utf-8")
    ci_line = next(line for line in makefile.splitlines() if line.startswith("ci: "))
    workflow = (_REPO / ".github/workflows/ci.yml").read_text(encoding="utf-8")
    assert "check-manifest" in ci_line
    assert "run: ./scripts/check_manifest.sh" in workflow
    assert "check-model-ban" in ci_line
    assert "run: python3 scripts/check_model_ban.py" in workflow
    assert "check-comment-density" not in makefile
    assert not (_REPO / "scripts/check_comment_density.py").exists()
    assert not (_REPO / "scripts/comment_ceilings.json").exists()
    assert "check-rust-file-size" in ci_line
    assert "check-lib-py" in ci_line
    rust_gate = (_REPO / "scripts/check_rust_file_size.py").read_text(encoding="utf-8")
    python_gate = (_REPO / "scripts/check_lib_py.py").read_text(encoding="utf-8")
    declaration = r"DEFAULT_CEILING(?:: int)? = 1_?000"
    assert re.search(declaration, rust_gate) is not None
    assert re.search(declaration, python_gate) is not None


def test_pr247_record_is_filed_once() -> None:
    """Keep the revalidation record reachable in its lifecycle bin."""
    name = "pr-247-revalidation-ledger.md"
    live = [
        _REPO / "task/ledgers/staging" / name,
        _REPO / "task/ledgers/completed" / name,
    ]
    archived = sorted((_REPO / "task/ledgers/archive").glob(f"*/*-{name}"))
    ledgers = [ledger for ledger in (*live, *archived) if ledger.is_file()]
    assert len(ledgers) == 1, ledgers
    ledger_map = ledgers[0].parent / "map.md"
    assert ledgers[0].name in ledger_map.read_text(encoding="utf-8")
