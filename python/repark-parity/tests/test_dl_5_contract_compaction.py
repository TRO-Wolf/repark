"""DL-5: validate the delivery documents and retain historical evidence."""

from __future__ import annotations

import importlib.util
import sys
import tomllib
from pathlib import Path
from types import ModuleType

_REPO = Path(__file__).resolve().parents[3]
_SCRIPTS = _REPO / "scripts"
_STATUS = _REPO / "STATUS.md"


def _load(name: str) -> ModuleType:
    """Load a scripts/ module by file name."""
    specification = importlib.util.spec_from_file_location(name, _SCRIPTS / f"{name}.py")
    assert specification is not None and specification.loader is not None
    module = importlib.util.module_from_spec(specification)
    sys.modules[f"dl5_{name}"] = module
    specification.loader.exec_module(module)
    return module


def test_current_milestone_keeps_the_forward_path() -> None:
    """Check agreement without fixing the next delivery milestone in a test."""
    checker = _load("check_manifest")
    manifest = tomllib.loads((_REPO / "repo-manifest.toml").read_text(encoding="utf-8"))
    project = manifest["project"]
    assert checker.check_status_agreement(project, _STATUS) == []
    stale = dict(project, phase="nonexistent")
    assert checker.check_status_agreement(stale, _STATUS)
    roadmap = (_REPO / manifest["documentation"]["roadmap"]).read_text(encoding="utf-8")
    assert any(line.startswith(f"## {project['phase']} ") for line in roadmap.splitlines())


def test_delivery_documents_are_required_and_nonempty(tmp_path: Path) -> None:
    """A missing index entry, missing file or blank placeholder must fail the manifest."""
    checker = _load("check_manifest")
    manifest = tomllib.loads((_REPO / "repo-manifest.toml").read_text(encoding="utf-8"))
    assert checker.check_documentation(manifest) == []
    documents = manifest["documentation"]
    for key in ("readme", "project", "roadmap", "status", "architecture"):
        partial = documents.copy()
        del partial[key]
        assert checker.check_documentation({"documentation": partial})
        path = tmp_path / key
        partial[key] = str(path)
        assert checker.check_documentation({"documentation": partial})
        path.write_text("  \n", encoding="utf-8")
        assert checker.check_documentation({"documentation": partial})
        path.write_bytes(b"\xff")
        assert checker.check_documentation({"documentation": partial})


def test_status_no_longer_pastes_the_h2_wave_diary() -> None:
    """pins: dl-5-contract-compaction/C-002 — the diary already has archived homes."""
    text = _STATUS.read_text(encoding="utf-8")
    assert "Y-wave PRs" not in text
    assert "Z-wave PRs" not in text
    assert "W-wave PRs" not in text
    archive = _REPO / "task/ledgers/archive/2026-08"
    for name in (
        "2026-08-13-z5-landing-increment-ledger.md",
        "2026-08-13-w5-z-landing-ledger.md",
        "2026-08-13-v5-w-landing-ledger.md",
        "2026-08-13-s5-v-landing-ledger.md",
    ):
        assert (archive / name).is_file(), name


def test_status_ceiling_ratcheted_down() -> None:
    """pins: dl-5-contract-compaction/C-003 — the STATUS ratchet moved with the trim."""
    gate = _load("check_docs_compaction")
    status_ceiling = gate.CEILINGS["STATUS.md"]
    assert status_ceiling < 31_000
    assert _STATUS.stat().st_size <= status_ceiling


def test_dl_5_left_the_slate_at_departure() -> None:
    """pins: dl-5-contract-compaction/C-012 — the row DL-5 held is gone with its departure.

    C-012 pinned DL-5 at slate row 2 while the unit was in flight. Its departure
    (run at PROC-1's pickup, 2026-08-25, because #243 merged without it) files the
    ledger under ``completed/`` and compacts the row and its reasoning block off
    the slate; the pin turns over with it so the slate cannot be a queue with a
    merged unit still on it (the DL-4 gate rule).
    """
    slate = (_REPO / "briefs/next-sequence.md").read_text(encoding="utf-8")
    assert "**DL-5**" not in slate
    assert "<!-- unit id=dl-5" not in slate
    assert not (_REPO / "task/ledgers/staging/dl-5-contract-compaction-ledger.md").exists()
    filed = _REPO / "task/ledgers/completed/dl-5-contract-compaction-ledger.md"
    archived = list((_REPO / "task/ledgers/archive").glob("*/*dl-5-contract-compaction-ledger.md"))
    assert filed.exists() or archived
