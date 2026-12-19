"""Source guards and archived review evidence for PR 244."""

from __future__ import annotations

import re
from pathlib import Path

_REPO = Path(__file__).resolve().parents[3]
_EVIDENCE = _REPO / "task/mw-6-critic-evidence"
_HANDOFF = _REPO / "task/roadmap/mid-term/iceberg-rust-handoff-2026-08-23.md"
_LEDGER_NAME = "pr-244-revalidation-ledger.md"
_STAGING_MAP = _REPO / "task/ledgers/staging/map.md"
_COMPLETED_MAP = _REPO / "task/ledgers/completed/map.md"
_ARCHIVE = _REPO / "task/ledgers/archive"
_TEST_MAP = _REPO / "python/repark-parity/tests/map.md"


def _ledger_and_map(name: str) -> tuple[Path, Path]:
    """Return one ledger and the map for its current lifecycle bin."""
    live = [_STAGING_MAP.parent / name, _COMPLETED_MAP.parent / name]
    archived = sorted(_ARCHIVE.glob(f"*/*-{name}"))
    existing = [ledger for ledger in (*live, *archived) if ledger.is_file()]
    assert len(existing) == 1, existing
    ledger = existing[0]
    ledger_map = ledger.parent / "map.md"
    assert ledger.name in ledger_map.read_text(encoding="utf-8")
    return ledger, ledger_map


def _revalidation_ledger_and_map() -> tuple[Path, Path]:
    """Return the PR-244 ledger and its current lifecycle map."""
    return _ledger_and_map(_LEDGER_NAME)


def test_current_main_source_size_and_map_guards_remain_bound() -> None:
    """pins: pr-244-revalidation/C-001 — source-size and map gates remain in `make ci`."""
    makefile = (_REPO / "Makefile").read_text(encoding="utf-8")
    for target in ("check-lib-py", "check-rust-file-size", "check-map-sync"):
        assert target in makefile, target
    assert "test_proc_1_tiered_review.py" in _TEST_MAP.read_text(encoding="utf-8")
    _revalidation_ledger_and_map()


def test_revalidation_scope_has_a_pin_for_every_clause() -> None:
    """pins: pr-244-revalidation/C-006 — the ledger cites every frozen clause."""
    ledger, _map = _revalidation_ledger_and_map()
    text = ledger.read_text(encoding="utf-8")
    for number in range(1, 8):
        assert f"pins: pr-244-revalidation/C-{number:03}" in text


def test_revalidation_ledger_turns_over_with_its_map() -> None:
    """pins: pr-244-revalidation/C-007 — one record is linked by its lifecycle map."""
    ledger, ledger_map = _revalidation_ledger_and_map()
    assert ledger.parent == ledger_map.parent
    tests_map = _TEST_MAP.read_text(encoding="utf-8")
    assert "test_proc_1_tiered_review.py" in tests_map
    assert "PR-244" in tests_map


def test_proc1_lifecycle_map_records_the_filed_attestation() -> None:
    """pins: proc-1-tiered-review/C-001
    pins: pr-244-revalidation/C-007 — the lifecycle map does not claim review is pending.
    """
    ledger, ledger_map = _ledger_and_map("proc-1-tiered-review-ledger.md")
    text = ledger_map.read_text(encoding="utf-8")
    start = text.index(f"[{ledger.name}]")
    boundaries = [
        position
        for marker in ("\n- [", "\n## Pointers")
        if (position := text.find(marker, start + 1)) >= 0
    ]
    end = min(boundaries)
    row = text[start:end]
    assert "attestation is pending" not in row
    if ledger.parent.parent == _ARCHIVE:
        assert "COVERAGE_ATTESTATION:" in ledger.read_text(encoding="utf-8")
    else:
        assert "filed coverage attestation" in row


def test_mw6_evidence_is_home_and_excluded_from_lint() -> None:
    """pins: pr-244-revalidation/C-004
    pins: proc-1-tiered-review/C-009 — the cited evidence lives here, un-linted.

    WHY: the archived MW-6 ledger cites these files by path; if they are absent or
    a linter rewrites them, the ledger's evidence is lost or no longer verbatim.
    """
    for name in (
        "test_critic_shapes.py",
        "test_critic_shapes2.py",
        "test_critic_bytes.py",
        "oracle_critic.py",
        "oracle_critic.log",
        "oracle_k2.py",
        "oracle_k2.log",
        "oracle_r2.py",
        "oracle_r2.log",
        "jar/rmsa.txt",
        "jar/rmp.txt",
    ):
        assert (_EVIDENCE / name).is_file(), name
    assert (_EVIDENCE / "map.md").is_file()
    assert (_EVIDENCE / "jar/map.md").is_file()
    # No local identifiers anywhere under the evidence home (PROC-1 cycle 2 scrub of the Spark
    # start-up banner + the home path): hostname, both IPs, the interface, the home dir, the user.
    # Identifying CLASSES, not literals: the tree must never carry the owner's
    # hostname, a LAN address, an interface name, a real home path or an e-mail —
    # the classes briefs/map.md "Import gate" forbids and the owner-local pre-push
    # hook scans for. Patterns keep the literals themselves out of this file.
    forbidden = (
        re.compile(r"Your hostname, (?!<host>)"),  # Spark's boot banner naming a real host
        re.compile(r"\b\d{1,3}(?:\.\d{1,3}){3}\b"),  # any IPv4 address
        re.compile(r"on interface (?!<iface>)[a-z0-9]+"),  # a real NIC name
        re.compile(r"/home/(?!<user>)[A-Za-z0-9_-]+"),  # a real home path
        re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[a-z]{2,}"),  # an e-mail
    )
    for path in sorted(_EVIDENCE.rglob("*")):
        if not path.is_file():
            continue
        body = path.read_text(encoding="utf-8", errors="replace")
        for pattern in forbidden:
            hit = pattern.search(body)
            assert hit is None, f"{path.relative_to(_EVIDENCE)}: {pattern.pattern}"
    # Excluded from ruff and typos by the literal entry line (not the neighbouring comment alone —
    # deleting the entry must redden this pin), with the reason recorded next to the exclusion.
    pyproject = (_REPO / "pyproject.toml").read_text(encoding="utf-8")
    typos = (_REPO / ".typos.toml").read_text(encoding="utf-8")
    assert 'extend-exclude = ["task/mw-6-critic-evidence"]' in pyproject
    assert '"task/mw-6-critic-evidence/",' in typos
    assert "mw-6-critic-evidence" in (_REPO / "task/map.md").read_text(encoding="utf-8")
    # The archived ledger it explains is untouched (a known citation line still reads).
    archived = _REPO / "task/ledgers/archive/2026-08/2026-08-24-mw-6-rewrite-manifests-ledger.md"
    assert archived.is_file()


def test_handoff_f7_records_the_unit_3_ruling() -> None:
    """pins: pr-244-revalidation/C-004
    pins: proc-1-tiered-review/C-011 — F-7 carries the B-MOR-3 / V3-DANGLE-1 ruling.

    WHY: the addendum is the fork lane's record of the 2026-08-25 decision — extend
    R136 to v3, no DV-specific action, the retire-at-repin acceptance. Without it the
    engine's refusal pin has no named successor.
    """
    text = _HANDOFF.read_text(encoding="utf-8")
    section = text[text.index("### F-7") : text.index("### F-8")]
    assert "Addendum 2026-08-25" in section
    assert "B-MOR-3" in section
    assert "R136" in section
    assert "truthful zero" in section
    assert "one DV per data file" in section
    assert "R137" in section
    assert "V3-DANGLE-1" in section
    assert "V3-LINEAGE-1" in section
    assert "F-13" in section
    assert (
        "call_rewrite_position_delete_files_on_spark_written_puffin_vectors_returns_zeros"
        in section
    )
