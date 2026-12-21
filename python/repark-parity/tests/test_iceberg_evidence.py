"""Reject incomplete or misleading G8 evidence using synthetic readbacks."""

from __future__ import annotations

import hashlib
import json
import sys
from copy import deepcopy
from pathlib import Path
from typing import Any

import pytest

from repark_parity import iceberg_evidence as check

type Rows = list[dict[str, Any]]


def _answers(size: int) -> Rows:
    return [
        {"id": f"id-{i}", "ansi": i % 2 == 0, "zone": "UTC", "class": "EQUAL"} for i in range(size)
    ]


@pytest.fixture
def replay(monkeypatch: pytest.MonkeyPatch) -> tuple[Rows, Rows]:
    """Pin a private-data-free oracle for both parts of the replay."""
    ice = _answers(334)
    annex = _answers(2176)
    data = {
        "T": {
            "present": True,
            "rows": [[None], [1], [1]],
            "schema": {"fields": [{"name": "a", "nullable": True, "type": "integer"}]},
        },
        "T2": {"present": False},
    }
    for row in ice:
        row.update(
            catalog="local",
            run_id="one",
            stored_class="STORED-EQUAL",
            stored_rows_differ=False,
            stored_kinds=[],
            stored={"spark": deepcopy(data), "repark": deepcopy(data)},
        )
    monkeypatch.setattr(
        check, "_IDENTITIES", check._fingerprint([[r["id"], r["ansi"], r["zone"]] for r in ice])
    )
    monkeypatch.setattr(
        check, "_SPARK", check._fingerprint([[r["id"], check._store(data)] for r in ice])
    )
    monkeypatch.setattr(
        check, "_STATEMENTS", check._fingerprint([[r["id"], r["class"]] for r in ice])
    )
    monkeypatch.setattr(
        check,
        "_LOCAL",
        check._fingerprint([[r["id"], r["ansi"], r["zone"], r["class"]] for r in annex]),
    )
    return ice, annex


def test_preserve_both_denominators(replay: tuple[Rows, Rows]) -> None:
    """Reject partial, doubled or swapped cases even when total counts are unchanged."""
    ice, annex = replay
    for invalid, local in [
        (ice[:167], annex),
        ([*ice[1:], ice[-1]], annex),
        (ice, annex[1:]),
        (ice, [*annex[:-1], annex[0]]),
    ]:
        with pytest.raises(ValueError):
            check.compare(invalid, local, "local")


@pytest.mark.parametrize(
    ("key", "value"),
    [
        ("id", "other"),
        ("catalog", "glue"),
        ("run_id", "two"),
        ("ansi", False),
        ("ansi", 1),
        ("zone", "OTHER"),
    ],
)
def test_identity_is_pinned(replay: tuple[Rows, Rows], key: str, value: Any) -> None:
    """Keep catalog, run, case and settings bound together."""
    ice, annex = replay
    ice[0][key] = value
    with pytest.raises(ValueError):
        check.compare(ice, annex, "local")


def test_stored_rows_are_recomputed(replay: tuple[Rows, Rows]) -> None:
    """Ignore row order while preserving multiplicities, nulls and JSON types."""
    ice, annex = replay
    actual = ice[0]["stored"]["repark"]["T"]
    actual["rows"].reverse()
    clean = check.compare(ice, annex, "local")
    assert clean["stored_equal"] == 334
    assert clean["ansi_on"] == clean["ansi_off"] == 167
    assert clean["local_baseline_reproduced"] and clean["statement_baseline_reproduced"]
    for rows in ([[1], [1]], [[1], [None]], [[1], [True], [None]], [[None], [1], [2]]):
        actual["rows"] = rows
        assert check.compare(ice, annex, "local")["stored_equal"] == 333


def test_readback_failures_are_not_empty_tables(replay: tuple[Rows, Rows]) -> None:
    """Preserve absence, failure and schema changes as distinct outcomes."""
    ice, annex = replay
    target = ice[0]["stored"]["repark"]
    target["T"]["schema"]["fields"][0]["nullable"] = False
    assert check.compare(ice, annex, "local")["stored_equal"] == 333
    target["T2"] = {"present": False, "error": "read failed"}
    with pytest.raises(ValueError):
        check.compare(ice, annex, "local")
    del target["T2"]
    with pytest.raises(ValueError):
        check.compare(ice, annex, "local")


def test_shared_oracle_drift_blocks_the_result(replay: tuple[Rows, Rows]) -> None:
    """Reject an identical wrong Spark export and RePark readback."""
    ice, annex = replay
    for name in ("spark", "repark"):
        ice[0]["stored"][name]["T"]["rows"] = []
    with pytest.raises(ValueError):
        check.compare(ice, annex, "local")


def test_statement_drift_stays_separate(replay: tuple[Rows, Rows]) -> None:
    """Keep command and function deviations visible even with perfect stored equality."""
    ice, annex = replay
    ice[1]["class"] = "WRONG-VALUE"
    annex[5]["class"] = "BOTH-REFUSED"
    result = check.compare(ice, annex, "local")
    assert result["stored_equal"] == 334
    assert not result["statement_baseline_reproduced"]
    assert not result["local_baseline_reproduced"]


def _write(path: Path, rows: Rows) -> None:
    path.parent.mkdir(exist_ok=True)
    path.write_text("".join(json.dumps(row) + "\n" for row in rows))


def test_cli_exit_and_redaction(
    replay: tuple[Rows, Rows], tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: Any
) -> None:
    """Check the recorded digest and never echo private input on a malformed record."""
    ice, annex = replay
    reports = tmp_path / "records.jsonl"
    wheel = tmp_path / "app.whl"
    wheel.write_bytes(b"artifact")
    _write(reports, ice)
    for n, name in enumerate(check._ANNEXES):
        _write(tmp_path / name / "diff.jsonl", annex[n::4])
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "check",
            "--catalog",
            "local",
            "--records",
            str(reports),
            "--annex",
            str(tmp_path),
            "--wheel",
            str(wheel),
            "--recorded-sha256",
            hashlib.sha256(b"artifact").hexdigest(),
        ],
    )
    assert check.main() == 0
    ice[0]["stored_class"] = "UNREADABLE"
    _write(reports, ice)
    assert check.main() == 1
    ice[0]["class"] = "sensitive"
    _write(reports, ice)
    assert check.main() == 2
    reports.write_text('{"id":"sensitive","id":"sensitive"}')
    assert check.main() == 2
    ice[0]["class"] = "EQUAL"
    ice[0]["stored_class"] = "STORED-EQUAL"
    _write(reports, ice)
    wheel.write_bytes(b"changed")
    assert check.main() == 2
    assert "sensitive" not in capsys.readouterr().out
