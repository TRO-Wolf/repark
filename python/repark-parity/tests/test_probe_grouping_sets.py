"""Verify the differential probe without requiring the optional Spark runtime."""

from __future__ import annotations

import importlib.util
import json
from pathlib import Path
from types import ModuleType
from unittest.mock import MagicMock

import pytest


def load_probe() -> ModuleType:
    """Load the local comparison script by path."""
    path = Path(__file__).resolve().parents[1] / "bench/writepath/probe_grouping_sets.py"
    spec = importlib.util.spec_from_file_location("probe_grouping_sets", path)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_row_bags_preserve_nulls_and_multiplicity() -> None:
    """Order is irrelevant but dropping or changing a row must fail."""
    probe = load_probe()
    session = MagicMock()
    collect = session.sql.return_value.collect
    collect.side_effect = [
        [(None, 1), (2, 0), (None, 1)],
        [(2, 0), (None, 1), (None, 1)],
        [(None, 1), (2, 0)],
        [(None, 1), (None, 2), (2, 0)],
    ]
    expected = probe.read_rows(session, "reference")
    assert probe.read_rows(session, "reordered") == expected
    assert probe.read_rows(session, "lost") != expected
    assert probe.read_rows(session, "changed") != expected


def test_all_results_include_independent_write_reads(capsys: pytest.CaptureFixture[str]) -> None:
    """A difference visible only in Spark's read of RePark's CTAS must be counted."""
    probe = load_probe()
    spark, candidate = MagicMock(), MagicMock()
    for session in (spark, candidate):
        session.conf.get.side_effect = ["true", "false"]
    spark.sql.side_effect = answer
    candidate.sql.side_effect = answer
    assert probe.measure(spark, candidate) == 1
    rows = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert len(rows) == 24
    assert {(row["ansi"], row["case"], row["operation"]) for row in rows} == {
        (ansi, case, operation)
        for ansi in ("true", "false")
        for case in ("control", "equal_keys", "alias_key", "shadow")
        for operation in ("select", "insert", "ctas")
    }
    assert [row["repark"] for row in rows if row["verdict"] == "different"] == [[[1], [1]]]
    assert sum("SELECT * FROM rp.ns." in call.args[0] for call in spark.sql.call_args_list) == 17
    assert all("rp.ns." not in call.args[0] for call in candidate.sql.call_args_list)


def answer(sql: str) -> MagicMock:
    """Return a single extra committed row for one ANSI-on table."""
    result = MagicMock()
    changed = sql == "SELECT * FROM rp.ns.alias_key_ctas_true"
    result.collect.return_value = [(1,), (1,)] if changed else [(1,)]
    return result


def test_incomplete_run_cannot_pass(monkeypatch: pytest.MonkeyPatch) -> None:
    """A startup failure cannot be counted as a valid case or difference."""
    probe = load_probe()
    monkeypatch.setattr(probe, "run", MagicMock(side_effect=OSError("missing jar")))
    assert probe.main() == 2


def test_archived_evidence_supports_the_reported_counts() -> None:
    """Recount all operations from the raw rows without trusting the verdict field."""
    evidence = (
        Path(__file__).resolve().parents[1] / "bench/writepath/grouping-sets-2026-12-19.jsonl"
    )
    rows = [json.loads(line) for line in evidence.read_text(encoding="utf-8").splitlines()]
    assert len(rows) == 18
    assert len({(r["case"], r["operation"], r["ansi"]) for r in rows}) == 18
    for row in rows:
        assert len(row["spark"]) == len(row["repark"]) > 0
        equal = sorted(row["spark"], key=repr) == sorted(row["repark"], key=repr)
        assert equal == (row["case"] == "control")
        assert row["verdict"] == ("equal" if equal else "different")
    writes = [row for row in rows if row["operation"] in ("insert", "ctas")]
    assert len(writes) == 12
    assert sum(row["verdict"] == "different" for row in writes) == 8


def test_refusal_must_match_the_case_and_leave_no_side_effects() -> None:
    """A planning error alone is insufficient to pass a write check."""
    probe = load_probe()
    spark, candidate = MagicMock(), MagicMock()
    case = "alias_key"
    query = probe.CASES[case]
    candidate.sql.return_value.collect.side_effect = RuntimeError(probe.REASONS[case])
    spark.catalog.tableExists.return_value = False
    candidate.catalog.tableExists.return_value = False
    assert probe.compare(spark, candidate, case, query, "ctas", "true")["verdict"] == "refused"
    spark.catalog.tableExists.return_value = True
    with pytest.raises(ValueError, match="created a table"):
        probe.compare(spark, candidate, case, query, "ctas", "true")
    with pytest.raises(RuntimeError, match=probe.REASONS[case]):
        probe.compare(spark, candidate, "control", probe.CASES["control"], "select", "true")
    with pytest.raises(RuntimeError, match=probe.REASONS[case]):
        probe.compare(spark, candidate, "shadow", probe.CASES["shadow"], "select", "true")
    candidate.sql.return_value.collect.side_effect = [[], RuntimeError(probe.REASONS[case])]
    spark.sql.return_value.collect.side_effect = [[], [], [], [(1,)], [(123,)]]
    with pytest.raises(ValueError, match="changed the target"):
        probe.compare(spark, candidate, case, query, "insert", "true")
