from __future__ import annotations

import copy
from collections import Counter
from pathlib import Path
from typing import Any

import pytest

from repark_parity.icegolden import cli, record, store
from repark_parity.icegolden.observe import Observer
from repark_parity.icegolden.script import scenarios

NAMES = {"{T}": "hc.x.t", "{S}": "hc.x.s", "{N}": "x.t", "{C}": "hc"}


def _content(only: str) -> dict[str, Any]:
    _, content = store.read_committed("staging")
    kept = {name: steps for name, steps in content["tables"].items() if name.startswith(only)}
    return {**content, "tables": copy.deepcopy(kept)}


def _main(monkeypatch: pytest.MonkeyPatch, content: dict[str, Any], *arguments: str) -> int:
    monkeypatch.setattr(cli, "_record", lambda args: ({"engine": args.engine}, content))
    monkeypatch.setattr("sys.argv", ["icegolden", *arguments])
    return cli.main()


def test_check_passes_on_the_baseline_and_names_the_differences_from_spark(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level("INFO")
    content = _content("empty-v2-cow")
    assert _main(monkeypatch, content, "check", "--wheel", "w.whl") == 0
    assert "Spark: DIFFERENT, 7 steps in 1 tables (logical)" in caplog.text
    assert "Baseline: EQUAL (exact)" in caplog.text


@pytest.mark.parametrize("level", ["exact", "logical"])
def test_check_fails_on_a_lost_row(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture, level: str
) -> None:
    caplog.set_level("INFO")
    content = _content("refs-plain-v2-cow")
    content["tables"]["refs-plain-v2-cow"][7]["refs"]["feat"]["sha256"] = "0"
    assert _main(monkeypatch, content, "check", "--wheel", "w.whl", "--level", level) == 1
    assert "refs-plain-v2-cow step 7: MERGE INTO {T}.branch_feat" in caplog.text
    assert "Baseline: DIFFERENT, 1 steps in 1 tables" in caplog.text


def test_record_refuses_an_inconsistent_baseline(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    content = _content("audit-v2-cow")
    monkeypatch.setattr(store, "DATA", tmp_path)
    monkeypatch.setattr(store, "MANIFEST", tmp_path / "manifest.json")
    content["tables"]["audit-v2-cow"][1]["findings"] = ["main: bad"]
    assert _main(monkeypatch, content, "record", "--wheel", "w.whl", "--baseline") == 1
    assert not list(tmp_path.iterdir())
    del content["tables"]["audit-v2-cow"][1]["findings"]
    assert _main(monkeypatch, content, "record", "--wheel", "w.whl", "--baseline") == 0
    assert store.read_committed("staging")[1] == content
    assert _main(monkeypatch, content, "record", "--engine", "spark", "--baseline") == 0
    assert "logical" in store.read_committed("spark")[1]["tables"]["audit-v2-cow"][1]


@pytest.mark.parametrize(
    "arguments",
    [
        ["check"],
        ["check", "--engine", "spark", "--wheel", "w.whl"],
        ["record", "--wheel", "w.whl"],
        ["record", "--wheel", "w.whl", "--baseline", "--out", "x"],
        ["record", "--wheel", "w.whl", "--baseline", "--only", "refs"],
    ],
)
def test_refuse_unclear_commands(monkeypatch: pytest.MonkeyPatch, arguments: list[str]) -> None:
    with pytest.raises(SystemExit) as stop:
        _main(monkeypatch, {}, *arguments)
    assert stop.value.code == 2


def test_the_script_covers_the_zoo() -> None:
    names = Counter(item.name for item in scenarios())
    assert set(names.values()) == {1}
    for version in (2, 3):
        for mode in ("cow", "mor"):
            for shape in ("identity", "bucket", "truncate", "days", "plain", "mixed"):
                assert f"write-{shape}-v{version}-{mode}" in names
    assert [item.name for item in record.choose(("native", "lineage"))] == [
        "lineage-v3",
        "native-v2",
    ]
    with pytest.raises(ValueError, match="No scenario"):
        record.choose(("native",), ("spark",))


def test_statements_name_snapshots_by_ordinal(tmp_path: Path) -> None:
    observer = Observer(tmp_path, tmp_path / "t", "tester")
    snapshot = {"snapshot-id": 4242424242, "sequence-number": 1, "timestamp-ms": 5}
    observer.canon.add_snapshots([snapshot])
    text = "CALL {C}.system.rollback_to_snapshot('{N}', {snap1})"
    expanded = record._expand(text, NAMES, observer)
    assert expanded == "CALL hc.system.rollback_to_snapshot('x.t', 4242424242)"
    with pytest.raises(record.MissingSnapshotError, match="S2"):
        record._expand("{snap2}", NAMES, observer)
