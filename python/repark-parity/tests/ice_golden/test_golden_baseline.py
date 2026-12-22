from __future__ import annotations

import json
from collections import Counter
from pathlib import Path

import pytest

from repark_parity.icegolden import store
from repark_parity.icegolden.cli import findings
from repark_parity.icegolden.compare import compare
from repark_parity.icegolden.script import scenarios

EMPTY = {f"empty-v{version}-{mode}" for version in (2, 3) for mode in ("cow", "mor")}
MISSING = {5: 1, 11: 3}
REFUSED = {
    "audit": {13},
    "failure": {0, 2, 3, 4, 5, 6},
    "native": {9},
    "refs": {16, 17},
    "replace": {1},
    "settings": {9, 10, 15},
}


def test_the_baseline_holds_the_current_script_and_no_inconsistency() -> None:
    about, content = store.read_committed("staging")
    script = {item.name: [_plain(step) for step in item.steps] for item in scenarios()}
    recorded = {name: [step["step"] for step in steps] for name, steps in content["tables"].items()}
    assert recorded == script
    assert findings(content) == []
    assert len(about["wheel_sha256"]) == 64
    assert store.committed("staging").stat().st_size < 1_000_000


def _plain(step: object) -> object:
    return list(step) if isinstance(step, tuple) else step


def test_only_the_named_steps_refuse() -> None:
    _, content = store.read_committed("staging")
    for name, steps in content["tables"].items():
        refused = {
            number
            for number, step in enumerate(steps)
            if "outcome" in step and step["outcome"] != "ok"
        }
        assert refused == REFUSED.get(name.split("-")[0], set()), name


def test_known_differences_from_spark_stay_visible() -> None:
    _, reference = store.read_committed("spark")
    _, content = store.read_committed("staging")
    assert content["tables"].keys() - reference["tables"].keys() == {"native-v2"}
    kept = {name: content["tables"][name] for name in reference["tables"]}
    found = compare(reference, {**content, "tables": kept}, "logical")
    assert {item.table for item in found} == EMPTY
    assert {change.path for item in found for change in item.changes} == {"refs.main.operations"}
    for name in EMPTY:
        steps = [item for item in found if item.table == name]
        assert [item.number for item in steps] == list(range(5, 12))
        for item in steps:
            spark, engine = Counter(item.changes[0].left), Counter(item.changes[0].right)
            assert engine - spark == Counter()
            assert spark - engine == Counter(overwrite=MISSING.get(item.number, 2))


def test_refuse_a_changed_recording(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    content = {"format": 1, "shared": {}, "tables": {"t": []}}
    monkeypatch.setattr(store, "DATA", tmp_path)
    monkeypatch.setattr(store, "MANIFEST", tmp_path / "manifest.json")
    store.write_committed("staging", content, {"commit": "abc"})
    about, found = store.read_committed("staging")
    assert found == content
    assert about["commit"] == "abc"
    path = store.committed("staging")
    first = path.read_bytes()
    store.write(path, {**content, "tables": {}}, {"commit": "abc"})
    with pytest.raises(ValueError, match="without its manifest"):
        store.read_committed("staging")
    path.write_bytes(first)
    entries = json.loads(store.MANIFEST.read_text())
    entries["staging"]["content_sha256"] = "0"
    store.MANIFEST.write_text(json.dumps(entries))
    with pytest.raises(ValueError, match="disagree"):
        store.read_committed("staging")
    with pytest.raises(ValueError, match="Unknown recording"):
        store.committed("other")
