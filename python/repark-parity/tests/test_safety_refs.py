import json
from collections import Counter
from pathlib import Path
from typing import Any

import pytest

from repark_parity.safety import cli, corpus, refs
from repark_parity.safety.corpus import Case, Record, load_cases
from repark_parity.safety.refs import GAPS, VIEW, classify_script, read_chains, run_script, view
from repark_parity.safety.verdict import classify, evaluate, load_writes

SHAPES = {"br": 192, "em": 28, "cr": 22, "nb": 12, "wap": 12, "ins": 8, "tag": 4, "fz": 80}
LABEL = "merge-on-read MERGE that only adds rows is labelled overwrite, not append"
FIXED = {
    "UPDATE that matches no row commits no snapshot": {
        "cr_update_nohit",
        "fz_009_v3_m_p",
        "fz_015_v2_c_p",
        "fz_019_v2_m_p",
        "fz_050_v3_c_u",
        "fz_060_v3_c_u",
        "fz_071_v2_m_p",
        "fz_072_v2_c_p",
    },
    "DELETE that matches no row and is not pushed down commits no snapshot": {
        "fz_005_v3_m_u",
        "fz_006_v3_c_p",
        "fz_018_v3_c_u",
        "fz_036_v3_m_p",
        "fz_060_v3_c_u",
        "fz_069_v2_m_p",
    },
    LABEL: {"fz_009_v3_m_p"},
}
BASELINE_DIFFERS = set().union(*FIXED.values())


@pytest.fixture
def known_gaps(monkeypatch: pytest.MonkeyPatch) -> None:
    for reason, keys in FIXED.items():
        monkeypatch.setitem(refs.GAPS, reason, keys)


def _cases() -> dict[str, Case]:
    return {case.key: case for case in load_cases() if case.family == "refs"}


def _actual(answer: Record) -> Record:
    return {**answer, "own": answer["rows"]}


def test_every_probe_scenario_is_a_case() -> None:
    cases = _cases()
    assert Counter(key.split("_")[0] for key in cases) == SHAPES
    assert len(cli.select_cases("full", "", "refs", "")) == 358
    assert cli.affected(["python/repark/tests/writes/test_ice_wap_branch_1.py"]) == {"refs"}
    for case in cases.values():
        assert case.kind == "script" and case.target == "t" and case.steps
        assert len(case.spark["acts"]) == sum("sql" in x or "frame" in x for x in case.steps)
        assert set(case.spark) == set(case.baseline) == set(VIEW)


def test_spark_reference_matches_itself_and_covers_both_outcomes() -> None:
    outcomes = Counter(
        classify(case, _actual(case.spark), load_writes(), True) for case in _cases().values()
    )
    assert outcomes == {"MATCH": 342, "BOTH_REFUSE": 16}


def test_no_case_is_a_known_difference_and_the_baseline_differs_only_in_fixed_history() -> None:
    assert GAPS == {}
    outcomes = {}
    for key, case in _cases().items():
        outcomes[key] = classify_script(case, _actual(case.baseline), False)
        if key not in BASELINE_DIFFERS:
            assert view(case.baseline) == view(case.spark), key
            continue
        left, right = view(case.spark), view(case.baseline)
        assert {name for name in VIEW if left[name] != right[name]} == {"chains"}
        for ref, chain in left["chains"].items():
            missing = Counter(chain) - Counter(right["chains"][ref])
            extra = Counter(right["chains"][ref]) - Counter(chain)
            assert set(missing) <= ({"append"} if key in FIXED[LABEL] else {"overwrite"})
            assert not extra
    changed = {key for key, value in outcomes.items() if value == "FAIL snapshot history changed"}
    assert changed == BASELINE_DIFFERS
    assert Counter(outcomes.values()) == {
        "MATCH": 329,
        "BOTH_REFUSE": 16,
        "FAIL snapshot history changed": 13,
    }
    for key in BASELINE_DIFFERS:
        assert classify_script(_cases()[key], _actual(_cases()[key].spark), False) == "IMPROVED"


def test_the_wheel_with_the_row_loss_fails(known_gaps: None) -> None:
    cases = _cases()
    outcomes: Counter[str] = Counter()
    for line in corpus.REFS.read_bytes().splitlines():
        item = json.loads(line)
        case = cases[item["input"]["id"]]
        verdict = classify_script(case, _actual(item["staging"]), False)
        outcomes[verdict] += 1
        assert ("policy" in item) == (item["staging"] != case.baseline)
    assert outcomes == {
        "MATCH": 166,
        "BOTH_REFUSE": 16,
        "DIFFERS_FROM_SPARK": 5,
        "FAIL accepted or refused unlike Spark": 105,
        "FAIL snapshot history changed": 43,
        "FAIL wrong rows on a ref": 20,
        "FAIL mutated target on refusal": 3,
    }


@pytest.mark.parametrize("key", ["br_v2_c_u_extra_m3", "wap_v3_m_first_then_divergent"])
def test_reject_each_kind_of_change(key: str) -> None:
    case = _cases()[key]
    good = _actual(case.spark)
    assert classify_script(case, good, False) == "MATCH"
    ref = next(name for name in good["rows"] if name != "main")
    rows = {**good["rows"], ref: good["rows"][ref][1:]}
    chain = f"branch:{ref}"
    chains = {**good["chains"], chain: good["chains"][chain][:-1]}
    refused = ["AnalysisException", *good["acts"][1:]]
    for changed, reason in (
        ({"rows": rows, "own": rows}, "wrong rows on a ref"),
        ({"own": rows}, "engine and Spark read different rows"),
        ({"chains": chains}, "snapshot history changed"),
        ({"fields": ["id:bigint"]}, "wrong stored schema"),
        ({"acts": refused}, "accepted or refused unlike Spark"),
        ({"left": {"0": ["data"]}}, "mutated target on refusal"),
        ({"listed": False}, "wrong table presence"),
    ):
        assert classify_script(case, {**good, **changed}, False) == f"FAIL {reason}"


def test_a_known_difference_cannot_hide_another_one(known_gaps: None) -> None:
    case = _cases()["cr_update_nohit"]
    known = _actual(case.baseline)
    assert classify_script(case, known, False) == "DIFFERS_FROM_SPARK"
    assert classify_script(case, known, True).startswith("FAIL")
    assert classify_script(case, _actual(case.spark), False) == "IMPROVED"
    rows = {"main": [["5", "1", "q"]]}
    for changed in (
        {"rows": rows, "own": rows},
        {"chains": {"branch:main": ["append", "delete"]}},
        {"chains": {"branch:main": []}},
    ):
        assert classify_script(case, {**known, **changed}, False).startswith("FAIL")
    other = _cases()["cr_insert_empty"]
    chains = {"branch:main": ["append"]}
    changed = classify_script(other, {**_actual(other.spark), "chains": chains}, False)
    assert changed == "FAIL snapshot history changed"


def test_a_refusal_must_keep_its_error() -> None:
    case = _cases()["tag_v2_c_merge_into_tag"]
    same = _actual(case.baseline)
    assert classify_script(case, same, False) == "BOTH_REFUSE"
    assert classify_script(case, {**same, "acts": ["X"]}, False) == "FAIL changed refusal"


def test_the_report_lists_known_differences_apart_from_matches(known_gaps: None) -> None:
    cases = [_cases()[key] for key in ("cr_update_nohit", "fz_009_v3_m_p", "cr_insert_empty")]
    observed = {case.key: _actual(case.baseline) for case in cases}
    report = evaluate(cases, observed, None)
    assert report["counts"] == {"DIFFERS_FROM_SPARK": 2, "MATCH": 1}
    first, second = report["differences_from_spark"]
    assert first["id"] == "cr_update_nohit"
    assert first["spark"] == {"branch:main": ["append", "overwrite"]}
    assert first["repark"] == {"branch:main": ["append"]}
    assert len(second["reasons"]) == 2


def test_read_the_history_of_every_ref() -> None:
    assert read_chains(None) == {}
    metadata = {
        "snapshots": [
            {"snapshot-id": 1, "summary": {"operation": "append"}},
            {"snapshot-id": 2, "parent-snapshot-id": 1, "summary": {"operation": "delete"}},
            {"snapshot-id": 3, "parent-snapshot-id": 1, "summary": {"operation": "overwrite"}},
        ],
        "refs": {
            "main": {"snapshot-id": 2, "type": "branch"},
            "keep": {"snapshot-id": 3, "type": "tag"},
        },
    }
    assert read_chains(metadata) == {
        "branch:main": ["append", "delete"],
        "tag:keep": ["append", "overwrite"],
    }


class _Session:
    def __init__(self, path: Path) -> None:
        self.path = path
        self.conf = self
        self.calls: list[Any] = []

    def set(self, key: str, value: str) -> None:
        self.calls.append((key, value))

    def unset(self, key: str) -> None:
        self.calls.append((key, None))

    def sql(self, text: str) -> "_Session":
        self.calls.append(text)
        if text.startswith("BAD"):
            (self.path / "data").mkdir(parents=True)
            raise ValueError("refused")
        if text.startswith("GOOD"):
            (self.path / "file").write_text("x")
        return self

    def collect(self) -> None:
        return None


def test_a_script_notes_what_a_refused_step_leaves(tmp_path: Path) -> None:
    path = tmp_path / "t"
    steps = (
        {"conf": ["spark.wap.branch", "audit"]},
        {"sql": "BAD hc.{ns}.t"},
        {"fixture": "ALTER hc.{ns}.t"},
        {"sql": "GOOD hc.{ns}.t"},
        {"conf": ["spark.wap.branch", None]},
    )
    case = Case("x", "refs", "script", "", (), "true", "t", {}, {}, steps)
    session = _Session(path)
    result = run_script(session, case, "n", path, lambda exc: {"error": str(exc)}, _tree)
    assert result == {
        "acts": ["refused", "ok"],
        "ok": False,
        "left": {"0": [".", "data"]},
        "chains": {},
    }
    assert session.calls == [
        ("spark.wap.branch", "audit"),
        "BAD hc.n.t",
        "ALTER hc.n.t",
        "GOOD hc.n.t",
        ("spark.wap.branch", None),
    ]


def _tree(path: Path) -> dict[str, str] | None:
    if not path.exists():
        return None
    return {str(item.relative_to(path)): "x" for item in path.rglob("*")}
