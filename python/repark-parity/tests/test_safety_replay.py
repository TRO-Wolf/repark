"""M0 safety replay controls."""

import json
from collections import Counter
from pathlib import Path

import pytest

from repark_parity.safety import cli, corpus
from repark_parity.safety.corpus import INTEGER, ROOT, Case, Record, group_cases, load_cases
from repark_parity.safety.verdict import classify, evaluate, load_writes


def test_load_every_measured_case() -> None:
    """Include both formerly contaminated setups and every integer operation."""
    cases = load_cases()
    assert len({c.key for c in cases}) == len(cases) == 923
    assert sum(c.target is not None for c in cases) == 623
    assert Counter(c.family for c in cases)["integer-negation"] == 104
    assert all("ok" in c.baseline or c.steps for c in cases)


def _case(key: str) -> Case:
    return next(c for c in load_cases() if c.key == key)


def _accepted(case: Case) -> Record:
    return {
        **case.spark,
        "fields": load_writes()[case.key][0],
        "tree_unchanged": False,
        "snapshots_before": [3],
        "snapshots_after": [3, 9],
    }


def test_isolate_fixtures_and_keep_unique_targets() -> None:
    """Only the read-only fixtures and integer source tables can be shared."""
    cases = load_cases()
    groups = group_cases(cases)
    assert len(groups) < len(cases) == len(group_cases(cases, False))
    assert len(groups) == 626
    assert set(load_writes()) == {case.key for case in cases if case.target and not case.steps}
    for group in groups:
        assert len({(case.setup, case.ansi) for case in group}) == 1
        targets = [c.target for c in group if c.target]
        assert len(set(targets)) == len(targets)
        if len(group) > 1:
            assert all(c.kind == "read" or c.family == INTEGER for c in group)
    assert _case("x-alias-shadow").baseline["ok"]
    assert not _case("f6-r-df-filter").baseline["ok"]


def test_detect_wrong_persisted_row_without_changing_row_count() -> None:
    """Mutate a known-good write while leaving counts, status and schema unchanged."""
    case = _case("integer-negation/id0/true/insert")
    good = _accepted(case)
    assert evaluate([case], {case.key: good}, None)["passed"]
    bad = {**good, "stored": [[1, 0], *good["stored"][1:]]}
    report = evaluate([case], {case.key: bad}, None)
    assert report["failures"] == [case.key]
    assert report["counts"] == {"FAIL wrong stored rows": 1}
    assert not report["passed"]


@pytest.mark.parametrize(
    "changes",
    [
        {"fields": ["id:int", "val:bigint"]},
        {"snapshots_after": [9]},
        {"snapshots_after": [3, 3]},
        {"snapshots_after": [3, 9, 10]},
        {"snapshots_after": [3]},
        {"tree_unchanged": True},
        {"ok": False, "error": "AnalysisException"},
    ],
)
def test_reject_bad_commit_or_new_refusal(changes: Record) -> None:
    """Successful writes must append one snapshot with the expected schema."""
    case = _case("integer-negation/id0/true/insert")
    assert classify(case, {**_accepted(case), **changes}, load_writes()).startswith("FAIL")


def test_require_matching_refusal_and_unchanged_target() -> None:
    """Reject corrupted seeds, changed guards, unexpected commits and metadata changes."""
    case = _case("f1-w-ins-cow")
    writes = load_writes()
    actual = {
        **case.baseline,
        "snapshots_before": [1],
        "snapshots_after": [1],
        "fields": writes[case.key][0],
    }
    assert classify(case, actual, writes) == "REPARK_REFUSES"
    for changed in (
        {"stored": []},
        {"guard": None},
        {"tree_unchanged": False},
        {"snapshots_after": [1, 2]},
    ):
        assert classify(case, {**actual, **changed}, writes).startswith("FAIL")
    assert classify(case, _accepted(case), writes) == "IMPROVED"
    overflow = _case("integer-negation/minus_n/true/insert")
    assert classify(overflow, {"ok": True}, writes) == "FAIL unexpected commit"
    shadow = _case("x-alias-shadow-insert")
    assert classify(shadow, shadow.baseline, writes) == "FAIL new refusal"


@pytest.mark.parametrize(
    "key", ["f4-w-ctas-p0n", "f4-w-save-p0n", "f4-w-merge-p0n-cow", "f4-w-merge-p0n-mor"]
)
def test_reject_missing_empty_snapshot(key: str) -> None:
    """Unchanged rows cannot excuse a missing snapshot."""
    case = _case(key)
    writes = load_writes()
    before = list(range(writes[key][1]))
    actual = {**_accepted(case), "snapshots_before": before, "snapshots_after": [*before, 9]}
    assert classify(case, actual, writes) == "MATCH"
    missing = {**actual, "snapshots_after": before, "tree_unchanged": bool(before)}
    assert classify(case, missing, writes) == "FAIL unexpected snapshot count"


def test_check_directory_residue_and_both_retries() -> None:
    """Failed creates must leave no directory and allow corrected retries."""
    for key in corpus.RETRIES:
        case = _case(key)
        actual = {
            **case.baseline,
            "snapshots_before": [],
            "snapshots_after": [],
            "empty_directory": False,
            "tree_unchanged": True,
            "fields": None,
            "retry_result": {"stored": [["2", "2"], ["3", "3"]], "fields": ["id:int", "x:int"]},
        }
        assert classify(case, actual, load_writes()) == "BOTH_REFUSE"
        for patch in (
            {"empty_directory": True},
            {"tree_unchanged": False},
            {"retry_result": None},
            {"snapshots_after": [3]},
        ):
            assert classify(case, {**actual, **patch}, load_writes()).startswith("FAIL")


def test_reject_drift_and_missing_or_duplicate_results() -> None:
    """A changed oracle must fail independently of a correct candidate."""
    case = _case("f2-shadow")
    obs = {case.key: case.spark}
    assert evaluate([case], obs, obs)["passed"]
    drift = {case.key: {**case.spark, "result": []}}
    assert not evaluate([case], obs, drift)["passed"]
    for cases, actual, live in (
        ([], {}, None),
        ([case], {}, None),
        ([case, case], obs, None),
        ([case], obs, {}),
    ):
        with pytest.raises(ValueError, match="case IDs"):
            evaluate(cases, actual, live)


def test_verify_evidence_digest(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """An edited or truncated fixture cannot change the baseline."""
    path = tmp_path / "bad.jsonl"
    path.write_bytes(corpus.EVIDENCE.read_bytes()[:-1])
    monkeypatch.setattr(corpus, "EVIDENCE", path)
    with pytest.raises(ValueError, match="evidence changed"):
        load_cases()


def test_conservative_selection() -> None:
    """Only the specified test surfaces can reduce coverage."""
    path = "python/repark/tests/types/test_integer_negation_parity.py"
    assert cli.affected([path]) == {INTEGER}
    assert cli.affected([path, "crates/repark-core/src/lib.rs"]) is None
    assert cli.affected([]) is None
    assert len(cli.select_cases("full", "", INTEGER, "")) == 104
    for mode, key, family in (
        ("live", "f2-shadow", ""),
        ("full", "missing", ""),
        ("affected", "", INTEGER),
    ):
        with pytest.raises(ValueError):
            cli.select_cases(mode, key, family, "")


def test_write_failure_report_on_setup_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Invalid wheels must replace stale green reports with an explicit failure."""
    path = tmp_path / "report.json"
    path.write_text('{"passed": true}')
    monkeypatch.setattr("sys.argv", ["safety", "--wheel", "missing.whl", "--report", str(path)])
    assert cli.main() != 0
    report = json.loads(path.read_text())
    assert not report["passed"] and "error" in report


def test_require_live_reference_for_nightly_and_release() -> None:
    """Check that live callers reuse the built wheel and gate publication."""
    workflows = ROOT / ".github/workflows"
    for name in ("release", "parity-live"):
        source = (workflows / f"{name}.yml").read_text()
        job = source.split("  safety:\n")[1].split("\n\n")[0]
        assert "uses: ./.github/workflows/safety.yml" in job and "mode: live" in job
        if name == "release":
            assert "wheel: release-wheel-manylinux-x86_64" in job
            assert "needs: [build-wheel, safety]" in source.split("  publish-pypi:\n")[1]


def test_alias_chain_keeps_the_unsafe_history_out_of_the_policy() -> None:
    """Reject every observed wrong result, including changed targets behind a refusal."""
    chain = {c.key: c for c in load_cases() if c.family == "chain"}
    evidence = [json.loads(line) for line in corpus.ALIAS_CHAIN.read_bytes().splitlines()]
    assert len(chain) == len(evidence) == 48
    assert len(cli.select_cases("full", "", "chain", "")) == 48
    assert "chain" in (
        cli.affected(["python/repark/tests/writes/test_standard_grouping_keys.py"]) or set()
    )
    writes = load_writes()
    outcomes: Counter[str] = Counter()
    for row in evidence:
        case = chain[row["input"]["id"]]
        wrong = row["staging"].copy()
        expected = case.spark.copy()
        guarded = case.baseline.copy()
        if case.target:
            fields, start, end = writes[case.key]
            before = list(range(start))
            for item in (wrong, expected):
                item.update(
                    fields=fields,
                    snapshots_before=before,
                    snapshots_after=list(range(end)),
                    tree_unchanged=False,
                )
            guarded.update(
                fields=fields if start else None,
                snapshots_before=before,
                snapshots_after=before,
                tree_unchanged=True,
            )
        historical = classify(case, wrong, writes)
        outcomes[historical] += 1
        if "control" in case.key:
            assert historical == classify(case, expected, writes) == "MATCH"
            assert classify(case, {"ok": False}, writes) == "FAIL new refusal"
        else:
            assert historical.startswith("FAIL ")
            assert classify(case, expected, writes) == "IMPROVED"
            assert classify(case, guarded, writes) == "REPARK_REFUSES"
            if case.target:
                guarded["tree_unchanged"] = False
                assert classify(case, guarded, writes) == "FAIL mutated target on refusal"
    assert outcomes == {
        "MATCH": 12,
        "FAIL wrong stored rows": 30,
        "FAIL wrong read rows or schema": 6,
    }


def test_reject_modified_chain_reference(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """An edit to the supplemental reference must invalidate the suite."""
    replacement = tmp_path / "modified.jsonl"
    replacement.write_bytes(corpus.ALIAS_CHAIN.read_bytes() + b" ")
    monkeypatch.setattr(corpus, "ALIAS_CHAIN", replacement)
    with pytest.raises(ValueError, match="evidence changed"):
        load_cases()


def test_staging_review_cases_reject_wrong_writes_and_reads() -> None:
    """Exercise all five write paths and SELECT for both ANSI modes."""
    cases = {case.key: case for case in load_cases() if case.family in {"grouping", "xor"}}
    writes = load_writes()
    assert set(cases) == {
        f"{shape}-{operation}-{ansi}"
        for shape in ("mixed", "negated", "xor-self", "xor-repeated", "xor-nullable", "xor-control")
        for operation in ("select", "insert", "overwrite", "ctas", "merge", "w-writeto")
        for ansi in ("true", "false")
    }
    for line in corpus.REVIEW.read_bytes().splitlines():
        evidence = json.loads(line)
        case = cases[evidence["input"]["id"]]
        historical = evidence["staging"]
        expected = case.spark.copy()
        policy = case.baseline.copy()
        if case.target:
            fields, start, end = writes[case.key]
            before = list(range(start))
            for item in (historical, expected):
                item.update(
                    fields=fields,
                    snapshots_before=before,
                    snapshots_after=list(range(end)),
                    tree_unchanged=False,
                )
            policy.update(
                fields=fields if start else None,
                snapshots_before=before,
                snapshots_after=before,
                tree_unchanged=True,
            )
        if case.key.startswith("xor-control"):
            assert classify(case, historical, writes) == "MATCH"
        else:
            failure = "wrong stored rows" if case.target else "wrong read rows or schema"
            assert classify(case, historical, writes) == f"FAIL {failure}"
        if case.family == "grouping":
            assert classify(case, expected, writes) == "IMPROVED"
            assert classify(case, policy, writes) == "REPARK_REFUSES"
            if case.target:
                policy["tree_unchanged"] = False
                assert classify(case, policy, writes) == "FAIL mutated target on refusal"
        else:
            assert classify(case, expected, writes) == "MATCH"
            assert classify(case, {"ok": False}, writes) == "FAIL new refusal"
