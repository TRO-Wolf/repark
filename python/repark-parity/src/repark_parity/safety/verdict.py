"""Keep containment, equality, incompatibility and data loss separate."""

from __future__ import annotations

import hashlib
import json
from collections import Counter
from pathlib import Path

from .corpus import INTEGER, RETRIES, Case, Record
from .refs import classify_script, gaps

REFERENCE = Path(__file__).with_name("write_reference.json")
ABSENT = "ERR TABLE_OR_VIEW_NOT_FOUND"


def load_writes() -> dict[str, list]:
    """Validate the frozen write schemas and snapshot counts measured with Spark."""
    raw = REFERENCE.read_bytes()
    if (
        hashlib.sha256(raw).hexdigest()
        != "1579e754ff7a8ab9f71abc7a2c94b4614dba9cb839ebf6413d02b880281f8108"
    ):
        raise ValueError("Unreviewed Spark write reference")
    return json.loads(raw)


def _check_write(case: Case, actual: Record, reference: list, oracle: bool) -> str | None:
    fields, start, end = reference
    before, after = actual["snapshots_before"], actual["snapshots_after"]
    if len(before) != start or len(set(after)) != len(after) or after[:start] != before:
        return "snapshot history changed"
    if actual["ok"]:
        if actual["stored"] != case.spark["stored"]:
            return "wrong stored rows"
        if actual["fields"] != fields:
            return "wrong stored schema"
        if len(after) != end:
            return "unexpected snapshot count"
        if actual["tree_unchanged"]:
            return "missing write"
        return None
    if before != after:
        return "committed on refusal"
    if not actual["tree_unchanged"] or actual.get("empty_directory"):
        return "mutated target on refusal"
    if case.key in RETRIES and actual.get("retry_result") != {
        "stored": [["2", "2"], ["3", "3"]],
        "fields": ["id:int", "x:int"],
    }:
        return "missing or incorrect retry"
    expected = case.spark if oracle else case.baseline
    if actual["stored"] != expected["stored"] or actual["fields"] != (
        None if expected["stored"] == ABSENT else fields
    ):
        return "unexpected table after refusal"
    return None


def classify(case: Case, actual: Record, writes: dict[str, list], oracle: bool = False) -> str:
    """Return a named failure, match, improvement or tracked refusal."""
    if case.steps:
        return classify_script(case, actual, oracle)
    expected = case.spark
    baseline = case.baseline
    if actual["ok"]:
        if not expected["ok"]:
            return "FAIL unexpected commit" if case.target else "FAIL unexpected answer"
        if not case.target and (
            actual["result"] != expected["result"] or actual["schema"] != expected["schema"]
        ):
            return "FAIL wrong read rows or schema"
    else:
        expected_error = expected if oracle else baseline
        if expected_error["ok"] or case.key == "x-alias-shadow-insert":
            return "FAIL new refusal"
        if actual["error"] != expected_error["error"] or actual.get("guard") != expected_error.get(
            "guard"
        ):
            return "FAIL changed refusal"
    if case.target:
        failure = _check_write(case, actual, writes[case.key], oracle)
        if failure:
            return f"FAIL {failure}"
    if actual["ok"]:
        if not baseline["ok"] and not oracle:
            return "IMPROVED"
        return "MATCH"
    if case.family == INTEGER:
        return "EXPECTED_OVERFLOW"
    return "REPARK_REFUSES" if expected["ok"] else "BOTH_REFUSE"


def evaluate(
    cases: list[Case], observed: dict[str, Record], live: dict[str, Record] | None
) -> Record:
    """Fail closed on incomplete coverage and live oracle drift."""
    keys = {c.key for c in cases}
    if (
        not keys
        or len(keys) != len(cases)
        or keys != observed.keys()
        or (live is not None and keys != live.keys())
    ):
        raise ValueError("Incomplete, duplicate or unexpected case IDs")
    writes = load_writes()
    records = []
    failures = []
    differences = []
    for case in cases:
        actual = observed[case.key]
        verdict = classify(case, actual, writes)
        record = {"id": case.key, "family": case.family, "verdict": verdict, "actual": actual}
        if live is not None:
            check = classify(case, live[case.key], writes, True)
            record.update(live=live[case.key], reference_check=check)
            if check.startswith("FAIL"):
                verdict = f"FAIL Spark drift: {check}"
                record["verdict"] = verdict
        if verdict == "DIFFERS_FROM_SPARK":
            answer = {"spark": case.spark["chains"], "repark": actual["chains"]}
            differences.append({"id": case.key, "reasons": gaps(case.key), **answer})
        if verdict.startswith("FAIL"):
            failures.append(case.key)
            record.update(
                expected=case.spark, baseline=case.baseline, write_reference=writes.get(case.key)
            )
        records.append(record)
    return {
        "passed": not failures,
        "failures": failures,
        "differences_from_spark": differences,
        "executed": len(records),
        "counts": dict(Counter(r["verdict"] for r in records)),
        "cases": records,
    }
