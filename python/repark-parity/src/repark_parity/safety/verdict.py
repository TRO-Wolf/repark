"""Keep containment, equality, incompatibility and data loss separate."""

from __future__ import annotations

import hashlib
import json
from collections import Counter
from pathlib import Path

from .corpus import INTEGER, RETRIES, Case, Record

REFERENCE = Path(__file__).with_name("write_reference.json")
EMPTY_CREATES = {"f4-w-ctas-p0n", "f4-w-save-p0n"}
EMPTY_MERGES = {"f4-w-merge-p0n-cow", "f4-w-merge-p0n-mor"}
ABSENT = "ERR TABLE_OR_VIEW_NOT_FOUND"


def load_writes() -> dict[str, list]:
    """Validate the frozen write schemas and snapshot counts measured with Spark."""
    raw = REFERENCE.read_bytes()
    if (
        hashlib.sha256(raw).hexdigest()
        != "09b5ce350b31693137ab46b577def795a410845c3cc04f27a35a57da89b884f9"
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
            if (
                not oracle
                and case.key in EMPTY_CREATES
                and not after
                and not actual["tree_unchanged"]
            ):
                return None
            if (
                not oracle
                and case.key in EMPTY_MERGES
                and after == before
                and actual["tree_unchanged"]
            ):
                return None
            return "unexpected snapshot count"
        if actual["tree_unchanged"]:
            return "missing write"
        return None
    if before != after:
        return "committed on refusal"
    if not actual["tree_unchanged"] and (
        oracle or case.key not in RETRIES or not actual.get("empty_directory")
    ):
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
        if case.target and len(actual["snapshots_after"]) != writes[case.key][2]:
            return "MATCH_WITH_EMPTY_WRITE_DIFFERENCE"
        return "MATCH"
    if case.family == INTEGER:
        return "EXPECTED_OVERFLOW"
    if actual.get("empty_directory"):
        return "DIRECTORY_RESIDUE"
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
        if verdict.startswith("FAIL"):
            failures.append(case.key)
            record.update(
                expected=case.spark, baseline=case.baseline, write_reference=writes.get(case.key)
            )
        records.append(record)
    return {
        "passed": not failures,
        "failures": failures,
        "executed": len(records),
        "counts": dict(Counter(r["verdict"] for r in records)),
        "cases": records,
    }
