"""Check completeness and drift in a private G8 replay without opening a catalog."""

from __future__ import annotations

import argparse
import hashlib
import json
from collections import Counter
from pathlib import Path
from typing import Any

_ANNEXES = ("annex-followup", "annex-jobs", "annex-scalars", "annex-settings")
_LOCAL = "38bfe3295862cdeacdd769db6837143d6ae169cbe43cfc6036579468c0393c77"
_IDENTITIES = "a0e5afb48aba278da0fb058b89eb505f116a7c004ca784cd3425151183df45d3"
_SPARK = "c4d2fb09a85a630ff45efed3f88adbb8328f2891155288389f7cd92048cf8d61"
_STATEMENTS = "e6e64df5fabb2722f6e8efff5c1e3c10119f91f4a96febc60cbab621f824513a"
_CLASSES = {
    "EQUAL",
    "BOTH-REFUSED",
    "WRONG-TYPE",
    "WRONG-VALUE",
    "NULLABILITY-ONLY",
    "REFUSED-WHERE-SPARK-ANSWERS",
    "ACCEPTED-WHERE-SPARK-REFUSED",
}
type Record = dict[str, Any]


def _wire(value: Any) -> str:
    return json.dumps(
        value, sort_keys=True, ensure_ascii=True, allow_nan=False, separators=(",", ":")
    )


def _fingerprint(rows: list[list[Any]]) -> str:
    return hashlib.sha256(_wire(sorted(rows)).encode("ascii")).hexdigest()


def _object(pairs: list[tuple[str, Any]]) -> Record:
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("Duplicate field")
    return result


def _read(path: Path) -> list[Record]:
    values = [
        json.loads(line, object_pairs_hook=_object) for line in path.read_bytes().splitlines()
    ]
    if not all(isinstance(value, dict) for value in values):
        raise ValueError("Malformed record")
    return values


def _unique(rows: list[Record], count: int) -> None:
    keys = [row["id"] for row in rows]
    if len(rows) != count or len(set(keys)) != count:
        raise ValueError("Wrong denominator")
    if any(not isinstance(key, str) or not key for key in keys):
        raise ValueError("Missing identity")
    for row in rows:
        if row["class"] not in _CLASSES:
            raise ValueError("Unexpected classification")
        if type(row["ansi"]) is not bool or not isinstance(row["zone"], str):
            raise ValueError("Missing session setting")


def _store(tables: Record) -> Record:
    if not isinstance(tables, dict) or set(tables) != {"T", "T2"}:
        raise ValueError("Missing readback")
    result = {}
    for name, record in tables.items():
        if record["present"] is False and set(record) == {"present"}:
            result[name] = record
            continue
        if record["present"] is not True or set(record) != {"present", "rows", "schema"}:
            raise ValueError("Incomplete readback")
        rows = record["rows"]
        fields = record["schema"]["fields"]
        if not isinstance(fields, list) or not fields or not isinstance(rows, list):
            raise ValueError("Invalid schema or rows")
        if any(not isinstance(row, list) or len(row) != len(fields) for row in rows):
            raise ValueError("Unexpected row width")
        result[name] = {**record, "rows": sorted(rows, key=_wire)}
    return result


def _stored_equal(row: Record, expected: Record) -> bool:
    return (
        row["stored_class"] == "STORED-EQUAL"
        and row["stored_kinds"] == []
        and row["stored_rows_differ"] is False
        and _wire(expected) == _wire(_store(row["stored"]["repark"]))
    )


def compare(records: list[Record], annex: list[Record], catalog: str) -> Record:
    """Check one complete catalog and the local annex, reporting drift independently."""
    _unique(records, 334)
    _unique(annex, 2176)
    if catalog not in ("local", "glue", "s3tables") or any(
        row["catalog"] != catalog for row in records
    ):
        raise ValueError("Mixed or unexpected catalog")
    runs = {row["run_id"] for row in records}
    if len(runs) != 1 or not all(isinstance(run, str) and run for run in runs):
        raise ValueError("Mixed or missing run")
    keys = [[r["id"], r["ansi"], r["zone"]] for r in records]
    if _fingerprint(keys) != _IDENTITIES:
        raise ValueError("Unexpected case or setting")
    stored = []
    matches = 0
    for row in records:
        expected = _store(row["stored"]["spark"])
        stored.append([row["id"], expected])
        matches += _stored_equal(row, expected)
    if _fingerprint(stored) != _SPARK:
        raise ValueError("Spark readback drift")
    ice = [[r["id"], r["class"]] for r in records]
    local = [[r["id"], r["ansi"], r["zone"], r["class"]] for r in annex]
    return {
        "catalog": catalog,
        "stored_equal": matches,
        "iceberg_cases": len(records),
        "local_cases": len(annex),
        "ansi_on": sum(r["ansi"] for r in records),
        "ansi_off": sum(not r["ansi"] for r in records),
        "statement_classes": dict(Counter(r["class"] for r in records)),
        "local_classes": dict(Counter(r["class"] for r in annex)),
        "statement_baseline_reproduced": _fingerprint(ice) == _STATEMENTS,
        "local_baseline_reproduced": _fingerprint(local) == _LOCAL,
    }


def main() -> int:
    """Return zero only for a complete replay with identical stored data and no class drift."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--catalog", choices=("local", "glue", "s3tables"), required=True)
    parser.add_argument("--records", type=Path, required=True)
    parser.add_argument("--annex", type=Path, required=True)
    parser.add_argument("--wheel", type=Path, required=True)
    parser.add_argument("--recorded-sha256", required=True)
    args = parser.parse_args()
    try:
        with args.wheel.open("rb") as stream:
            digest = hashlib.file_digest(stream, "sha256").hexdigest()
        if digest != args.recorded_sha256:
            raise ValueError("Unexpected wheel")
        annex = [row for name in _ANNEXES for row in _read(args.annex / name / "diff.jsonl")]
        result = compare(_read(args.records), annex, args.catalog)
    except (OSError, ValueError, TypeError, KeyError, RecursionError):
        print(json.dumps({"error": "invalid_or_incomplete_evidence"}))
        return 2
    result["wheel_sha256"] = digest
    print(json.dumps(result, sort_keys=True))
    return int(
        result["stored_equal"] != result["iceberg_cases"]
        or not result["statement_baseline_reproduced"]
        or not result["local_baseline_reproduced"]
    )


if __name__ == "__main__":
    raise SystemExit(main())
