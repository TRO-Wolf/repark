"""Reconcile silver dimension attempts and independently exported Spark readbacks offline."""

from __future__ import annotations

import argparse
import hashlib
import json
from collections import Counter
from datetime import date
from pathlib import Path
from typing import Annotated, Any, Literal

import pyarrow as pa
from pydantic import BaseModel, ConfigDict, Field

from .date_spine import calendar_errors

type Digest = Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]
type Finding = Literal["affected", "unknown", "unaffected"]

DATE_SCHEMA = pa.schema(
    [
        ("calendar_date", pa.date32()),
        ("date_key", pa.int32()),
        ("year", pa.int32()),
        ("quarter", pa.int32()),
        ("month", pa.int32()),
        ("year_month", pa.int32()),
        ("year_quarter", pa.string()),
        ("month_name", pa.string()),
        ("month_short", pa.string()),
        ("day", pa.int32()),
        ("day_of_year", pa.int32()),
        ("day_of_week_iso", pa.int32()),
        ("day_name", pa.string()),
        ("day_short", pa.string()),
        ("week_of_year_iso", pa.int32()),
        ("iso_year", pa.int32()),
        ("week_start_date", pa.date32()),
        ("month_start_date", pa.date32()),
        ("month_end_date", pa.date32()),
        ("quarter_start_date", pa.date32()),
        ("quarter_end_date", pa.date32()),
        ("year_start_date", pa.date32()),
        ("year_end_date", pa.date32()),
        ("prior_year_date", pa.date32()),
        ("prior_month_date", pa.date32()),
        ("is_weekend", pa.bool_()),
        ("is_month_end", pa.bool_()),
        ("is_quarter_end", pa.bool_()),
        ("is_year_end", pa.bool_()),
    ]
)


class Attempt(BaseModel):
    """Reference private evidence by SHA-256, retaining gaps explicitly."""

    model_config = ConfigDict(strict=True, extra="forbid")
    run: Digest
    action: Literal["created", "existing", "skipped", "unknown"] = "unknown"
    history: Digest | None = None
    before: Digest | None = None
    after: Digest | None = None
    consumers: Digest | None = None
    writer: Digest | None = None
    resolved_sql: Digest | None = None
    views: Digest | None = None
    frame_plan: Digest | None = None
    inputs: Digest | None = None
    ansi: bool | None = None
    start: str | None = None
    end: str | None = None
    replay_proof: Digest | None = None
    observed: Digest | None = None
    replay: Digest | None = None


class Inventory(BaseModel):
    """Keep the scheduler denominator separate from available evidence."""

    model_config = ConfigDict(strict=True, extra="forbid")
    expected: list[Digest] = Field(min_length=1)
    attempts: list[Attempt]


def _read_export(path: Path, digest: str) -> pa.Table:
    payload = path.read_bytes()
    if hashlib.sha256(payload).hexdigest() != digest:
        raise ValueError("Export digest mismatch")
    return pa.ipc.open_file(pa.BufferReader(payload)).read_all()


def _bag(table: pa.Table) -> Counter[tuple[Any, ...]]:
    return Counter(zip(*(column.to_pylist() for column in table.columns), strict=True))


def compare_dates(observed: pa.Table, replay: pa.Table, start: date, end: date) -> str:
    """Compare the full Spark schema and null-preserving row bags for a calendar interval."""
    if (
        replay.column_names != DATE_SCHEMA.names
        or replay.schema.types != DATE_SCHEMA.types
        or end < start
    ):
        return "invalid_reference"
    days = replay.column(0).to_pylist()
    if (
        len(days) != (end - start).days + 1
        or None in days
        or len(set(days)) != len(days)
        or min(days) != start
        or max(days) != end
    ):
        return "invalid_reference"
    if not observed.schema.equals(replay.schema):
        return "schema_difference"
    if _bag(observed) != _bag(replay):
        return "row_difference"
    return "calendar_difference" if calendar_errors(replay) else "equal"


def _check_create(record: Attempt, root: Path) -> str:
    if record.before is not None or record.after is None:
        return "unverified_commit"
    if not (
        record.replay_proof and record.observed and record.replay and record.start and record.end
    ):
        return "missing_replay"
    observed = root / f"{record.run}.observed.arrow"
    replay = root / f"{record.run}.replay.arrow"
    try:
        if observed.samefile(replay):
            return "shared_export"
        result = compare_dates(
            _read_export(observed, record.observed),
            _read_export(replay, record.replay),
            date.fromisoformat(record.start),
            date.fromisoformat(record.end),
        )
    except (ValueError, OSError, pa.ArrowException, OverflowError):
        return "invalid_export"
    if result != "equal":
        return result
    if any(
        field is None
        for field in (
            record.writer,
            record.resolved_sql,
            record.views,
            record.frame_plan,
            record.ansi,
            record.inputs,
        )
    ):
        return "missing_context"
    return result


def _finding(reason: str) -> Finding:
    if reason in {"row_difference", "schema_difference"}:
        return "affected"
    if reason == "equal":
        return "unaffected"
    return "unknown"


def reconcile(inventory: Inventory, root: Path) -> list[dict[str, str]]:
    """Classify each expected attempt, including absent runs and previously created tables."""
    records = {item.run: item for item in inventory.attempts}
    expected = set(inventory.expected)
    if len(expected) != len(inventory.expected) or len(records) != len(inventory.attempts):
        raise ValueError("Duplicate run")
    if not records.keys() <= expected:
        raise ValueError("Unexpected run")
    origins: dict[str, str] = {}
    results = []
    for run in inventory.expected:
        record = records.get(run)
        reason = "missing_attempt"
        if record is not None:
            if not record.history:
                reason = "missing_history"
            elif record.action == "created":
                reason = _check_create(record, root)
            elif record.action in {"existing", "skipped"}:
                reason = "unverified_snapshot"
                if record.before and record.before == record.after:
                    reason = origins.get(record.before, "unverified_origin")
            else:
                reason = "unknown_action"
            if reason == "equal" and not record.consumers:
                reason = "missing_lineage"
            if record.action == "created" and record.history and record.after:
                if record.after in origins:
                    raise ValueError("Conflicting creators")
                origins[record.after] = reason
        results.append({"run": run, "finding": _finding(reason), "reason": reason})
    return results


def _unique_fields(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("Duplicate field")
    return result


def main() -> int:
    """Write a redacted report and return nonzero for incomplete or discrepant evidence."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("inventory", type=Path)
    args = parser.parse_args()
    try:
        data = json.loads(args.inventory.read_bytes(), object_pairs_hook=_unique_fields)
        results = reconcile(Inventory.model_validate(data), args.inventory.parent)
    except (ValueError, OSError, RecursionError):
        print(json.dumps({"error": "invalid_inventory"}))
        return 2
    print(json.dumps(results))
    return int(any(row["finding"] != "unaffected" for row in results))


if __name__ == "__main__":
    raise SystemExit(main())
