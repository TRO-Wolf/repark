"""Exercise private evidence reconciliation on disposable Arrow exports."""

from __future__ import annotations

import hashlib
import json
import sys
from datetime import date
from pathlib import Path
from typing import Any

import pyarrow as pa
import pytest

from repark_parity.date_spine import calendar_errors, calendar_fields
from repark_parity.silver import DATE_SCHEMA, Inventory, compare_dates, main, reconcile

_RUN = "a" * 64
_SNAPSHOT = "b" * 64
_NEXT = "c" * 64
_FIRST = date(2028, 2, 28)
_LAST = date(2028, 2, 29)


def _table() -> pa.Table:
    return pa.Table.from_pylist(
        [calendar_fields(_FIRST), calendar_fields(_LAST)], schema=DATE_SCHEMA
    )


def _write(root: Path, name: str, table: pa.Table) -> str:
    path = root / f"{_RUN}.{name}.arrow"
    with pa.ipc.new_file(path, table.schema) as writer:
        writer.write_table(table)
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _create(root: Path) -> dict[str, Any]:
    return {
        "run": _RUN,
        "action": "created",
        "history": "1" * 64,
        "after": _SNAPSHOT,
        "consumers": "2" * 64,
        "writer": "3" * 64,
        "resolved_sql": "4" * 64,
        "views": "5" * 64,
        "frame_plan": "6" * 64,
        "ansi": False,
        "inputs": "7" * 64,
        "start": _FIRST.isoformat(),
        "end": _LAST.isoformat(),
        "replay_proof": "8" * 64,
        "observed": _write(root, "observed", _table().take([1, 0])),
        "replay": _write(root, "replay", _table()),
    }


def _existing(action: str = "existing") -> dict[str, Any]:
    return {
        "run": _NEXT,
        "action": action,
        "history": "9" * 64,
        "before": _SNAPSHOT,
        "after": _SNAPSHOT,
        "consumers": "2" * 64,
    }


def _findings(root: Path, *records: dict[str, Any]) -> list[str]:
    inventory = Inventory.model_validate({"expected": [_RUN, _NEXT], "attempts": list(records)})
    return [row["finding"] for row in reconcile(inventory, root)]


@pytest.mark.parametrize("action", ["existing", "skipped"])
def test_reuse_needs_the_actual_creator(tmp_path: Path, action: str) -> None:
    """Do not clear an old snapshot just because this attempt never wrote."""
    create = _create(tmp_path)
    reuse = _existing(action)
    assert _findings(tmp_path, reuse, create) == ["unaffected", "unaffected"]
    assert _findings(tmp_path, reuse) == ["unknown", "unknown"]
    assert _findings(tmp_path, create, reuse | {"before": _RUN}) == ["unaffected", "unknown"]
    assert _findings(tmp_path, create, reuse | {"after": _RUN}) == ["unaffected", "unknown"]


@pytest.mark.parametrize(
    "field",
    [
        "after",
        "writer",
        "history",
        "resolved_sql",
        "views",
        "frame_plan",
        "ansi",
        "inputs",
        "consumers",
        "start",
        "end",
        "replay_proof",
        "observed",
        "replay",
    ],
)
def test_missing_evidence(tmp_path: Path, field: str) -> None:
    """Preserve missing context as unknown even on a successful row comparison."""
    record = _create(tmp_path)
    del record[field]
    assert _findings(tmp_path, record) == ["unknown", "unknown"]


@pytest.mark.parametrize("change", ["duplicate", "cell", "type", "nullability", "missing"])
def test_propagate_damage(tmp_path: Path, change: str) -> None:
    """Propagate an affected creation to every reuse of that same snapshot."""
    table = _table()
    observed = {
        "duplicate": table.take([1, 1]),
        "cell": table.set_column(1, "date_key", pa.array([20280228, None], type=pa.int32())),
        "type": table.set_column(1, "date_key", table.column(1).cast(pa.int64())),
        "nullability": table.set_column(
            1, pa.field("date_key", pa.int32(), False), table.column(1)
        ),
        "missing": table.slice(0, 0),
    }[change]
    record = _create(tmp_path)
    record["observed"] = _write(tmp_path, "observed", observed)
    assert _findings(tmp_path, record, _existing()) == ["affected", "affected"]


def test_reject_incomplete_reference() -> None:
    """An identical partial, duplicate or truncated reference cannot clear a run."""
    table = _table()
    for bad in [table.take([0, 0]), table.slice(0, 1), table.select(["calendar_date"])]:
        assert compare_dates(bad, bad, _FIRST, _LAST) == "invalid_reference"


def test_export_integrity(tmp_path: Path) -> None:
    """Reject a changed digest, missing file, shared inode and malformed IPC."""
    record = _create(tmp_path)
    assert _findings(tmp_path, record | {"observed": _RUN})[0] == "unknown"
    path = tmp_path / f"{_RUN}.observed.arrow"
    path.unlink()
    assert _findings(tmp_path, record)[0] == "unknown"
    path.hardlink_to(tmp_path / f"{_RUN}.replay.arrow")
    assert _findings(tmp_path, record | {"observed": record["replay"]})[0] == "unknown"
    path.unlink()
    path.write_bytes(b"broken")
    record["observed"] = hashlib.sha256(b"broken").hexdigest()
    assert _findings(tmp_path, record)[0] == "unknown"


def test_cli_exits_and_redaction(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: Any
) -> None:
    """Reject ambiguous inventories without echoing private input or file paths."""
    path = tmp_path / "inventory.json"
    monkeypatch.setattr(sys, "argv", ["silver", str(path)])
    good = _create(tmp_path)
    path.write_text(json.dumps({"expected": [_RUN], "attempts": [good]}))
    assert main() == 0
    assert json.loads(capsys.readouterr().out)[0]["finding"] == "unaffected"
    path.write_text(json.dumps({"expected": [_RUN], "attempts": []}))
    assert main() == 1
    assert json.loads(capsys.readouterr().out)[0]["reason"] == "missing_attempt"
    for bad in [
        {"expected": [], "attempts": []},
        {"expected": [_RUN, _RUN], "attempts": []},
        {"expected": [_RUN], "attempts": [good, good]},
        {"expected": [_NEXT], "attempts": [good]},
        {"expected": [_RUN], "attempts": [good | {"writer": "sensitive"}]},
        {"expected": [_RUN], "attempts": [good | {"ansi": "false"}]},
        {"expected": [_RUN], "attempts": [good | {"sql": "sensitive"}]},
    ]:
        path.write_text(json.dumps(bad))
        assert main() == 2
        assert json.loads(capsys.readouterr().out) == {"error": "invalid_inventory"}
    path.write_text('{"expected":["' + _RUN + '"],"attempts":[],"attempts":[]}')
    assert main() == 2


@pytest.mark.parametrize("name", DATE_SCHEMA.names[1:])
def test_shared_bad_value_cannot_clear_a_snapshot(name: str) -> None:
    """Catch matching nulls in any of the 28 derived columns."""
    table = _table()
    values = table[name].to_pylist()
    values[1] = None
    bad = table.set_column(
        DATE_SCHEMA.get_field_index(name), name, pa.array(values, type=table[name].type)
    )
    assert calendar_errors(bad) == {name: 1}
    assert compare_dates(bad, bad, _FIRST, _LAST) == "calendar_difference"


def test_quarter_nulls_block_a_creation_and_its_reuse(tmp_path: Path) -> None:
    """Keep a matching job defect separate from engine-only row differences."""
    bad = _table()
    quarter = ["quarter_start_date", "quarter_end_date", "is_quarter_end"]
    for name in quarter:
        bad = bad.set_column(
            DATE_SCHEMA.get_field_index(name), name, pa.nulls(2, type=bad[name].type)
        )
    assert calendar_errors(bad) == dict.fromkeys(quarter, 2)
    record = _create(tmp_path)
    for name in ("observed", "replay"):
        record[name] = _write(tmp_path, name, bad)
    assert _findings(tmp_path, record, _existing()) == ["unknown", "unknown"]


def test_calendar_and_iso_boundaries() -> None:
    """Pin Gregorian quarter boundaries, ISO years, and clamped offsets."""
    first = calendar_fields(date(2021, 1, 1))
    assert (first["iso_year"], first["week_of_year_iso"]) == (2020, 53)
    assert first["week_start_date"] == date(2020, 12, 28)
    assert first["quarter_start_date"] == date(2021, 1, 1)
    assert first["quarter_end_date"] == date(2021, 3, 31)
    assert first["day_name"] == "Friday"
    leap = calendar_fields(date(2028, 2, 29))
    assert leap["prior_year_date"] == date(2027, 2, 28)
    assert leap["is_month_end"] and not leap["is_quarter_end"]
    march = calendar_fields(date(2028, 3, 31))
    assert march["is_quarter_end"] and march["prior_month_date"] == date(2028, 2, 29)
    last = calendar_fields(date(2028, 12, 31))
    assert last["is_year_end"] and last["is_quarter_end"]
    assert last["year_quarter"] == "2028Q4" and last["day_of_year"] == 366


@pytest.mark.parametrize("action", ["existing", "skipped"])
def test_missing_creator_lineage_survives_reuse(tmp_path: Path, action: str) -> None:
    """A later consumer list cannot supply the original creator's missing evidence."""
    create = _create(tmp_path)
    del create["consumers"]
    assert _findings(tmp_path, create, _existing(action)) == ["unknown", "unknown"]
