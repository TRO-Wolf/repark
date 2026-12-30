from __future__ import annotations

import json
import re
from typing import Any

NOT_RUN = "not run"
NOT_LEARNED = "not learned"
SERVICE_CODE = re.compile(
    r"\bcode: (?:Some\()?\"([A-Za-z][\w.]*)\"|<Code>([A-Za-z][\w.]*)</Code>"
    r"|: ([A-Z][A-Za-z]*Exception): "
)


def service_error(text: str) -> str | None:
    found = SERVICE_CODE.search(text)
    return None if found is None else found.group(1) or found.group(2) or found.group(3)


def answer(record: dict[str, Any]) -> str:
    if "compared" in record:
        facts = sorted(record["compared"].items())
        known = "; ".join(f"{key}: {value}" for key, value in facts if value is not None)
        unknown = ", ".join(key for key, value in facts if value is None)
        if not unknown:
            return known
        return "; ".join(part for part in (f"{NOT_LEARNED}: {unknown}", known) if part)
    if record.get("ok") is None:
        return NOT_RUN
    if not record["ok"] and "attempts" in record:
        shown = f"{NOT_LEARNED}: {record.get('service_error') or record.get('error_text')}"
        return shown if record["attempts"] == 1 else f"{shown} after {record['attempts']} attempts"
    if not record["ok"]:
        shown = f"refused: {record.get('service_error') or record.get('error_type')}"
        if record.get("answered_by") == "repark":
            return f"{shown}, by RePark before any request"
        return shown
    if record.get("notices"):
        return f"ok, with a notice: {service_error(' '.join(record['notices'])) or 'of RePark'}"
    value = record.get("value")
    if record.get("step") in ("show", "left", "listed after the drop", "listed before"):
        return listed_answer(record.get("table"), value)
    if "same_as_before" in record:
        return f"same location as before: {record['same_as_before']}"
    return "ok" if value is None else f"ok {json.dumps(value, sort_keys=True)}"


def listed_answer(table: str | None, value: list[str] | None) -> str:
    if value is None:
        return "ok"
    if not value:
        return "none"
    if table is not None and value == [table]:
        return "as written"
    if table is not None and value == [table.lower()]:
        return "in lower case"
    return f"other: {', '.join(value)}"


def step_key(record: dict[str, Any]) -> tuple[str, str, str]:
    return (str(record.get("cell")), str(record.get("name") or ""), str(record.get("step")))


def answers(records: list[dict[str, Any]], cell: str) -> dict[tuple[str, str, str], str]:
    return {step_key(record): answer(record) for record in records if record.get("cell") == cell}


def steps_of(records: list[dict[str, Any]], cell: str) -> dict[tuple[str, str, str], Any]:
    return {step_key(record): record for record in records if record.get("cell") == cell}


def lost(record: dict[str, Any] | None) -> bool:
    if record is None:
        return False
    if "compared" in record:
        return None in record["compared"].values()
    return "attempts" in record and record.get("ok") is False


def differs(ours: dict[str, Any] | None, theirs: dict[str, Any] | None) -> bool:
    if ours is not None and theirs is not None and "compared" in ours and "compared" in theirs:
        mine = ours["compared"]
        found = theirs["compared"].items()
        return any(value is not None and value != mine.get(key) for key, value in found)
    if lost(theirs):
        return False
    return (NOT_RUN if ours is None else answer(ours)) != (
        NOT_RUN if theirs is None else answer(theirs)
    )


def sameness(ours: dict[tuple[str, str, str], Any], theirs: dict[tuple[str, str, str], Any]) -> str:
    keys = sorted(set(ours) | set(theirs))
    if any(differs(ours.get(key), theirs.get(key)) for key in keys):
        return "no"
    return NOT_LEARNED if any(lost(theirs.get(key)) for key in keys) else "yes"


def not_learned(cell: str, found: dict[tuple[str, str, str], str]) -> str:
    facts = found.get((cell, "", "compared"), "")
    if facts.startswith(f"{NOT_LEARNED}: "):
        return facts.removeprefix(f"{NOT_LEARNED}: ").partition(";")[0]
    steps = [key[2] for key, shown in found.items() if shown.startswith(f"{NOT_LEARNED}: ")]
    return ", ".join(steps)


def bucket_answer(shown: str) -> str:
    if "AccessDeniedException" in shown:
        return "refused"
    if "NotFoundException" in shown:
        return "absent"
    if shown == "ok":
        return "listed"
    return shown if shown == NOT_RUN else "other"


def cell_text(value: Any) -> str:
    return str(value).replace("|", "\\|").replace("\n", " ")
