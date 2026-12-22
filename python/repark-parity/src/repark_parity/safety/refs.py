from __future__ import annotations

import json
from collections.abc import Callable
from pathlib import Path
from typing import Any

from .corpus import Case, Record

VIEW = ("acts", "left", "listed", "fields", "rows", "chains")
FAILURES = {
    "acts": "accepted or refused unlike Spark",
    "left": "mutated target on refusal",
    "listed": "wrong table presence",
    "fields": "wrong stored schema",
    "rows": "wrong rows on a ref",
    "chains": "snapshot history changed",
}
GAPS = {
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
    "merge-on-read MERGE that only adds rows is labelled overwrite, not append": {
        "fz_009_v3_m_p",
    },
}


def table_metadata(path: Path) -> Record | None:
    """Return the metadata that the version hint names, or None when no table exists."""
    folder = path / "metadata"
    hint = folder / "version-hint.text"
    if not hint.is_file():
        if list(folder.glob("*.metadata.json")):
            raise ValueError("Missing version hint")
        return None
    return json.loads((folder / f"v{int(hint.read_text())}.metadata.json").read_text())


def read_chains(metadata: Record | None) -> dict[str, list[str]]:
    """Return each ref's snapshot operations from the root to its head."""
    if metadata is None:
        return {}
    known = {item["snapshot-id"]: item for item in metadata.get("snapshots") or []}
    chains = {}
    for name, ref in sorted((metadata.get("refs") or {}).items()):
        chain = []
        cursor: int | None = ref["snapshot-id"]
        while cursor is not None:
            chain.append(known[cursor]["summary"]["operation"])
            cursor = known[cursor].get("parent-snapshot-id")
        chains[f"{ref['type']}:{name}"] = chain[::-1]
    return chains


def read_refs(session: Any, table: str, chains: dict[str, list[str]], rows: Callable) -> Record:
    """Return the rows on main and on every other ref, read with SQL."""
    names = {"main": table}
    for ref in chains:
        kind, name = ref.split(":", 1)
        if name != "main":
            names[name] = f"{table}.{kind}_{name}"
    return {
        name: rows(session.sql(f"SELECT * FROM {target}").collect(), False)
        for name, target in names.items()
    }


def _write_nothing(session: Any, call: str, target: str, source: str) -> None:
    empty = session.sql(f"SELECT * FROM {source} WHERE id < 0")
    if call == "save":
        empty.write.saveAsTable(target)
    elif call in {"save_overwrite", "save_append"}:
        empty.write.mode(call.removeprefix("save_")).saveAsTable(target)
    elif call == "writeto_create":
        empty.writeTo(target).using("iceberg").create()
    elif call == "writeto_replace":
        empty.writeTo(target).using("iceberg").createOrReplace()
    else:
        raise ValueError(f"Unknown DataFrame call {call}")


def _act(session: Any, step: Record, ns: str) -> None:
    if "frame" in step:
        _write_nothing(session, step["frame"], f"hc.{ns}.t", f"hc.{ns}.s")
    else:
        session.sql(step["sql"].replace("{ns}", ns)).collect()


def _changed(before: Record | None, after: Record | None) -> list[str]:
    old, new = before or {}, after or {}
    names = {name for name in old.keys() | new.keys() if old.get(name) != new.get(name)}
    if (before is None) != (after is None):
        names.add(".")
    return sorted(name for name in names if not name.endswith(".crc"))


def run_script(
    session: Any, case: Case, ns: str, path: Path, code: Callable, tree: Callable
) -> Record:
    """Run every step in order and list what each refused step left behind."""
    acts: list[str] = []
    left: dict[str, list[str]] = {}
    for step in case.steps:
        if "conf" in step:
            key, value = step["conf"]
            if value is None:
                session.conf.unset(key)
            else:
                session.conf.set(key, value)
            continue
        if "fixture" in step:
            session.sql(step["fixture"].replace("{ns}", ns)).collect()
            continue
        before = tree(path)
        try:
            _act(session, step, ns)
        except Exception as exc:
            if changed := _changed(before, tree(path)):
                left[str(len(acts))] = changed
            acts.append(code(exc)["error"])
        else:
            acts.append("ok")
    return {
        "acts": acts,
        "ok": all(act == "ok" for act in acts),
        "left": left,
        "chains": read_chains(table_metadata(path)),
    }


def view(answer: Record) -> Record:
    """Return the compared part of an answer, with each act reduced to accepted or refused."""
    acts = ["ok" if act == "ok" else "refused" for act in answer["acts"]]
    return {**{key: answer[key] for key in VIEW}, "acts": acts}


def gaps(key: str) -> list[str]:
    """Return the recorded reasons why this case differs from Spark, or nothing."""
    return [reason for reason, keys in GAPS.items() if key in keys]


def _is_known_gap(case: Case, found: Record) -> bool:
    expected = view(case.spark)
    same = all(found[key] == expected[key] for key in VIEW if key != "chains")
    return bool(gaps(case.key)) and same and found["chains"] == case.baseline["chains"]


def classify_script(case: Case, actual: Record, oracle: bool) -> str:
    """Return a match, a named difference from Spark, or the first failed comparison."""
    expected, found = view(case.spark), view(actual)
    if not oracle and actual["own"] != actual["rows"]:
        return "FAIL engine and Spark read different rows"
    if found != expected:
        if not oracle and _is_known_gap(case, found):
            return "DIFFERS_FROM_SPARK"
        first = next(key for key in VIEW if found[key] != expected[key])
        return f"FAIL {FAILURES[first]}"
    known = case.spark if oracle else case.baseline
    if view(known)["acts"] == found["acts"] and known["acts"] != actual["acts"]:
        return "FAIL changed refusal"
    if not oracle and view(case.baseline) != expected:
        return "IMPROVED"
    return "MATCH" if "ok" in actual["acts"] else "BOTH_REFUSE"
