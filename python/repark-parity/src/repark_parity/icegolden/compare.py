from __future__ import annotations

from typing import Any, NamedTuple

from .decode import Record

LEVELS = ("exact", "logical")
PRIORITY = ("outcome", "findings", "refs", "metadata")
ABSENT = "(absent)"
SCHEMA_LISTS = {
    "current-schema-id": ("schemas", "schema-id"),
    "default-spec-id": ("partition-specs", "spec-id"),
    "default-sort-order-id": ("sort-orders", "order-id"),
}


class Change(NamedTuple):
    """One value that differs between two recordings, at a path inside one step."""

    path: str
    left: Any
    right: Any


class StepChange(NamedTuple):
    """The differences of one step of one table."""

    table: str
    number: int
    step: Any
    changes: list[Change]


def differences(left: Any, right: Any, path: str = "") -> list[Change]:
    """Return every leaf at which two documents differ."""
    if isinstance(left, dict) and isinstance(right, dict):
        out: list[Change] = []
        for key in sorted(left.keys() | right.keys()):
            child = f"{path}.{key}" if path else key
            out += differences(left.get(key, ABSENT), right.get(key, ABSENT), child)
        return out
    if isinstance(left, list) and isinstance(right, list) and len(left) == len(right):
        return [
            change
            for index, pair in enumerate(zip(left, right, strict=True))
            for change in differences(*pair, f"{path}[{index}]")
        ]
    return [] if left == right else [Change(path, left, right)]


def resolve(value: Any, shared: Record) -> Any:
    """Replace references to shared schemas with the schemas, so that a change shows its field."""
    if isinstance(value, dict):
        return {key: resolve(item, shared) for key, item in value.items()}
    if isinstance(value, list):
        return [resolve(item, shared) for item in value]
    if isinstance(value, str) and value in shared:
        return shared[value]
    return value


def expand(steps: list[Record]) -> list[Record]:
    """Repeat the metadata of a step that did not change it."""
    out = []
    previous: Any = None
    for step in steps:
        current = dict(step)
        if current.get("metadata") == "unchanged":
            current["metadata"] = previous
        previous = current.get("metadata", previous)
        out.append(current)
    return out


def _chain(metadata: Record, snapshot: str) -> list[str]:
    known = {item["snapshot-id"]: item for item in metadata["snapshots"]}
    out: list[str] = []
    cursor: str | None = snapshot
    while cursor in known:
        out.append(known[cursor]["summary"]["operation"])
        cursor = known[cursor].get("parent-snapshot-id")
    return out[::-1]


def _type(value: Any) -> Any:
    if isinstance(value, dict):
        return {key: _type(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_type(item) for item in value]
    return value.replace(", ", ",") if str(value).startswith("decimal(") else value


def logical(step: Record) -> Record:
    """Return what a step means to a reader: outcome, table shape, refs, history and rows."""
    if "logical" in step:
        return step["logical"]
    if "outcome" not in step:
        return {}
    out: Record = {"outcome": "ok" if step["outcome"] == "ok" else "refused"}
    metadata = step.get("metadata")
    if not metadata:
        return out
    out["format-version"] = metadata["format-version"]
    for key, (group, identity) in SCHEMA_LISTS.items():
        chosen = [item for item in metadata[group] if item[identity] == metadata[key]]
        out[key.removesuffix("-id")] = _type([item["fields"] for item in chosen])
    out["refs"] = {
        name: {
            "kind": metadata["refs"][name]["type"],
            "operations": _chain(metadata, ref["snapshot"]),
            "count": ref["count"],
            "sha256": ref["sha256"],
        }
        for name, ref in step["refs"].items()
    }
    return out


def reduce(content: Record) -> Record:
    """Return a recording that keeps only the logical form of each step."""
    tables = {
        name: [{"step": step["step"], "logical": logical(step)} for step in expand(steps)]
        for name, steps in content["tables"].items()
    }
    return {"format": content["format"], "shared": {}, "tables": tables}


def compare(left: Record, right: Record, level: str = "exact") -> list[StepChange]:
    """Return the steps that differ. A script change is an error, not a difference."""
    if level not in LEVELS:
        raise ValueError(f"Unknown level {level}")
    if left["format"] != right["format"] or left["tables"].keys() != right["tables"].keys():
        raise ValueError("The recordings come from different scripts")
    out: list[StepChange] = []
    for name, steps in left["tables"].items():
        other = right["tables"][name]
        if [step["step"] for step in steps] != [step["step"] for step in other]:
            raise ValueError(f"The script changed for {name}")
        pairs = zip(expand(steps), expand(other), strict=True)
        for number, (first, second) in enumerate(pairs):
            if level == "logical":
                changes = differences(logical(first), logical(second))
            else:
                changes = differences(first, second)
                if changes:
                    changes = differences(
                        resolve(first, left["shared"]), resolve(second, right["shared"])
                    )
            if changes:
                out.append(StepChange(name, number, first["step"], changes))
    return out


def report(found: list[StepChange], limit: int = 6) -> list[str]:
    """Return readable lines: the first differing step of each table in full, then a count."""
    lines: list[str] = []
    tables = list(dict.fromkeys(item.table for item in found))
    for name in tables:
        steps = [item for item in found if item.table == name]
        first = steps[0]
        text = first.step if isinstance(first.step, str) else " ".join(first.step)
        lines.append(f"{name} step {first.number}: {text[:160]}")
        ordered = sorted(first.changes, key=_priority)
        for change in ordered[:limit]:
            lines.append(f"  {change.path}: {_short(change.left)} -> {_short(change.right)}")
        if len(first.changes) > limit:
            lines.append(f"  and {len(first.changes) - limit} more values in this step")
        if len(steps) > 1:
            lines.append(f"  and {len(steps) - 1} later steps")
    return lines


def _priority(change: Change) -> int:
    head = change.path.split(".", 1)[0].split("[", 1)[0]
    return PRIORITY.index(head) if head in PRIORITY else len(PRIORITY)


def _short(value: Any) -> str:
    text = str(value)
    return text if len(text) <= 160 else text[:157] + "..."
