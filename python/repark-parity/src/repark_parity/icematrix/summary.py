from __future__ import annotations

from collections import Counter, defaultdict
from collections.abc import Callable, Mapping, Sequence
from typing import Any

from repark_parity.icematrix.verdict import VERDICTS, observation_diff

WRITE_SURFACES = (
    ("W-INSERT", "INSERT"),
    ("W-DFMERGE", "MERGE"),
    ("W-MERGE", "MERGE"),
    ("W-UPDATE", "UPDATE"),
    ("W-DELETE", "DELETE"),
    ("W-DF", "DataFrame writer"),
)
TIME_TRAVEL = ("R-TT", "R-REF", "R-TAG", "R-BRANCH")
NOT_ANSWERED = ("SPARK-CANNOT", "NOT-MEASURED")

Row = Mapping[str, Any]


def surface(row: Row) -> str:
    """Return a cell's surface: its group, with reads and writes split by statement kind."""
    cid, group = row["id"], row["group"]
    if group == "READ":
        if cid.startswith("R-MT"):
            return "READ metadata tables"
        return "READ time travel/refs" if cid.startswith(TIME_TRAVEL) else "READ other"
    if group == "WRITE":
        for prefix, name in WRITE_SURFACES:
            if cid.startswith(prefix):
                return f"WRITE {name}"
        return "WRITE other"
    return group


def format_version(row: Row) -> str:
    """Return a cell's table format version as `format v<n>`."""
    return f"format v{row['v']}"


def spark_answered(counts: Mapping[str, int]) -> int:
    """Return how many cells Spark answers: all cells less SPARK-CANNOT and NOT-MEASURED."""
    return sum(counts.values()) - sum(counts.get(v, 0) for v in NOT_ANSWERED)


def percent(part: int, whole: int) -> str:
    """Return a share as a percentage with one decimal, or `n/a` for an empty whole."""
    return f"{100.0 * part / whole:.1f}" if whole else "n/a"


def split(rows: Sequence[Row], key: Callable[[Row], str]) -> dict[str, Counter[str]]:
    """Return the verdict counts of each key's cells."""
    out: dict[str, Counter[str]] = defaultdict(Counter)
    for row in rows:
        out[key(row)][row["verdict"]] += 1
    return dict(sorted(out.items()))


def _table(title: str, groups: Mapping[str, Counter[str]]) -> list[str]:
    head = (
        "| "
        + title
        + " | cells | "
        + " | ".join(VERDICTS)
        + " | EQUAL % all | EQUAL % Spark answers |"
    )
    lines = [head, "|---" * (len(VERDICTS) + 4) + "|"]
    for name, counts in groups.items():
        total = sum(counts.values())
        answered = spark_answered(counts)
        cells = " | ".join(str(counts.get(v, 0)) for v in VERDICTS)
        equal = counts.get("EQUAL", 0)
        lines.append(
            f"| {name} | {total} | {cells} | {percent(equal, total)} | {percent(equal, answered)} |"
        )
    return lines


def render_summary(matrix: Mapping[str, Any]) -> str:
    """Return the matrix's Markdown summary: counts, the two percentages, the four splits."""
    rows = matrix["cells"]
    counts = Counter(r["verdict"] for r in rows)
    total = len(rows)
    answered = spark_answered(counts)
    equal = counts.get("EQUAL", 0)
    meta = matrix.get("meta", {})
    lines = [
        f"# Iceberg parity matrix {meta.get('date', '?')} at `{meta.get('commit', '?')}`",
        "",
        f"Package profile `{meta.get('profile', '?')}`; "
        f"Spark answers `{meta.get('spark_answers', '?')}`.",
        "",
        "Counts: "
        + ", ".join(f"{v} {counts[v]}" for v in VERDICTS if counts[v])
        + f"; total {total}.",
        "",
        f"EQUAL {equal} of {total} cells = {percent(equal, total)} %; "
        f"{equal} of {answered} cells Spark answers = {percent(equal, answered)} %.",
        "",
    ]
    splits = (
        ("family", lambda r: r["family"]),
        ("group", lambda r: r["group"]),
        ("surface", surface),
        ("format version", format_version),
    )
    for title, key in splits:
        lines += [f"## By {title}", "", *_table(title, split(rows, key)), ""]
    return "\n".join(lines)


def compare_matrices(base: Mapping[str, Any], head: Mapping[str, Any]) -> dict[str, Any]:
    """Return what moved between two matrices cell by cell and every cell that left EQUAL."""
    before = {r["id"]: r["verdict"] for r in base["cells"]}
    after = {r["id"]: r["verdict"] for r in head["cells"]}
    shared = sorted(set(before) & set(after))
    moved = [{"id": c, "from": before[c], "to": after[c]} for c in shared if before[c] != after[c]]
    transitions = Counter(f"{m['from']} -> {m['to']}" for m in moved)
    return {
        "moved": moved,
        "transitions": dict(transitions.most_common()),
        "left_equal": [m["id"] for m in moved if m["from"] == "EQUAL"],
        "only_base": sorted(set(before) - set(after)),
        "only_head": sorted(set(after) - set(before)),
    }


def render_comparison(comparison: Mapping[str, Any]) -> str:
    """Return a comparison as Markdown: the transitions, then every moved cell."""
    lines = [
        f"Moved: {len(comparison['moved'])} cells; left EQUAL: {len(comparison['left_equal'])}."
    ]
    lines += [f"- {name}: {n}" for name, n in comparison["transitions"].items()]
    lines += ["", "| cell | from | to |", "|---|---|---|"]
    lines += [f"| {m['id']} | {m['from']} | {m['to']} |" for m in comparison["moved"]]
    for key in ("only_base", "only_head"):
        if comparison[key]:
            lines.append(f"{key}: {', '.join(comparison[key])}")
    return "\n".join(lines)


def agree(
    left: Mapping[str, Mapping[str, Any]],
    right: Mapping[str, Mapping[str, Any]],
    overrides: Mapping[str, Any],
    ids: Sequence[str],
) -> dict[str, Any]:
    """Return how two answer sets of one engine agree: raw, after normalising, in layout, or not."""
    out: dict[str, Any] = {
        "same": [],
        "normalised": [],
        "layout": [],
        "different": [],
        "missing": [],
    }
    for cid in ids:
        a, b = left.get(cid), right.get(cid)
        if a is None or b is None:
            out["missing"].append(cid)
        elif a["status"] == b["status"] and a["obs"] == b["obs"]:
            out["same"].append(cid)
        elif a["status"] == b["status"] == "ok":
            raw = observation_diff(cid, a, b, {})
            left_over = observation_diff(cid, a, b, overrides)
            bucket = "normalised"
            if left_over:
                layout_only = all(k.startswith("layout.") for k in left_over)
                bucket = "layout" if layout_only else "different"
            out[bucket].append({"id": cid, "keys": raw, "after_overrides": left_over})
        else:
            out["different"].append({"id": cid, "keys": ["status"], "after_overrides": ["status"]})
    return out
