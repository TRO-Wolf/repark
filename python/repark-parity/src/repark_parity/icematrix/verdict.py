from __future__ import annotations

import json
import re
from collections import Counter, defaultdict
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from repark_parity.icematrix.cells import Cell

REPO_ROOT = Path(__file__).resolve().parents[5]
REGISTRY_PATH = REPO_ROOT / "docs" / "spark-sql-iceberg-parity.md"
VERDICTS: tuple[str, ...] = (
    "EQUAL",
    "DIFFERENT",
    "REFUSED-UNREGISTERED",
    "NOT-PARSED",
    "REFUSED-REGISTERED",
    "SPARK-CANNOT",
    "NOT-MEASURED",
)
OVERRIDE_VERDICTS = frozenset({"EQUAL", "SPARK-CANNOT"})
NORMALISERS = frozenset(
    {"snapshot_ref", "stats_file", "staging_id", "commit_order", "row_id_unordered"}
)
EPOCH_RANK = "epoch_ms_rank:"
HEADING = re.compile(r"^#{2,4} ([A-Z][A-Za-z0-9]*(?:-[A-Za-z0-9]+)+) — (.*)$")
ROW_MENTION = re.compile(r"\b[A-Z][A-Z0-9]*(?:-[A-Z0-9]+)+\b")
PARSE_PATTERN = re.compile(
    r"PARSE_SYNTAX_ERROR|ParseException|syntax error|Syntax error|sql parser error"
    r"|Expected: |expected .* found|PARSE_",
    re.IGNORECASE,
)
SNAPSHOT_LABEL = re.compile(r"^S\d+$")
UUID = r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}"
STATS_FILE = re.compile(
    rf"^(?P<dir>.*/metadata/)(?P<pre>partition-stats-)?\d+-{UUID}\.(?P<ext>stats|parquet)$"
)
STAGING_ID = re.compile(
    rf"^(?P<dir>.*/metadata/copy-table-staging-)(?:{UUID}|[0-9a-f]+-[0-9a-f]+)(?P<rest>/file-list)$"
)
ROW_ID_INDEX = 2

Registry = dict[str, tuple[str, str]]
Answers = dict[str, dict[str, Any]]


def _row_status(title: str) -> str:
    for status in ("FIXED", "DECLARED", "OPEN", "BACKLOG"):
        if status in title:
            return status
    return "DECLARED-SECTION"


def read_registry(path: Path = REGISTRY_PATH) -> Registry:
    """Return each registry row id with its status and the start of its title."""
    rows: Registry = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        match = HEADING.match(line)
        if match:
            rows[match.group(1)] = (_row_status(match.group(2)), match.group(2)[:140])
    return rows


def error_text(answer: Mapping[str, Any]) -> str:
    """Return an answer's error as one line: type, condition, message."""
    error = answer.get("error", {})
    condition = (
        error.get("getCondition") or error.get("getErrorClass") or error.get("error_class") or ""
    )
    return f"{error.get('type')}: {condition} {error.get('msg', '')}".strip()


def norm_epoch_ms_rank(rows: Any, col: int) -> Any:
    """Replace an epoch-millisecond column by each row's rank `T<n>` when every value is one."""
    stamps = [r[col] if isinstance(r, list) and len(r) > col else None for r in rows]
    if not all(
        isinstance(t, int) and not isinstance(t, bool) and 10**12 <= t < 10**13 for t in stamps
    ):
        return rows
    order = sorted(range(len(stamps)), key=lambda i: stamps[i])
    return [[*r[:col], f"T{order.index(i)}", *r[col + 1 :]] for i, r in enumerate(rows)]


def norm_snapshot_ref(value: Any, seen: dict[Any, str]) -> Any:
    """Replace raw snapshot ids and `S<n>` labels by first-appearance labels `X<n>`."""
    if isinstance(value, list):
        return [norm_snapshot_ref(x, seen) for x in value]
    is_raw_id = isinstance(value, int) and not isinstance(value, bool) and abs(value) >= 2**32
    if is_raw_id or (isinstance(value, str) and SNAPSHOT_LABEL.match(value)):
        return seen.setdefault(value, f"X{len(seen)}")
    return value


def norm_stats_file(value: Any) -> Any:
    """Replace the `<snapshot>-<uuid>` part of a statistics file name."""
    if isinstance(value, list):
        return [norm_stats_file(x) for x in value]
    match = STATS_FILE.match(value) if isinstance(value, str) else None
    if not match:
        return value
    return f"{match['dir']}{match['pre'] or ''}<snapshot>-<uuid>.{match['ext']}"


def norm_staging_id(value: Any) -> Any:
    """Replace the random id of a `copy-table-staging-` directory."""
    if isinstance(value, list):
        return [norm_staging_id(x) for x in value]
    match = STAGING_ID.match(value) if isinstance(value, str) else None
    return f"{match['dir']}<id>{match['rest']}" if match else value


def norm_commit_order(value: Any) -> Any:
    """Sort a commit sequence so its order does not count."""
    if not isinstance(value, list):
        return value
    return sorted(value, key=lambda x: json.dumps(x, sort_keys=True, default=str))


def norm_row_id_unordered(value: Any) -> Any:
    """Move the `_row_id` column out of each row into one sorted list after the rows."""
    if not isinstance(value, list):
        return value
    if not all(isinstance(r, list) and len(r) > ROW_ID_INDEX for r in value):
        return value
    rows = [list(r) for r in value]
    row_ids = sorted((r[ROW_ID_INDEX] for r in rows), key=lambda x: json.dumps(x, default=str))
    for row in rows:
        row[ROW_ID_INDEX] = None
    return [*rows, row_ids]


def _apply_rule(rule: str, value: Any, seen: dict[Any, str], where: str) -> Any:
    if rule == "snapshot_ref":
        return norm_snapshot_ref(value, seen)
    if rule == "stats_file":
        return norm_stats_file(value)
    if rule == "staging_id":
        return norm_staging_id(value)
    if rule.startswith(EPOCH_RANK):
        return norm_epoch_ms_rank(value, int(rule.split(":", 1)[1]))
    if rule == "commit_order":
        return norm_commit_order(value)
    if rule == "row_id_unordered":
        return norm_row_id_unordered(value)
    raise ValueError(f"overrides: unknown normalise rule {rule!r} for {where}")


def normalise(cid: str, obs: Mapping[str, Any], overrides: Mapping[str, Any]) -> dict[str, Any]:
    """Apply a cell's override normalise rules to one engine's observations."""
    rules = overrides.get(cid, {}).get("normalise")
    out = dict(obs)
    if not rules:
        return out
    seen: dict[Any, str] = {}
    for key in sorted(rules):
        if key in out:
            for rule in rules[key]:
                out[key] = _apply_rule(rule, out[key], seen, f"{cid}.{key}")
    return out


def _refusal(
    cid: str, repark: Mapping[str, Any], hints: Sequence[str], registry: Registry
) -> tuple[str, str]:
    message = error_text(repark)
    hits = [i for i in ROW_MENTION.findall(message) if i in registry]
    known = [h for h in hints if h in registry]
    lowered = message.lower()
    if (
        PARSE_PATTERN.search(message)
        and "not implemented" not in lowered
        and "not supported" not in lowered
    ):
        return "NOT-PARSED", (hits or known or [""])[0]
    if hits:
        return "REFUSED-REGISTERED", hits[0]
    if known and registry[known[0]][0] != "FIXED":
        return "REFUSED-REGISTERED", known[0]
    return "REFUSED-UNREGISTERED", (f"hint {known[0]} ({registry[known[0]][0]})" if known else "")


def observation_diff(
    cid: str, spark: Mapping[str, Any], repark: Mapping[str, Any], overrides: Mapping[str, Any]
) -> list[str]:
    """Return the observation keys whose normalised values differ."""
    left = normalise(cid, spark["obs"], overrides)
    right = normalise(cid, repark["obs"], overrides)
    return [k for k in sorted(set(left) | set(right)) if left.get(k) != right.get(k)]


def classify(
    cid: str,
    spark: Mapping[str, Any] | None,
    repark: Mapping[str, Any] | None,
    hints: Sequence[str],
    overrides: Mapping[str, Any],
    registry: Registry,
) -> tuple[str, str]:
    """Return one cell's verdict and its reason."""
    if cid in overrides and "verdict" in overrides[cid]:
        return overrides[cid]["verdict"], overrides[cid].get("why", "override")
    if spark is None or repark is None:
        return "NOT-MEASURED", "spark missing" if spark is None else "repark missing"
    if spark["status"] == "error" and repark["status"] == "error":
        return "SPARK-CANNOT", "both refuse"
    if spark["status"] == "error":
        return "DIFFERENT", "repark accepts what Spark refuses"
    if repark["status"] == "error":
        return _refusal(cid, repark, hints, registry)
    diffs = observation_diff(cid, spark, repark, overrides)
    if not diffs:
        return "EQUAL", ""
    if all(k.startswith("layout.") for k in diffs):
        return "EQUAL", "layout-only: " + ",".join(diffs)
    return "DIFFERENT", "obs differ: " + ",".join(diffs)


def _answer_text(answer: Mapping[str, Any] | None) -> str | None:
    if answer is None:
        return None
    return answer["status"] if answer["status"] == "ok" else "ERR " + error_text(answer)[:400]


def matrix_row(
    cell: Cell,
    spark: Mapping[str, Any] | None,
    repark: Mapping[str, Any] | None,
    overrides: Mapping[str, Any],
    registry: Registry,
) -> dict[str, Any]:
    """Return one cell's matrix row: verdict, reason, both answers in short, the differences."""
    cid = cell["id"]
    verdict, why = classify(cid, spark, repark, cell["reg"], overrides, registry)
    row: dict[str, Any] = {
        "id": cid,
        "family": cell["family"],
        "group": cell["group"],
        "title": cell["title"],
        "v": cell["v"],
        "reg_hint": list(cell["reg"]),
        "verdict": verdict,
        "why": why,
        "spark": _answer_text(spark),
        "repark": _answer_text(repark),
        "spark_step": None if spark is None else spark.get("error_step"),
        "repark_step": None if repark is None else repark.get("error_step"),
    }
    if verdict == "DIFFERENT" and spark and repark:
        left = normalise(cid, spark["obs"], overrides)
        right = normalise(cid, repark["obs"], overrides)
        keys = sorted(set(left) | set(right))
        row["diff"] = {
            k: {"spark": left.get(k), "repark": right.get(k)}
            for k in keys
            if left.get(k) != right.get(k)
        }
    if cid in overrides:
        row["note"] = overrides[cid].get("why")
    return row


def check_bound(
    cells: Sequence[Cell], answers: Answers, digests: Mapping[str, str], engine: str
) -> None:
    """Refuse answers from another engine or recorded against another cell source."""
    known = {c["id"]: c["family"] for c in cells}
    for cid, answer in answers.items():
        if cid not in known:
            raise ValueError(f"{engine} answer {cid} names no cell")
        if answer.get("engine") != engine:
            raise ValueError(f"{cid}: answer engine {answer.get('engine')!r}, expected {engine!r}")
        if answer.get("source_sha256") != digests[known[cid]]:
            raise ValueError(f"{cid}: answer was recorded against another {known[cid]} source")


def build_matrix(
    cells: Sequence[Cell],
    spark: Answers,
    repark: Answers,
    overrides: Mapping[str, Any],
    registry: Registry,
    meta: Mapping[str, Any],
) -> dict[str, Any]:
    """Return the matrix: its provenance, verdict counts, counts by family and every cell's row."""
    rows = [
        matrix_row(c, spark.get(c["id"]), repark.get(c["id"]), overrides, registry) for c in cells
    ]
    counts = Counter(r["verdict"] for r in rows)
    by_family: dict[str, Counter[str]] = defaultdict(Counter)
    for row in rows:
        by_family[row["family"]][row["verdict"]] += 1
    return {
        "meta": dict(meta),
        "counts": {v: counts[v] for v in VERDICTS if counts[v]},
        "by_family": {f: dict(sorted(c.items())) for f, c in sorted(by_family.items())},
        "cells": rows,
    }
