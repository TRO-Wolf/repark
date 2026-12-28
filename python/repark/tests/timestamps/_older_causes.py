from __future__ import annotations

import json
from pathlib import Path
from typing import Any

FLAGS = {"nullability": "schema_diff", "render": "render_diff"}


def load_older_causes(path: Path) -> dict[str, Any]:
    older = json.loads(path.read_text(encoding="utf-8"))
    assert set(older["causes"]) == set(FLAGS)
    assert all(causes and set(causes) <= set(FLAGS) for causes in older["cells"].values())
    return older


def answers_as_spark(verdict: dict[str, Any]) -> bool:
    if verdict["class"] == "BOTH-REFUSED":
        return verdict.get("error_class_match") is not False
    return verdict["class"] == "EQUAL"


def differs_only_by_named_causes(verdict: dict[str, Any], older: dict[str, Any]) -> bool:
    causes = older["cells"].get(verdict["id"], [])
    if not causes or verdict.get("type_or_name_diff") or verdict.get("primary_value_diff"):
        return False
    flagged = {flag for flag in FLAGS.values() if verdict.get(flag)}
    return bool(flagged) and flagged <= {FLAGS[cause] for cause in causes}


def cells_off_spark(
    verdicts: dict[str, dict[str, Any]], older: dict[str, Any]
) -> list[tuple[str, str]]:
    off = [
        (key, verdict["class"])
        for key, verdict in verdicts.items()
        if not answers_as_spark(verdict) and not differs_only_by_named_causes(verdict, older)
    ]
    stale = [
        (key, "LISTED-BUT-ANSWERS-AS-SPARK")
        for key in older["cells"]
        if key not in verdicts or answers_as_spark(verdicts[key])
    ]
    return sorted(off + stale)
