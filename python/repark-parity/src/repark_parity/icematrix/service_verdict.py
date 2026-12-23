from __future__ import annotations

import json
import re
from collections import Counter, defaultdict
from collections.abc import Iterable, Mapping, Sequence
from pathlib import Path
from typing import Any, NamedTuple

from repark_parity.icematrix.cells import DATA_DIR, Cell
from repark_parity.icematrix.store import SPARK_ANSWERS, read_answers, read_json, read_overrides
from repark_parity.icematrix.verdict import UUID, classify, normalise

BOOK = DATA_DIR / "services.json"
SPARK_ON_GLUE = DATA_DIR / "spark-stand-in-glue.jsonl.gz"
EQUAL = "EQUAL"
DIFFERENCE = "CATALOG-DIFFERENCE"
NOT_APPLICABLE = "NOT-APPLICABLE"
DIFFERENT = "DIFFERENT"
GAP = "STAND-IN-GAP"
SERVICE_VERDICTS = (EQUAL, DIFFERENCE, NOT_APPLICABLE, DIFFERENT, GAP)
SECTIONS = {"differences": DIFFERENCE, "not_applicable": NOT_APPLICABLE, "findings": DIFFERENT}
AS_LOCAL = "local matrix"
TABLE_BUCKET = r"s3://[0-9a-f]{40}--table-s3"
MASKS = (
    (re.compile(UUID), "<uuid>"),
    (re.compile(r"\d{4}-\d\d-\d\d \d\d:\d\d:\d\d(?:\.\d+)?"), "<time>"),
    (re.compile(r"\d{10,}"), "<number>"),
    (re.compile(r"/[A-Za-z0-9]{16}\.parquet"), "/<name>.parquet"),
)
RULES = {
    "home": ((re.compile(rf"(?:file:)?<wh>(?:/hc)?/ns/[A-Za-z0-9_]+|{TABLE_BUCKET}"), "<table>"),),
    "metadata_file": (
        (re.compile(r"\bv(\d+)\.metadata\.json"), lambda m: f"<metadata {int(m[1]) - 1}>"),
        (re.compile(rf"\b(\d{{5}})-{UUID}\.metadata\.json"), lambda m: f"<metadata {int(m[1])}>"),
    ),
}

Answer = Mapping[str, Any]


class Judgement(NamedTuple):
    """One cell's verdict on one service catalog; `known` names what already explains it."""

    cell: str
    family: str
    verdict: str
    known: str
    why: str

    def unexpected(self) -> bool:
        """Return whether nothing on record explains the verdict."""
        return self.verdict in (DIFFERENT, GAP) and not self.known


def read_book(path: Path = BOOK) -> dict[str, dict[str, dict[str, Any]]]:
    """Return the registered entries by catalog kind and cell id; a second entry fails."""
    book: dict[str, dict[str, dict[str, Any]]] = defaultdict(dict)
    for section, verdict in SECTIONS.items():
        for entry in read_json(path)[section]:
            for kind in entry["catalogs"]:
                for cell in entry["cells"]:
                    if cell in book[kind]:
                        raise ValueError(f"{cell} on {kind}: registered twice")
                    book[kind][cell] = {**entry, "verdict": verdict}
    return dict(book)


def masked(text: str) -> str:
    """Return an error text with ids, times and random file names masked."""
    for pattern, name in MASKS:
        text = pattern.sub(name, text)
    return text


def ruled(value: Any, rules: Iterable[str]) -> Any:
    """Return a value with the entry's rules applied to every text in it."""
    text = json.dumps(value, sort_keys=True)
    for rule in rules:
        for pattern, name in RULES[rule]:
            text = pattern.sub(name, text)
    return json.loads(text)


def _refused(answer: Answer, rules: Sequence[str]) -> list[Any]:
    error = answer["error"]
    condition = error.get("getCondition") or error.get("getErrorClass")
    return [error["type"], condition, masked(ruled(error["msg"], rules))]


def unlike(
    cid: str, local: Answer, service: Answer, overrides: Mapping[str, Any], entry: Answer
) -> list[str]:
    """Return what differs between the two answers after the entry's rules."""
    rules = entry.get("rules", ())
    stopped = service["status"] == "error" and entry.get("stops", "\0") in service["error"]["msg"]
    if not stopped:
        if local["status"] != service["status"]:
            return [f"status {local['status']} -> {service['status']}"]
        if local["status"] == "error":
            same = _refused(local, rules) == _refused(service, rules)
            return [] if same else ["error"]
    orders = {**overrides.get(cid, {}).get("normalise", {}), **entry.get("normalise", {})}
    left, right = (
        normalise(cid, ruled(answer["obs"], rules), {cid: {"normalise": orders}})
        for answer in (local, service)
    )
    given = entry.get("obs", {}).get(cid, {})
    ignored = ("layout.", entry.get("without", "layout."))
    keys = [k for k in sorted(set(left) | set(right)) if not k.startswith(ignored)]
    return [k for k in keys if right.get(k) != given.get(k, left.get(k))]


def unfit(
    cid: str, local: Answer, service: Answer, overrides: Mapping[str, Any], entry: Answer
) -> list[str]:
    """Return why a service answer is not the one its entry describes."""
    if "error" not in entry:
        return unlike(cid, local, service, overrides, entry)
    if service["status"] != "error":
        return ["answers instead of refusing"]
    wanted, error = entry["error"], service["error"]
    text = f"{error['type']}: {error['msg']}"
    return [f"error lacks {part!r}" for part in wanted if part not in text]


def judge(
    cell: Cell,
    spark: Answer | None,
    local: Answer,
    service: Answer | None,
    overrides: Mapping[str, Any],
    entries: Mapping[str, dict[str, Any]],
) -> Judgement:
    """Return one cell's verdict on one service catalog."""
    cid = cell["id"]
    entry = entries.get(cid, {})
    known = entry.get("id", "")
    name = (cid, cell["family"])
    if entry.get("verdict") == NOT_APPLICABLE:
        return Judgement(*name, NOT_APPLICABLE, known, entry["why"])
    if service is None:
        return Judgement(*name, GAP, "", "no answer")
    if service["unanswered"]:
        return Judgement(*name, GAP, "", ", ".join(service["unanswered"]))
    differing = unlike(cid, local, service, overrides, {})
    if entry:
        if not differing and not entry.get("unstable"):
            return Judgement(*name, DIFFERENT, "", f"equals the local answer: retire {known}")
        problems = unfit(cid, local, service, overrides, entry)
        if problems:
            return Judgement(*name, DIFFERENT, "", f"no longer as {known}: {', '.join(problems)}")
        return Judgement(*name, entry["verdict"], known, entry["why"])
    if differing:
        return Judgement(*name, DIFFERENT, "", ", ".join(differing) + _shown(local, service))
    verdict, why = classify(cid, spark, service, cell["reg"], overrides, {})
    if verdict in (EQUAL, "SPARK-CANNOT"):
        return Judgement(*name, EQUAL, "", why)
    return Judgement(*name, DIFFERENT, AS_LOCAL, f"as on the local catalog: {why or verdict}")


def judge_all(
    kind: str,
    cells: Sequence[Cell],
    local: Mapping[str, Answer],
    service: Mapping[str, Answer],
) -> list[Judgement]:
    """Return the verdict of every cell that ran on the local catalog, against Spark as well."""
    spark, overrides = read_answers([SPARK_ANSWERS]), read_overrides()
    entries = read_book().get(kind, {})
    return [
        judge(c, spark.get(c["id"]), local[c["id"]], service.get(c["id"]), overrides, entries)
        for c in cells
        if c["id"] in local
    ]


def _shown(local: Answer, service: Answer) -> str:
    parts = [
        f"{side}: {answer['error']['type']}: {answer['error']['msg'][:200]}"
        for side, answer in (("local", local), ("service", service))
        if answer["status"] == "error"
    ]
    return "".join(f" | {part}" for part in parts)


def render_judgements(kind: str, rows: Sequence[Judgement]) -> str:
    """Return the counts by verdict and family, then every cell that is not EQUAL, as Markdown."""
    counts = Counter(row.verdict for row in rows)
    families: dict[str, Counter[str]] = defaultdict(Counter)
    for row in rows:
        families[row.family][row.verdict] += 1
    lines = [
        f"## {kind}",
        "",
        "Counts: "
        + ", ".join(f"{v} {counts[v]}" for v in SERVICE_VERDICTS)
        + f"; total {len(rows)}.",
        "",
        "| Family | Cells | " + " | ".join(SERVICE_VERDICTS) + " |",
        "|---" * (len(SERVICE_VERDICTS) + 2) + "|",
    ]
    for family, found in sorted(families.items()):
        shown = " | ".join(str(found[v]) for v in SERVICE_VERDICTS)
        lines.append(f"| {family} | {sum(found.values())} | {shown} |")
    grouped: dict[tuple[str, str], list[str]] = defaultdict(list)
    for row in rows:
        if row.verdict != EQUAL:
            grouped[row.verdict, row.known or f"UNEXPECTED: {row.why}"].append(row.cell)
    lines += ["", "| Verdict | Entry | Cells | Which |", "|---|---|---:|---|"]
    for (verdict, known), cells in sorted(grouped.items()):
        lines.append(f"| {verdict} | {known} | {len(cells)} | {', '.join(sorted(cells))} |")
    return "\n".join(lines)
