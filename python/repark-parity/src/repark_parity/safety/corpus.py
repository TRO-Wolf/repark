"""Read the immutable M0 inputs and oracle, keeping acceptance policy separate."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any, NamedTuple

ROOT = Path(__file__).resolve().parents[5]
EVIDENCE = ROOT / "docs/cutover/m0-qualification-2026-12-20.jsonl"
ALIAS_CHAIN = ROOT / "docs/cutover/alias-chain-2026-12-20.jsonl"
REVIEW = ROOT / "docs/cutover/staging-review-2026-12-21.jsonl"
REFS = ROOT / "docs/cutover/branch-refs-2026-12-22.jsonl"
CASE_COUNT = 923
DIGEST = "dc0e34344a5029b3c15baa3a630e84b8b18b012088e71b338139683e77264ea3"
JAR_DIGEST = "d6ea6c5d099288daeb7d5a92061bd3d7d8f296492632b42378e5f2f0e3066242"
INTEGER = "integer-negation"
RETRIES = {"f4-w-ctas-p2n", "f4-w-save-p2n"}
SEED = (
    "CREATE TABLE src (id INT NOT NULL,a INT NOT NULL,b INT NOT NULL) USING iceberg",
    "INSERT INTO src VALUES (1,1,0),(2,2,1),(3,3,2),(4,4,5),(5,-7,3),(6,0,6)",
    "CREATE TABLE boundary (id INT,n INT,b INT,k INT,v BIGINT) USING iceberg",
    "INSERT INTO boundary VALUES (1,-128,-32768,-2147483648,-9223372036854775808),"
    "(2,127,32767,2147483647,9223372036854775807),(3,NULL,NULL,NULL,NULL),(4,0,0,0,0)",
)
type Record = dict[str, Any]


class Case(NamedTuple):
    """A stable case ID, fixture, action and separate Spark and candidate expectations."""

    key: str
    family: str
    kind: str
    sql: str
    setup: tuple[str, ...]
    ansi: str
    target: str | None
    spark: Record
    baseline: Record
    steps: tuple[Record, ...] = ()


def _integer_answer(value: Record) -> Record:
    if value["status"] == "overflow":
        return {
            "ok": False,
            "error": "ARITHMETIC_OVERFLOW",
            **({"stored": value["stored"]} if "stored" in value else {}),
        }
    if "stored" in value:
        return {"ok": True, "stored": value["stored"]}
    return {"ok": True, "result": value["rows"], "schema": value["types"]}


def _integer_case(item: Record) -> Case:
    data = item["input"]
    op, name, ansi = data["op"], data["case"], data["ansi"]
    target = f"t_{name}_{ansi}" if op == "insert" else None
    query = data["query"].replace("hc.ns.", "hc.{ns}.")
    if target:
        query = f"INSERT INTO hc.{{ns}}.{target} {query}"
    return Case(
        f"{INTEGER}/{name}/{ansi}/{op}",
        INTEGER,
        op,
        query,
        SEED,
        ansi,
        target,
        _integer_answer(item["spark"]),
        _integer_answer(item["staging"]),
    )


def load_cases() -> list[Case]:
    """Refuse edited or incomplete input, including changes to the historical baseline."""
    raw = EVIDENCE.read_bytes() + ALIAS_CHAIN.read_bytes() + REVIEW.read_bytes() + REFS.read_bytes()
    if hashlib.sha256(raw).hexdigest() != DIGEST:
        raise ValueError("M0 evidence changed. Review the inputs and regenerate live references.")
    cases = []
    for line in raw.splitlines():
        item = json.loads(line)
        if item["suite"] == INTEGER:
            cases.append(_integer_case(item))
            continue
        data = item["input"]
        expected = item.get("isolated", item)
        cases.append(
            Case(
                data["id"],
                data["family"],
                data["kind"],
                data.get("sql", ""),
                tuple(data["setup"]),
                data.get("conf", {}).get("spark.sql.ansi.enabled", "true"),
                data.get("table"),
                expected["spark"],
                expected.get("policy", expected["staging"]),
                tuple(data.get("steps", ())),
            )
        )
    if len(cases) != CASE_COUNT or len({c.key for c in cases}) != len(cases):
        raise ValueError("Missing or duplicate M0 cases")
    return cases


def group_cases(cases: list[Case], reuse: bool = True) -> list[list[Case]]:
    """Reuse only immutable SQL inputs with identical settings, or the integer sources."""
    groups: dict[object, list[Case]] = {}
    for case in cases:
        key: object = case.key
        if reuse and case.family == INTEGER:
            key = INTEGER, case.ansi
        elif reuse and case.kind == "read" and case.sql.startswith(("SELECT ", "WITH ")):
            key = case.setup, case.ansi
        groups.setdefault(key, []).append(case)
    return list(groups.values())
