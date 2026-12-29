from __future__ import annotations

import json
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from _dataframe_alias_session_names_cases import (
    KINDS,
    SESSIONS,
    STAGES,
    card_probe,
    name_beside_alias,
    two_frames_one_thread,
    two_frames_two_threads,
)

from repark.spark import functions
from repark.spark.sql import SparkSession

RECORDED = json.loads(
    (Path(__file__).parent / "dataframe_alias_session_names_spark.json").read_text()
)


def run_in_session(
    root: Path, second_catalog: bool, scenario: Callable[[Any], dict[str, Any]]
) -> dict[str, Any]:
    builder = SparkSession.builder.appName("dataframe-alias-session-names").config(
        "spark.sql.warehouse.dir", str(root / "warehouse")
    )
    if second_catalog:
        builder = (
            builder.config("spark.sql.catalog.hc", "org.apache.iceberg.spark.SparkCatalog")
            .config("spark.sql.catalog.hc.type", "hadoop")
            .config("spark.sql.catalog.hc.warehouse", str(root / "hc"))
        )
    session = builder.getOrCreate()
    try:
        return scenario(session)
    finally:
        session.stop()


def plain(got: dict[str, Any]) -> dict[str, Any]:
    return {key: value for key, value in got.items() if key != "text"}


def agrees(got: dict[str, Any], want: dict[str, Any], control: dict[str, Any] | None) -> bool:
    if plain(got) == plain(want):
        return True
    return "refused" in got and "refused" in want and control is not None and got == control


def mismatches(
    got: dict[str, dict[str, Any]],
    want: dict[str, dict[str, Any]],
    control_of: Callable[[str], dict[str, Any] | None],
) -> list[str]:
    assert set(got) == set(want), (sorted(got), sorted(want))
    return [
        f"{key}: repark {got[key]} spark {want[key]}"
        for key in sorted(want)
        if not agrees(got[key], want[key], control_of(key))
    ]


def test_the_card_probe_answers_spark(tmp_path: Path) -> None:
    got = run_in_session(tmp_path, False, lambda spark: card_probe(spark, functions))
    assert mismatches(got, RECORDED["card_probe"], lambda key: None) == []


@pytest.mark.parametrize(
    "scenario", [two_frames_one_thread, two_frames_two_threads], ids=["one-thread", "two-threads"]
)
def test_two_frames_with_one_alias_answer_their_own_rows(
    tmp_path: Path, scenario: Callable[[Any, Any], dict[str, Any]]
) -> None:
    got = run_in_session(tmp_path, False, lambda spark: scenario(spark, functions))

    def control_of(key: str) -> dict[str, Any] | None:
        if key in ("sql", "control sql"):
            return got["control sql"]
        if key.endswith("subquery"):
            return got["control subquery"]
        return None

    assert mismatches(got, RECORDED[scenario.__name__], control_of) == []


@pytest.mark.parametrize("stage", STAGES)
@pytest.mark.parametrize("kind", KINDS)
def test_a_name_beside_an_alias_answers_spark(tmp_path: Path, kind: str, stage: str) -> None:
    second_catalog = SESSIONS.get(kind) == "second-catalog"
    got = run_in_session(
        tmp_path / "aliased",
        second_catalog,
        lambda spark: name_beside_alias(spark, functions, kind, stage, True),
    )
    control = run_in_session(
        tmp_path / "control",
        second_catalog,
        lambda spark: name_beside_alias(spark, functions, kind, stage, False),
    )
    assert mismatches(got, RECORDED["names"][f"{kind}|{stage}"], control.get) == []
