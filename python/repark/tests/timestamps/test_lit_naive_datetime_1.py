from __future__ import annotations

import json
import os
import time
from typing import Any

import pytest
from _record_lit_naive_datetime_1 import (
    FIXTURE,
    KEPT_FIXTURE,
    KEPT_FORMS,
    PROCESS_ZONES,
    REBASE_FORMS,
    REBASE_ZONE,
    VALUES,
    is_kept,
    measure_process,
    measure_rebase,
    process_zone,
    repark_open,
)

from repark import ReparkSession
from repark.spark import functions as spark_functions
from repark.spark import types as spark_types
from repark.spark.session import _reset_active_session_for_tests

_ORACLE: dict[str, Any] = json.loads(FIXTURE.read_text(encoding="utf-8"))
_SPARK: dict[str, Any] = _ORACLE["cells"]
_KEPT: dict[str, Any] = json.loads(KEPT_FIXTURE.read_text(encoding="utf-8"))["cells"]
_SPARK_FORMS: tuple[str, ...] = tuple(
    sorted({key.rsplit("|", 1)[1] for key in _SPARK if not is_kept(key)})
)

pytestmark = pytest.mark.xdist_group("test_lit_naive_datetime_1")


@pytest.fixture(scope="module")
def measured(tmp_path_factory: pytest.TempPathFactory) -> dict[str, Any]:
    warehouse = tmp_path_factory.mktemp("lit-naive-datetime-1") / "wh"
    found: dict[str, Any] = {}
    try:
        for proc in PROCESS_ZONES:
            with process_zone(proc):
                opener = repark_open(warehouse)
                found.update(measure_process(opener, spark_functions, spark_types, proc))
        with process_zone(REBASE_ZONE):
            found.update(measure_rebase(repark_open(warehouse), spark_functions, REBASE_ZONE))
    finally:
        active = ReparkSession.getActiveSession()
        if active is not None:
            active.stop()
        _reset_active_session_for_tests()
    return found


def _diff(measured: dict[str, Any], expected: dict[str, Any], keys: list[str]) -> list[str]:
    return [
        f"{key}: got {measured.get(key)!r}, want {expected[key]!r}"
        for key in keys
        if measured.get(key) != expected[key]
    ]


def test_the_oracle_covers_every_form_and_zone() -> None:
    assert _ORACLE["spark"] == "4.1.2"
    assert tuple(_ORACLE["process_zones"]) == PROCESS_ZONES
    assert _ORACLE["rebase_zone"] == REBASE_ZONE
    assert set(_KEPT) == {key for key in _SPARK if is_kept(key)}
    assert {key.rsplit("|", 1)[1] for key in _KEPT} == set(KEPT_FORMS)


def test_the_process_zone_is_restored() -> None:
    before = os.environ.get("TZ")
    with process_zone("Asia/Tokyo"):
        assert time.localtime(0).tm_hour == 9
    assert os.environ.get("TZ") == before


@pytest.mark.parametrize("form", _SPARK_FORMS)
def test_form_equals_spark(measured: dict[str, Any], form: str) -> None:
    keys = sorted(key for key in _SPARK if key.endswith(f"|{form}"))
    assert keys
    assert _diff(measured, _SPARK, keys) == []


def test_naive_lit_reads_the_process_zone_not_utc(measured: dict[str, Any]) -> None:
    tokyo = measured["Asia/Tokyo|UTC|naive_whole|lit"]
    new_york = measured["America/New_York|UTC|naive_whole|lit"]
    assert tokyo[0] == 1718420400000000
    assert new_york[0] == 1718467200000000
    assert measured["Asia/Tokyo|Asia/Tokyo|naive_pre1970|lit"][0] == -310424399750000


def test_far_year_aware_keeps_its_offset(measured: dict[str, Any]) -> None:
    for proc in PROCESS_ZONES:
        for sess in ("UTC", proc):
            assert measured[f"{proc}|{sess}|aware_utc_2300|lit"][0] == 10413792000000000
            assert measured[f"{proc}|{sess}|aware_m5_2300|lit"][0] == 10413810000250000
            assert measured[f"{proc}|{sess}|aware_utc_9999|lit"][0] == 253402257600000000


def test_a_naive_wall_before_the_1900_instant_compares_like_spark(measured: dict[str, Any]) -> None:
    keys = sorted(key for key in _SPARK if key.startswith(f"{REBASE_ZONE}|"))
    assert len(keys) == 2 * len(REBASE_FORMS)
    assert _diff(measured, _SPARK, keys) == []
    for sess in ("UTC", REBASE_ZONE):
        cell = f"{REBASE_ZONE}|{sess}|naive_19000101"
        assert [measured[f"{cell}|{form}"] for form in REBASE_FORMS] == [False, False, False, 0, []]


@pytest.mark.parametrize("form", KEPT_FORMS)
def test_session_zone_doors_keep_main(measured: dict[str, Any], form: str) -> None:
    keys = sorted(key for key in _KEPT if key.endswith(f"|{form}"))
    assert keys
    assert _diff(measured, _KEPT, keys) == []


@pytest.mark.parametrize("form", KEPT_FORMS)
def test_session_zone_doors_equal_spark_when_the_zones_match(
    measured: dict[str, Any], form: str
) -> None:
    keys = sorted(
        key for key in _KEPT if key.endswith(f"|{form}") and key.split("|")[0] == key.split("|")[1]
    )
    assert len(keys) == len(PROCESS_ZONES) * len(VALUES)
    assert _diff(measured, _SPARK, keys) == []


def test_the_named_exception_is_the_cross_door_pair(measured: dict[str, Any]) -> None:
    off = sorted(
        key
        for key in _KEPT
        if key.endswith("|collect_roundtrip") and measured.get(key) != _SPARK[key]
    )
    assert off
    assert all(key.split("|")[1] == "UTC" for key in off)
    assert all(_SPARK[key] == 1 and measured[key] == 0 for key in off)
