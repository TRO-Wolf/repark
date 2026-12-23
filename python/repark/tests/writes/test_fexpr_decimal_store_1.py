from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

import _fexpr_decimal_store_1_cells as cells
import pytest
from _live_parity import (
    LIVE,
    LIVE_SKIP_REASON,
    build_spark_iceberg_engine,
    spark_session_conf,
)

from repark import ReparkSession
from repark import functions as sf
from repark.spark.session import _reset_active_session_for_tests

ORACLE = json.loads(Path(__file__).with_name("fexpr_decimal_store_1_spark_oracle.json").read_text())
CATALOGS = {"true": "fdson", "false": "fdsoff"}
MODES = tuple(CATALOGS)
KNOWN = (
    (
        "false",
        r"\|insert select\|t[fg]\|CASE WHEN n > 2 THEN s ELSE d END$",
        "STRING-CAST-SILENT-1",
    ),
    (
        "false",
        r"\|update\|td\|(CASE WHEN n > 2 THEN s ELSE d END"
        r"|element_at\(array\(d, s\), 1\)|if\(n > 2, s, e\))$",
        "STRING-CAST-SILENT-1",
    ),
    (
        "true",
        r"\|(update where|merge update|merge insert)\|tg\|try_divide\(i, e\)$",
        "DECIMAL-TO-DOUBLE-1",
    ),
    (
        "false",
        r"\|(update where|merge update|merge insert)\|tg\|try_divide\(i, e\)$",
        "DECIMAL-TO-DOUBLE-1",
    ),
)


def build(warehouse: Path, mode: str) -> Any:
    _reset_active_session_for_tests()
    catalog = CATALOGS[mode]
    return (
        ReparkSession.builder.appName("test-fexpr-decimal-store-1")
        .config(f"spark.sql.catalog.{catalog}.type", "hadoop")
        .config(f"spark.sql.catalog.{catalog}.warehouse", str(warehouse))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.ansi.enabled", mode)
        .config("repark.sql.allowCreateFormatVersion3", "true")
        .getOrCreate()
    )


def same(found: dict[str, Any], want: dict[str, Any]) -> bool:
    if "error" in want or "error" in found:
        return "error" in want and "error" in found and found["after"] == want["after"]
    return found == want


def unlike(found: dict[str, Any], want: dict[str, Any]) -> list[tuple[str, Any, Any]]:
    keys = sorted(set(found) | set(want))
    return [
        (key, found.get(key), want.get(key))
        for key in keys
        if key not in found or key not in want or not same(found[key], want[key])
    ]


def known(mode: str, part: str) -> list[str]:
    return sorted(
        key
        for key in ORACLE["cells"][mode][part]
        if any(ansi == mode and re.search(pattern, key) for ansi, pattern, _ in KNOWN)
    )


def settled(tables: dict[str, Any], mode: str, part: str) -> dict[str, Any]:
    differing = known(mode, part)
    return {
        name: state
        for name, state in json.loads(json.dumps(tables)).items()
        if not any(key.startswith(f"{name}|") for key in differing)
    }


def measured(
    warehouse: Path, mode: str, parts: tuple[str, ...]
) -> tuple[dict[str, Any], dict[str, Any]]:
    session = build(warehouse, mode)
    try:
        found: dict[str, Any] = {}
        tables: dict[str, Any] = {}
        for part in parts:
            found[part], tables[part] = cells.measure(session, sf, CATALOGS[mode], (part,))
        return found, tables
    finally:
        session.stop()
        _reset_active_session_for_tests()


def files(warehouse: Path, table: str) -> list[str]:
    folder = warehouse / "ns" / table.rsplit(".", 1)[-1]
    return sorted(str(path.relative_to(folder)) for path in folder.rglob("*") if path.is_file())


def test_the_oracle_holds_every_part_in_both_modes() -> None:
    assert ORACLE["spark"] == "4.1.2"
    for mode, catalog in CATALOGS.items():
        assert set(ORACLE["cells"][mode]) == set(cells.PARTS)
        for part in cells.PARTS:
            assert set(ORACLE["tables"][mode][part]) == set(cells.table_names(catalog, (part,)))
        assert sum(len(found) for found in ORACLE["cells"][mode].values()) > 1000


@pytest.mark.parametrize("part", cells.PARTS)
@pytest.mark.parametrize("mode", MODES)
def test_every_door_stores_what_spark_stores(tmp_path: Path, mode: str, part: str) -> None:
    found, tables = measured(tmp_path / "wh", mode, (part,))
    want = ORACLE["cells"][mode][part]
    assert [key for key, _, _ in unlike(found[part], want)] == known(mode, part)
    assert settled(tables[part], mode, part) == settled(ORACLE["tables"][mode][part], mode, part)


@pytest.mark.parametrize("mode", MODES)
def test_a_refused_store_leaves_the_table_and_its_files(tmp_path: Path, mode: str) -> None:
    session = build(tmp_path / "wh", mode)
    catalog = CATALOGS[mode]
    session.sql(f"CREATE NAMESPACE IF NOT EXISTS {catalog}.ns").collect()
    refused = []
    try:
        for variant in ("v2 copy-on-write", "v2 merge-on-read"):
            table = f"{catalog}.ns.refused"
            for template in cells.EDGE_STATEMENTS:
                want = ORACLE["cells"][mode]["edges"][f"{variant}|edge|{template}"]
                if "error" not in want:
                    continue
                cells.fresh(session, table, variant, cells.EDGE)
                before = (files(tmp_path / "wh", table), cells.table_state(session, table))
                try:
                    session.sql(template.format(t=table)).collect()
                except Exception as error:
                    refused.append((template, cells.error_class(error)))
                else:
                    pytest.fail(f"stored where Spark refuses: {template}")
                after = (files(tmp_path / "wh", table), cells.table_state(session, table))
                assert after == before, template
    finally:
        session.stop()
        _reset_active_session_for_tests()
    assert len(refused) >= 10


@pytest.mark.skipif(not LIVE, reason=LIVE_SKIP_REASON)
@pytest.mark.parametrize("mode", MODES)
def test_spark_reads_every_stored_table_back(tmp_path: Path, mode: str) -> None:
    _, tables = measured(tmp_path / "wh", mode, cells.PARTS)
    engine = build_spark_iceberg_engine(tmp_path / "wh", catalog=CATALOGS[mode])
    with spark_session_conf(engine, (("spark.sql.ansi.enabled", mode),)):
        for part in cells.PARTS:
            stored = json.loads(json.dumps(tables[part]))
            want = settled(ORACLE["tables"][mode][part], mode, part)
            for key, table in cells.table_names(CATALOGS[mode], (part,)).items():
                read = json.loads(json.dumps(cells.table_state(engine.session, table)))
                assert read == stored[key], key
                if key in want:
                    assert read == want[key], key
