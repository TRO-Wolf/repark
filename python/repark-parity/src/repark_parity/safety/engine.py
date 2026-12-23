"""Run isolated local Iceberg fixtures and inspect actual commits."""

from __future__ import annotations

import hashlib
import json
import re
import time
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from repark_parity.icematrix.runner import err_info

from .corpus import INTEGER, RETRIES, Case, Record
from .dataframes import run_frame
from .refs import read_refs, run_script


def _settings(warehouse: Path, ansi: str) -> dict[str, str]:
    return {
        "spark.sql.ansi.enabled": ansi,
        "spark.sql.session.timeZone": "UTC",
        "spark.sql.caseSensitive": "false",
        "spark.sql.catalog.hc.type": "hadoop",
        "spark.sql.catalog.hc.warehouse": str(warehouse),
    }


@contextmanager
def _session(root: Any, case: Case, ns: str, warehouse: Path, oracle: bool) -> Iterator[Any]:
    if not oracle and case.kind.startswith("n"):
        import repark
        from repark._native import PyReparkSession

        config = _settings(warehouse, case.ansi)
        handle = PyReparkSession.native(config=config)
        handle.register_late_catalogs(config)
        handle.create_namespace("hc", ns, str(warehouse / ns))
        previous = repark._ANSI_NATIVE
        repark._ANSI_NATIVE = handle
        try:
            yield repark
        finally:
            repark._ANSI_NATIVE = previous
        return
    session = root.newSession()
    try:
        session.conf.set("spark.sql.ansi.enabled", case.ansi)
        if str(session.conf.get("spark.sql.ansi.enabled")).lower() != case.ansi:
            raise RuntimeError("ANSI setting did not take effect")
        session.sql(f"CREATE NAMESPACE hc.{ns}").collect()
        session.sql(f"USE hc.{ns}").collect()
        yield session
    finally:
        if not oracle:
            session.stop()


def _rows(rows: list[Any], integer: bool) -> list[list[Any]]:
    if integer:
        return sorted([list(row) for row in rows], key=repr)
    return sorted([[None if v is None else str(v) for v in row] for row in rows], key=json.dumps)


def _shape(frame: Any, integer: bool = False) -> list[str]:
    return [
        ("" if integer else f"{field.name}:") + field.dataType.simpleString()
        for field in frame.schema.fields
    ]


def _error(exc: Exception) -> Record:
    info = err_info(exc)
    match = re.search(r"\[([A-Z][A-Z0-9_]+(?:\.[A-Z0-9_]+)*)\]", str(exc))
    condition = info.get("getCondition") or info.get("getErrorClass")
    code = condition or (match.group(1) if match else type(exc).__name__)
    guard = re.search(r"GROUPING-SET-(?:ALIAS-KEY|EQUAL-KEYS)-1", str(exc))
    return {"ok": False, "error": code, **({"guard": guard.group()} if guard else {})}


def _execute(session: Any, case: Case, ns: str, oracle: bool, retry: bool = False) -> Record:
    text = case.sql.replace("{ns}", ns)
    if retry:
        text = text.replace(f"hc.{ns}.u))", f"hc.{ns}.u WHERE y = 1))")
    if case.kind.startswith("py"):
        if oracle:
            from pyspark.sql import functions
        else:
            from repark import functions
    try:
        if case.kind.startswith("py"):
            frame = run_frame(session, functions, case.key, text)
        else:
            frame = session.sql(text)
        if case.kind != "pywrite":
            rows = frame.collect()
    except Exception as exc:
        return _error(exc)
    if case.target:
        return {"ok": True}
    integer = case.family == INTEGER
    return {"ok": True, "result": _rows(rows, integer), "schema": _shape(frame, integer)}


def _tree(path: Path) -> dict[str, str] | None:
    if not path.exists():
        return None
    return {
        str(p.relative_to(path)): hashlib.sha256(p.read_bytes()).hexdigest()
        if p.is_file()
        else "dir"
        for p in path.rglob("*")
    }


def _snapshots(path: Path) -> list[int]:
    metadata = path / "metadata"
    hint = metadata / "version-hint.text"
    if not hint.is_file():
        if list(metadata.glob("*.metadata.json")):
            raise ValueError("Missing version hint")
        return []
    current = metadata / f"v{int(hint.read_text())}.metadata.json"
    data = json.loads(current.read_text())
    ids = [s["snapshot-id"] for s in data.get("snapshots", [])]
    if ids and data["current-snapshot-id"] != ids[-1]:
        raise ValueError("Unexpected current snapshot")
    return ids


def read_table(spark: Any, name: str, integer: bool) -> Record:
    """Read rows and Iceberg field types independently, distinguishing absence from errors."""
    try:
        table = spark.table(name)
    except Exception as exc:
        if _error(exc)["error"] != "TABLE_OR_VIEW_NOT_FOUND":
            raise
        return {"stored": "ERR TABLE_OR_VIEW_NOT_FOUND", "fields": None}
    return {"stored": _rows(table.collect(), integer), "fields": _shape(table)}


def _run_refs(session: Any, case: Case, ns: str, path: Path) -> Record:
    result = run_script(session, case, ns, path, _error, _tree)
    listed = (path / "metadata" / "version-hint.text").is_file()
    own = read_refs(session, f"hc.{ns}.{case.target}", result["chains"], _rows) if listed else {}
    return {**result, "ns": ns, "own": own}


def _run_write(session: Any, case: Case, ns: str, warehouse: Path, oracle: bool) -> Record:
    if not case.target:
        raise ValueError(case.key)
    if case.family == INTEGER:
        width = "INT" if case.target.startswith(("t_id", "t_extra")) else "BIGINT"
        session.sql(f"CREATE TABLE {case.target} (id INT,val {width}) USING iceberg").collect()
        session.sql(f"INSERT INTO {case.target} VALUES (9,99)").collect()
    path = warehouse / ns / case.target
    before = _tree(path)
    original = _snapshots(path)
    result = _execute(session, case, ns, oracle)
    after = _tree(path)
    final = _snapshots(path)
    result.update(
        ns=ns, tree_unchanged=before == after, snapshots_before=original, snapshots_after=final
    )
    if case.key in RETRIES and not result["ok"]:
        result["empty_directory"] = before is None and after == {"metadata": "dir"}
        again = _execute(session, case, ns, oracle)
        if again["ok"] or again["error"] != result["error"] or _tree(path) != after:
            raise RuntimeError(f"{case.key}: repeated refusal changed result or target")
        if before is not None or after not in (None, {"metadata": "dir"}):
            raise RuntimeError(f"{case.key}: refusal left unexpected contents")
        retry_ns = f"{ns}retry"
        session.sql(f"CREATE NAMESPACE hc.{retry_ns}").collect()
        session.sql(f"USE hc.{retry_ns}").collect()
        for statement in case.setup:
            session.sql(statement.replace("{ns}", retry_ns)).collect()
        retry_path = warehouse / retry_ns / case.target
        for _ in range(2):
            failure = _execute(session, case, retry_ns, oracle)
            if failure != again or _tree(retry_path) != after:
                raise RuntimeError(f"{case.key}: could not reproduce refusal")
        if (
            not _execute(session, case, retry_ns, oracle, retry=True)["ok"]
            or len(_snapshots(retry_path)) != 1
        ):
            raise RuntimeError(f"{case.key}: corrected same-name retry failed")
        result["retry_ns"] = retry_ns
    return result


def inspect_writes(spark: Any, catalog: str, cases: list[Case], answers: dict[str, Record]) -> None:
    """Use the independent reader on every write, including both corrected retries."""
    for case in cases:
        if not case.target:
            continue
        start = time.perf_counter()
        value = answers[case.key]
        table = f"{catalog}.{value['ns']}.{case.target}"
        if case.steps:
            fields = read_table(spark, table, False)["fields"]
            rows = {} if fields is None else read_refs(spark, table, value["chains"], _rows)
            value.update(listed=fields is not None, fields=fields, rows=rows)
            value["readback_ms"] = round((time.perf_counter() - start) * 1000, 3)
            continue
        observed = read_table(spark, table, case.family == INTEGER)
        if value.get("retry_ns"):
            retry = read_table(spark, f"{catalog}.{value['retry_ns']}.{case.target}", False)
            if retry != {"stored": [["2", "2"], ["3", "3"]], "fields": ["id:int", "x:int"]}:
                raise ValueError(f"{case.key}: bad retry readback {retry}")
            value["retry_result"] = retry
        value.update(observed, readback_ms=round((time.perf_counter() - start) * 1000, 3))


def run_group(
    root: Any, warehouse: Path, ns: str, cases: list[Case], oracle: bool
) -> dict[str, Record]:
    """One session per immutable group, separate table for every write."""
    start = time.perf_counter()
    first = cases[0]
    results = {}
    with _session(root, first, ns, warehouse, oracle) as session:
        for statement in first.setup:
            session.sql(statement.replace("{ns}", ns)).collect()
        setup_ms = (time.perf_counter() - start) * 1000
        inputs = (
            [warehouse / ns / name for name in ("src", "boundary")]
            if first.family == INTEGER
            else [table for table in (warehouse / ns).iterdir() if table.name != first.target]
        )
        original = [_tree(path) for path in inputs]
        for case in cases:
            start = time.perf_counter()
            if case.steps:
                result = _run_refs(session, case, ns, warehouse / ns / str(case.target))
            elif case.target:
                result = _run_write(session, case, ns, warehouse, oracle)
            else:
                result = _execute(session, case, ns, oracle)
            result.update(
                action_ms=round((time.perf_counter() - start) * 1000, 3),
                setup_ms=round(setup_ms, 3) if case == first else 0,
            )
            results[case.key] = result
        if original != [_tree(path) for path in inputs]:
            raise ValueError(f"{ns}: read group changed its fixture")
    return results
