from __future__ import annotations

import contextlib
import getpass
import json
import logging
import multiprocessing
import os
import re
import sys
import time
from collections.abc import Iterator
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path
from typing import Any

from repark_parity.icematrix.runner import err_info
from repark_parity.safety.run import pinned_spark
from repark_parity.scoreboard.launch import THREAD_LIMITS

from .canon import digest
from .decode import Record
from .observe import Observer, current_metadata
from .rows import plain
from .script import Scenario, Step, scenarios

LOGGER = logging.getLogger(__name__)
FORMAT = 1
CATALOG = "hc"
PARTITIONS = "datafusion.execution.target_partitions"
SNAPSHOT = re.compile(r"\{snap(\d+)\}")
SETTINGS = {
    "spark.sql.ansi.enabled": "true",
    "spark.sql.session.timeZone": "UTC",
    "spark.sql.caseSensitive": "false",
    f"spark.sql.catalog.{CATALOG}.type": "hadoop",
}
SERIAL = {
    "repark.sql.allowCreateFormatVersion3": "true",
    "repark.scan.concurrency-limit": "1",
    "repark.write.max-concurrent-files": "1",
}


class MissingSnapshotError(Exception):
    """A step names a snapshot that the engine did not create."""


def _settings(root: Path) -> dict[str, str]:
    return {**SETTINGS, **SERIAL, f"spark.sql.catalog.{CATALOG}.warehouse": str(root)}


@contextlib.contextmanager
def _door(base: Any, scenario: Scenario, space: str, root: Path) -> Iterator[Any]:
    if scenario.door == "native":
        import repark
        from repark._native import PyReparkSession

        settings = _settings(root) | {PARTITIONS: str(scenario.partitions)}
        handle = PyReparkSession.native(config=settings)
        handle.register_late_catalogs(settings)
        handle.create_namespace(CATALOG, space, str(root / space))
        previous = repark._ANSI_NATIVE
        repark._ANSI_NATIVE = handle
        try:
            yield repark
        finally:
            repark._ANSI_NATIVE = previous
        return
    session = base.newSession()
    if not hasattr(session, "_jvm"):
        session.conf.set(PARTITIONS, str(scenario.partitions))
    session.conf.set("spark.sql.ansi.enabled", "true")
    session.sql(f"CREATE NAMESPACE {CATALOG}.{space}").collect()
    yield session


def _functions(session: Any) -> Any:
    if hasattr(session, "_jvm"):
        from pyspark.sql import functions
    else:
        from repark import functions
    return functions


def run_frame(session: Any, names: Record, step: tuple[str, ...]) -> None:
    """Run one DataFrame write. The step names the call and gives its query and arguments."""
    _, call, query, *arguments = step
    functions = _functions(session)
    target = names["{T}"]
    frame = session.sql(query)
    if call in {"create", "replace"}:
        writer = frame.writeTo(target).using("iceberg")
        writer = writer.tableProperty("format-version", arguments[0])
        if call == "create":
            writer.partitionedBy(functions.col("p")).create()
        else:
            writer.createOrReplace()
    elif call == "append":
        frame.writeTo(target).append()
    elif call == "branch_append":
        frame.writeTo(f"{target}.branch_feat").append()
    elif call == "overwrite":
        frame.writeTo(target).overwrite(functions.col("p") == arguments[0])
    elif call == "overwrite_partitions":
        frame.writeTo(target).overwritePartitions()
    elif call == "insert_into":
        frame.write.insertInto(target)
    elif call in {"save_append", "save_overwrite"}:
        mode = call.removeprefix("save_")
        frame.write.format("iceberg").mode(mode).saveAsTable(target)
    elif call == "merge":
        condition = functions.col("t.id") == functions.col("q.id")
        writer = frame.alias("q").mergeInto(target, condition)
        writer.whenMatched().updateAll().whenNotMatched().insertAll().merge()
    else:
        raise ValueError(f"Unknown DataFrame call {call}")


def _failure(error: Exception, observer: Observer) -> Record:
    info = err_info(error)
    text = info["msg"].splitlines()[0] if info["msg"] else ""
    return {
        "error": info.get("getCondition") or info.get("getErrorClass") or info["type"],
        "message": observer.canon.text(text)[:300],
    }


def _answer(rows: list[Any], observer: Observer) -> list[Any]:
    out = []
    for row in rows:
        pairs = row.asDict().items()
        out.append(
            {
                name: bool(value) if "bytes" in name else observer.canon.scalar(plain(value))
                for name, value in pairs
            }
        )
    return sorted(out, key=digest)


def _expand(text: str, names: Record, observer: Observer) -> str:
    known = {label[1:]: number for number, label in observer.canon.snapshots.items()}
    for number in SNAPSHOT.findall(text):
        if number not in known:
            raise MissingSnapshotError(f"no snapshot S{number}")
        text = text.replace(f"{{snap{number}}}", str(known[number]))
    for name, value in names.items():
        text = text.replace(name, value)
    return text


def _run(session: Any, step: Step, names: Record, observer: Observer) -> tuple[Record, list[Any]]:
    try:
        if isinstance(step, tuple):
            run_frame(session, names, tuple(_expand(part, names, observer) for part in step))
            return {"outcome": "ok"}, []
        text = _expand(step, names, observer)
        rows = session.sql(text).collect()
        return {"outcome": "ok"}, rows if text.startswith("CALL") else []
    except Exception as error:
        return {"outcome": _failure(error, observer)}, []


def _read(session: Any, target: str, table: Path, scenario: Scenario, audit: bool) -> Record:
    path = current_metadata(table)
    if path is None:
        return {}
    out: Record = {}
    for name, ref in json.loads(path.read_text()).get("refs", {}).items():
        suffix = f".{ref['type']}_{name}" if audit or name != "main" else ""
        if suffix and scenario.door == "native":
            raise ValueError("The native scenario has no second ref")
        try:
            rows = session.sql(f"SELECT * FROM {target}{suffix}").collect()
            out[name] = [[plain(value) for value in row] for row in rows]
        except Exception as error:
            out[name] = {"error": err_info(error)["type"]}
    return out


def run_scenario(base: Any, scenario: Scenario, root: Path) -> Record:
    """Run one scenario and return the canonical record of every step."""
    space = re.sub(r"\W", "_", scenario.name)
    target = f"{CATALOG}.{space}.t"
    names = {
        "{T}": target,
        "{S}": f"{CATALOG}.{space}.s",
        "{N}": f"{space}.t",
        "{C}": CATALOG,
    }
    table = root / space / "t"
    observer = Observer(root / space, table, getpass.getuser())
    steps: list[Record] = []
    audit = False
    with _door(base, scenario, space, root) as session:
        for text in scenario.setup:
            session.sql(_expand(text, names, observer)).collect()
        for step in scenario.steps:
            if step[0] == "conf":
                if len(step) == 3:
                    session.conf.set(step[1], step[2])
                else:
                    session.conf.unset(step[1])
                if step[1] == "spark.wap.branch":
                    audit = len(step) == 3
                steps.append({"step": list(step)})
                continue
            started = time.perf_counter()
            record = {"step": step if isinstance(step, str) else list(step)}
            outcome, answer = _run(session, step, names, observer)
            record.update(outcome)
            record.update(observer.step(_read(session, target, table, scenario, audit)))
            if answer:
                record["answer"] = _answer(answer, observer)
            steps.append(record)
            LOGGER.debug("%s %.3f", scenario.name, time.perf_counter() - started)
    return {"steps": steps, "shared": observer.canon.shared}


def _batch(chosen: list[Scenario], package: Path, root: Path) -> dict[str, Record]:
    os.environ["TZ"] = "UTC"
    time.tzset()
    sys.path.insert(0, str(package))
    import repark
    from repark import _native

    for module in (repark, _native):
        if not Path(str(module.__file__)).resolve().is_relative_to(package):
            raise RuntimeError(f"Wrong package loaded: {module.__file__}")
    builder = repark.ReparkSession.builder.appName("ice-golden")
    for key, value in _settings(root).items():
        builder = builder.config(key, value)
    base = builder.getOrCreate()
    try:
        return {scenario.name: run_scenario(base, scenario, root) for scenario in chosen}
    finally:
        base.stop()


def choose(only: tuple[str, ...], doors: tuple[str, ...] = ("spark", "native")) -> list[Scenario]:
    """Return the scenarios whose names start with one of the given prefixes."""
    chosen = [item for item in scenarios() if item.door in doors]
    if only:
        chosen = [item for item in chosen if item.name.startswith(only)]
    if not chosen:
        raise ValueError("No scenario matched")
    return chosen


def record_wheel(package: Path, root: Path, workers: int, only: tuple[str, ...] = ()) -> Record:
    """Run the script on an installed package, one table at a time in each worker process."""
    chosen = choose(only)
    root.mkdir(parents=True, exist_ok=True)
    os.environ.update(dict.fromkeys(THREAD_LIMITS, "1"))
    jobs = min(workers, len(chosen))
    found: dict[str, Record] = {}
    context = multiprocessing.get_context("spawn")
    with ProcessPoolExecutor(max_workers=jobs, mp_context=context) as pool:
        tasks = [pool.submit(_batch, chosen[i::jobs], package, root) for i in range(jobs)]
        for task in tasks:
            found.update(task.result())
    return assemble([(item.name, found[item.name]) for item in chosen])


def record_spark(root: Path, only: tuple[str, ...] = ()) -> Record:
    """Run the Spark-door part of the script on the pinned Spark and Iceberg runtime."""
    os.environ["TZ"] = "UTC"
    time.tzset()
    root.mkdir(parents=True, exist_ok=True)
    base = pinned_spark(root, root)
    tables = root / CATALOG
    try:
        chosen = choose(only, ("spark",))
        return assemble([(item.name, run_scenario(base, item, tables)) for item in chosen])
    finally:
        base.stop()


def assemble(results: list[tuple[str, Record]]) -> Record:
    """Join the scenarios into one document with one copy of each shared schema."""
    shared: Record = {}
    tables: Record = {}
    for name, result in results:
        shared.update(result["shared"])
        tables[name] = result["steps"]
    return {"format": FORMAT, "shared": shared, "tables": tables}
