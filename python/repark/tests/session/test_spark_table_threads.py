from __future__ import annotations

import sys
import threading
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest

from repark import ReparkSession
from repark.errors import PySparkException

_ROWS = [(1, "a"), (2, "b")]
_JOIN_SECONDS = 120.0
_INTERNAL = (RuntimeError, KeyError, AttributeError, TypeError)


@pytest.fixture
def table_session(tmp_path: Path) -> Iterator[ReparkSession]:
    session = (
        ReparkSession.builder.appName("spark-table-threads")
        .config("spark.sql.catalog.hc", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.hc.type", "hadoop")
        .config("spark.sql.catalog.hc.warehouse", str(tmp_path / "warehouse"))
        .getOrCreate()
    )
    session.sql("CREATE NAMESPACE hc.ns")
    session.sql("CREATE TABLE hc.ns.t (id INT, s STRING) USING iceberg")
    session.sql("INSERT INTO hc.ns.t VALUES (1, 'a'), (2, 'b')")
    yield session
    session.stop()


class _Race:
    def __init__(self, session: ReparkSession) -> None:
        self.session = session
        self.guard = threading.Lock()
        self.internal: list[str] = []
        self.other: list[str] = []
        self.wrong: list[Any] = []
        self.calls = 0
        self.frames: list[Any] = []

    def call(self, action: Callable[[], Any]) -> Any:
        try:
            return action()
        except Exception as error:
            text = f"{type(error).__name__}: {error}"
            with self.guard:
                if isinstance(error, _INTERNAL) and not isinstance(error, PySparkException):
                    self.internal.append(text)
                else:
                    self.other.append(text)
            return None
        finally:
            with self.guard:
                self.calls += 1

    def rows(self, frame: Any) -> None:
        found = sorted(tuple(row) for row in frame.collect())
        if found != _ROWS:
            with self.guard:
                self.wrong.append(found)


def _run(workers: list[threading.Thread]) -> list[threading.Thread]:
    previous = sys.getswitchinterval()
    sys.setswitchinterval(1e-6)
    try:
        for worker in workers:
            worker.start()
        for worker in workers:
            worker.join(_JOIN_SECONDS)
    finally:
        sys.setswitchinterval(previous)
    return [worker for worker in workers if worker.is_alive()]


def _table_calls(race: _Race, calls: int) -> None:
    kept = []
    for _ in range(calls):
        frame = race.call(lambda: race.session.table("hc.ns.t"))
        if frame is not None:
            kept.append(frame)
    with race.guard:
        race.frames.extend(kept)


def test_spark_table_from_eight_threads_raises_no_python_internal_error(
    table_session: ReparkSession,
) -> None:
    race = _Race(table_session)
    workers = [
        threading.Thread(target=_table_calls, args=(race, 300), daemon=True) for _ in range(8)
    ]
    hung = _run(workers)
    assert hung == []
    assert race.internal == []
    assert race.other == []
    assert race.calls == 2400
    assert len(race.frames) == 2400
    for frame in race.frames[::40]:
        race.rows(frame)
    assert race.wrong == []


def _catalog_calls(race: _Race, role: int, calls: int) -> None:
    catalog = race.session.catalog
    kept = []
    for step in range(calls):
        if role == 0:
            frame = race.call(lambda: race.session.table("hc.ns.t"))
            if frame is not None:
                kept.append(frame)
                if step % 10 == 0:
                    race.call(frame.cache)
        elif role == 1:
            race.call(lambda: catalog.isCached("hc.ns.t"))
        elif role == 2:
            race.call(lambda: catalog.uncacheTable("hc.ns.t"))
        else:
            race.call(lambda: catalog.refreshTable("hc.ns.t"))
    for frame in kept[::25]:
        race.rows(frame)


def test_catalog_walks_beside_spark_table_from_threads_raise_no_python_internal_error(
    table_session: ReparkSession,
) -> None:
    race = _Race(table_session)
    roles = [0, 0, 0, 0, 1, 1, 2, 3]
    workers = [
        threading.Thread(target=_catalog_calls, args=(race, role, 300), daemon=True)
        for role in roles
    ]
    hung = _run(workers)
    assert hung == []
    assert race.internal == []
    assert race.other == []
    assert race.calls == 4 * 330 + 4 * 300
    assert race.wrong == []


def _first_use(
    session: ReparkSession, barrier: threading.Barrier, frames: list[Any], index: int
) -> None:
    barrier.wait()
    frame = session.table("hc.ns.t")
    frames[index] = frame
    frame.cache()
    session.range(2).createOrReplaceTempView(f"first_use_{index}_view")


def _lost_on_first_use(session: ReparkSession, threads: int) -> list[str]:
    barrier = threading.Barrier(threads)
    frames: list[Any] = [None] * threads
    workers = [
        threading.Thread(target=_first_use, args=(session, barrier, frames, index), daemon=True)
        for index in range(threads)
    ]
    hung = _run(workers)
    assert hung == []
    token = session._alive_token
    lost = []
    for name in (
        "catalog_table_frame_identities",
        "catalog_frame_cache_tokens",
        "cache_table_level_frames",
        "cache_frames",
    ):
        held = token.get(name)
        lost += [name for frame in frames if frame is None or held is None or frame not in held]
    tables = token.get("catalog_table_cached_frames") or {}
    lost += [
        "catalog_table_cached_frames"
        for frame in frames
        if frame is None or not any(frame in members for members in tables.values())
    ]
    handles = token.get("cache_view_handles")
    if handles is None or len(handles) < threads:
        lost.append("cache_view_handles")
    views = token.get("catalog_view_registrations") or {}
    lost += [
        "catalog_view_registrations"
        for index in range(threads)
        if not any(name.endswith(f"first_use_{index}_view") for name in views)
    ]
    return lost


def test_first_use_of_a_session_from_threads_keeps_every_frame_and_view(
    table_session: ReparkSession,
) -> None:
    lost = []
    for _ in range(40):
        fresh = table_session.newSession()
        try:
            lost += _lost_on_first_use(fresh, 8)
        finally:
            fresh.stop()
    assert lost == []


def _cache_or_walk(race: _Race, role: int, calls: int) -> None:
    kept = []
    for _ in range(calls):
        frame = race.call(lambda: race.session.table("hc.ns.t"))
        if frame is not None and role == 0:
            kept.append(frame)
            race.call(frame.cache)
    for frame in kept[::50]:
        race.rows(frame)


def test_stale_walk_beside_cache_of_the_same_table_raises_no_python_internal_error(
    table_session: ReparkSession,
) -> None:
    race = _Race(table_session)
    workers = [
        threading.Thread(target=_cache_or_walk, args=(race, role, 150), daemon=True)
        for role in (0, 0, 0, 0, 1, 1, 1, 1)
    ]
    hung = _run(workers)
    assert hung == []
    assert race.internal == []
    assert race.other == []
    assert race.calls == 4 * 300 + 4 * 150
    assert race.wrong == []


def _register_or_look_up(race: _Race, role: int, calls: int) -> None:
    for step in range(calls):
        if role == 0:
            race.call(lambda step=step: race.session.udf.register(f"udf_{id(race)}_{step}", str))
        else:
            race.call(lambda: race.session.catalog.getFunction("abs"))


def test_get_function_beside_udf_register_raises_no_python_internal_error(
    table_session: ReparkSession,
) -> None:
    for number in range(1000):
        table_session.udf.register(f"seed_{number}", str)
    race = _Race(table_session)
    workers = [
        threading.Thread(target=_register_or_look_up, args=(race, role, 100), daemon=True)
        for role in (0, 0, 0, 0, 1, 1, 1, 1)
    ]
    hung = _run(workers)
    assert hung == []
    assert race.internal == []
    assert race.other == []
    assert race.calls == 800


def _set_or_read_conf(race: _Race, role: int, index: int, calls: int) -> None:
    for step in range(calls):
        if role == 0:
            race.call(
                lambda step=step: race.session.conf.set(f"spark.repark.race.k{index}x{step}", "v")
            )
        else:
            race.call(lambda: race.session.conf.getAll)


def test_conf_get_all_beside_conf_set_raises_no_python_internal_error(
    table_session: ReparkSession,
) -> None:
    for number in range(2000):
        table_session.conf.set(f"spark.repark.seed.k{number}", "v")
    race = _Race(table_session)
    workers = [
        threading.Thread(target=_set_or_read_conf, args=(race, index % 2, index, 200), daemon=True)
        for index in range(8)
    ]
    hung = _run(workers)
    assert hung == []
    assert race.internal == []
    assert race.other == []
    assert race.calls == 1600


def _cache_or_hash(race: _Race, role: int, calls: int) -> None:
    kept: list[Any] = []
    for _ in range(calls):
        if role == 0:
            frame = race.session.range(3)
            kept = [*kept[-24:], frame]
            race.call(frame.cache)
        else:
            race.call(lambda: race.session.range(1).semanticHash())


def test_semantic_hash_beside_cache_raises_no_python_internal_error(
    table_session: ReparkSession,
) -> None:
    race = _Race(table_session)
    workers = [
        threading.Thread(target=_cache_or_hash, args=(race, role, 300), daemon=True)
        for role in (0, 0, 0, 0, 1, 1, 1, 1)
    ]
    hung = _run(workers)
    assert hung == []
    assert race.internal == []
    assert race.other == []
    assert race.calls == 2400


class _UncachedAfterAll:
    def __init__(self, barrier: threading.Barrier) -> None:
        self.barrier = barrier

    @property
    def is_cached(self) -> bool:
        self.barrier.wait()
        return False


def _is_cached(race: _Race) -> None:
    race.call(lambda: race.session.catalog.isCached("hc.ns.t"))


def test_is_cached_of_an_entry_read_by_every_thread_raises_no_python_internal_error(
    table_session: ReparkSession,
) -> None:
    race = _Race(table_session)
    table_session.catalog.cacheTable("hc.ns.t")
    cached = table_session._alive_token["catalog_cached_tables"]
    kept = cached["hc.ns.t"]
    for _ in range(20):
        stand_in = _UncachedAfterAll(threading.Barrier(8, timeout=_JOIN_SECONDS))
        cached["hc.ns.t"] = (stand_in, kept[1], kept[2])
        workers = [threading.Thread(target=_is_cached, args=(race,), daemon=True) for _ in range(8)]
        assert _run(workers) == []
    assert race.internal == []
    assert race.other == []
    assert race.calls == 160


class _Uncached:
    is_cached = False


class _ChangedInsideTheLock(dict):
    def __init__(self, lock: Any, change: Callable[[Any], None]) -> None:
        super().__init__()
        self.lock = lock
        self.change = change
        self.changed = False
        self.fresh: Any = None

    def get(self, key: Any, default: Any = None) -> Any:
        value = super().get(key, default)
        if not self.changed and self.lock._is_owned():
            self.changed = True
            self.change(self)
        return value


def _stale_entry_changed_inside_the_lock(
    session: ReparkSession, change: Callable[[Any], None]
) -> _ChangedInsideTheLock:
    from repark.spark.dataframe.cache_handle import _state_lock

    session.catalog.cacheTable("hc.ns.t")
    token = session._alive_token
    cached = _ChangedInsideTheLock(_state_lock(token), change)
    cached.fresh = token["catalog_cached_tables"]["hc.ns.t"]
    cached["hc.ns.t"] = (_Uncached(), cached.fresh[1], cached.fresh[2])
    token["catalog_cached_tables"] = cached
    return cached


def test_is_cached_of_an_entry_cleared_by_another_thread_raises_no_python_internal_error(
    table_session: ReparkSession,
) -> None:
    cached = _stale_entry_changed_inside_the_lock(table_session, dict.clear)
    table_session.catalog.isCached("hc.ns.t")
    assert cached.changed


def test_is_cached_of_an_entry_cached_again_by_another_thread_keeps_the_new_entry(
    table_session: ReparkSession,
) -> None:
    cached = _stale_entry_changed_inside_the_lock(
        table_session, lambda table: dict.__setitem__(table, "hc.ns.t", table.fresh)
    )
    table_session.catalog.isCached("hc.ns.t")
    assert cached.changed
    assert dict.get(cached, "hc.ns.t") is cached.fresh
