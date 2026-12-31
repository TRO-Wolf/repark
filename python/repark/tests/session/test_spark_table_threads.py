from __future__ import annotations

import _thread
import contextlib
import gc
import sys
import threading
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest

from repark import ReparkSession
from repark.errors import PySparkException
from repark.spark.functions import udtf

_ROWS = [(1, "a"), (2, "b")]
_JOIN_SECONDS = 120.0
_WAIT = 10.0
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


class _ChangedByAnotherThread:
    def __init__(self, change: Callable[[], Any]) -> None:
        self.change = change

    @property
    def is_cached(self) -> bool:
        other = threading.Thread(target=self.change, daemon=True)
        other.start()
        other.join(_JOIN_SECONDS)
        return False


def _stale_entry_changed_by_another_thread(
    session: ReparkSession, change: Callable[[], Any]
) -> dict[str, Any]:
    session.catalog.cacheTable("hc.ns.t")
    cached = session._alive_token["catalog_cached_tables"]
    fresh = cached["hc.ns.t"]
    cached["hc.ns.t"] = (_ChangedByAnotherThread(change), fresh[1], fresh[2])
    return cached


def test_is_cached_of_an_entry_cleared_by_another_thread_raises_no_python_internal_error(
    table_session: ReparkSession,
) -> None:
    race = _Race(table_session)
    cached = _stale_entry_changed_by_another_thread(table_session, table_session.catalog.clearCache)
    race.call(lambda: table_session.catalog.isCached("hc.ns.t"))
    assert race.internal == []
    assert race.other == []
    assert race.calls == 1
    assert "hc.ns.t" not in cached


def test_is_cached_of_an_entry_cached_again_by_another_thread_keeps_the_new_entry(
    table_session: ReparkSession,
) -> None:
    _stale_entry_changed_by_another_thread(
        table_session, lambda: table_session.catalog.cacheTable("hc.ns.t")
    )
    table_session.catalog.isCached("hc.ns.t")
    assert table_session.catalog.isCached("hc.ns.t") is True


@contextlib.contextmanager
def _unpersist_hook(hook: Callable[[Any], None]) -> Iterator[None]:
    from repark.spark.dataframe import DataFrame

    original = DataFrame.unpersist

    def hooked(self: Any, blocking: bool = False) -> Any:
        hook(self)
        return original(self, blocking)

    DataFrame.unpersist = hooked
    try:
        yield
    finally:
        DataFrame.unpersist = original


def _stale_view_frames(session: ReparkSession, made: int, cached: tuple[int, ...]) -> list[Any]:
    session.table("hc.ns.t").createOrReplaceTempView("tv")
    frames = [session.table("tv") for _ in range(made)]
    for index in cached:
        frames[index].cache()
        frames[index].count()
    session.table("hc.ns.t").createOrReplaceTempView("tv")
    return frames


def test_two_walks_of_a_stale_frame_unpersist_it_once(table_session: ReparkSession) -> None:
    race = _Race(table_session)
    (stale,) = _stale_view_frames(table_session, 1, (0,))
    entered: list[int] = []
    others: list[threading.Thread] = []

    def hook(frame: Any) -> None:
        if frame is not stale:
            return
        entered.append(threading.get_ident())
        if len(entered) == 1:
            other = threading.Thread(
                target=race.call, args=(lambda: table_session.table("tv"),), daemon=True
            )
            others.append(other)
            other.start()
            other.join(_JOIN_SECONDS)

    with _unpersist_hook(hook):
        first = threading.Thread(
            target=race.call, args=(lambda: table_session.table("tv"),), daemon=True
        )
        first.start()
        first.join(_JOIN_SECONDS)
    assert not first.is_alive()
    assert [other.is_alive() for other in others] == [False]
    assert race.internal == []
    assert race.other == []
    assert len(entered) == 1
    assert stale.is_cached is False


class _Claimant(threading.Thread):
    def __init__(self, target: Callable[[], Any], asked: threading.Event) -> None:
        super().__init__(target=target, daemon=True)
        self.asked = asked

    def is_alive(self) -> bool:
        if threading.current_thread() is not self:
            self.asked.set()
        return super().is_alive()


def test_is_cached_beside_a_walk_that_is_unpersisting_the_frame_answers_false(
    table_session: ReparkSession,
) -> None:
    race = _Race(table_session)
    (stale,) = _stale_view_frames(table_session, 1, (0,))
    asked = threading.Event()
    answers: list[Any] = []
    askers: list[threading.Thread] = []

    def ask() -> None:
        answers.append(race.call(lambda: table_session.catalog.isCached("tv")))
        asked.set()

    def hook(frame: Any) -> None:
        if frame is stale and not askers:
            asker = threading.Thread(target=ask, daemon=True)
            askers.append(asker)
            asker.start()
            asked.wait(_JOIN_SECONDS)

    with _unpersist_hook(hook):
        walker = _Claimant(lambda: race.call(lambda: table_session.table("tv")), asked)
        walker.start()
        walker.join(_JOIN_SECONDS)
        for asker in askers:
            asker.join(_JOIN_SECONDS)
    assert threading.Thread.is_alive(walker) is False
    assert [asker.is_alive() for asker in askers] == [False]
    assert race.internal == []
    assert race.other == []
    assert answers == [False]


def test_is_cached_beside_an_unpersist_waiting_for_the_askers_lock_answers_false_in_time(
    table_session: ReparkSession,
) -> None:
    race = _Race(table_session)
    (stale,) = _stale_view_frames(table_session, 1, (0,))
    user_lock = threading.Lock()
    holding = threading.Event()
    inside = threading.Event()
    got: list[bool] = []
    answers: list[Any] = []
    waited: list[float] = []
    walker = threading.Thread(
        target=race.call, args=(lambda: table_session.table("tv"),), daemon=True
    )

    def hook(frame: Any) -> None:
        if frame is stale and threading.current_thread() is walker:
            inside.set()
            got.append(user_lock.acquire(timeout=30))
            if got[-1]:
                user_lock.release()

    def ask() -> None:
        with user_lock:
            holding.set()
            inside.wait(_JOIN_SECONDS)
            started = time.monotonic()
            answers.append(race.call(lambda: table_session.catalog.isCached("tv")))
            waited.append(time.monotonic() - started)

    with _unpersist_hook(hook):
        asker = threading.Thread(target=ask, daemon=True)
        asker.start()
        holding.wait(_JOIN_SECONDS)
        walker.start()
        asker.join(_JOIN_SECONDS)
        walker.join(_JOIN_SECONDS)
    assert not asker.is_alive()
    assert not walker.is_alive()
    assert race.internal == []
    assert race.other == []
    assert answers == [False]
    assert waited[0] < 15
    assert got == [True]
    assert stale.is_cached is False


def test_is_cached_from_inside_two_unpersists_of_the_walk_answers_on_both_threads(
    table_session: ReparkSession,
) -> None:
    race = _Race(table_session)
    frames = _stale_view_frames(table_session, 2, (0, 1))
    barrier = threading.Barrier(2, timeout=_JOIN_SECONDS)
    answers: list[Any] = []

    def hook(frame: Any) -> None:
        if any(frame is mine for mine in frames):
            barrier.wait()
            answers.append(race.call(lambda: table_session.catalog.isCached("tv")))

    with _unpersist_hook(hook):
        walkers = [
            threading.Thread(
                target=race.call, args=(lambda: table_session.table("tv"),), daemon=True
            )
            for _ in range(2)
        ]
        hung = _run(walkers)
    assert hung == []
    assert race.internal == []
    assert race.other == []
    assert answers == [True, True]
    assert [frame.is_cached for frame in frames] == [False, False]


def test_the_staleness_walk_unpersists_a_views_frames_in_the_order_they_were_made(
    table_session: ReparkSession,
) -> None:
    frames = _stale_view_frames(table_session, 3, (2, 0, 1))
    order: list[int] = []

    def hook(frame: Any) -> None:
        order.extend(index for index, mine in enumerate(frames) if mine is frame)

    with _unpersist_hook(hook):
        table_session.table("tv")
    assert order == [0, 1, 2]
    assert [frame.is_cached for frame in frames] == [False, False, False]


def test_get_or_create_beside_new_session_returns_the_active_session(
    table_session: ReparkSession,
) -> None:
    seen: list[Any] = []
    real_config = ReparkSession.Builder.config

    def config(self: Any, *args: Any, **kwargs: Any) -> Any:
        if not seen:
            seen.append(None)
            asker = threading.Thread(
                target=lambda: seen.append(ReparkSession.builder.getOrCreate()), daemon=True
            )
            asker.start()
            asker.join(_JOIN_SECONDS)
        return real_config(self, *args, **kwargs)

    ReparkSession.Builder.config = config
    try:
        child = table_session.newSession()
    finally:
        ReparkSession.Builder.config = real_config
    try:
        assert len(seen) == 2
        assert seen[1] is table_session
        assert child is not table_session
        assert ReparkSession.getActiveSession() is table_session
    finally:
        for other in {id(session): session for session in (child, *seen[1:])}.values():
            if other is not table_session:
                other.stop()


@udtf(returnType="x: int")
class _OneRow:
    def eval(self) -> Iterator[tuple[int]]:
        yield (1,)


def _first_conf_use(session: ReparkSession, barrier: threading.Barrier, index: int) -> None:
    barrier.wait()
    session.udf.register(f"first_use_udf_{index}", str)
    session.conf.set(f"spark.repark.first.k{index}", "v")
    session.conf.unset(f"spark.repark.first.u{index}")
    session.udtf.register(f"first_use_udtf_{index}", _OneRow)


def _conf_lost_on_first_use(session: ReparkSession, threads: int) -> list[str]:
    barrier = threading.Barrier(threads, timeout=_JOIN_SECONDS)
    workers = [
        threading.Thread(target=_first_conf_use, args=(session, barrier, index), daemon=True)
        for index in range(threads)
    ]
    assert _run(workers) == []
    registry = session._alive_token.get("udtf_registry") or {}
    lost = []
    for index in range(threads):
        if session.conf.get(f"spark.repark.first.k{index}", None) != "v":
            lost.append(f"value {index}")
        if session.conf.get(f"spark.repark.first.u{index}", None) is not None:
            lost.append(f"unset {index}")
        if f"first_use_udtf_{index}" not in registry:
            lost.append(f"udtf {index}")
    return lost


def test_first_use_of_a_session_from_threads_keeps_every_conf_value_tombstone_and_udtf(
    table_session: ReparkSession,
) -> None:
    threads = 8
    builder = ReparkSession.builder
    for index in range(threads):
        builder = builder.config(f"spark.repark.first.u{index}", "builder")
    assert builder.getOrCreate() is table_session
    lost = []
    for _ in range(300):
        fresh = table_session.newSession()
        try:
            lost += _conf_lost_on_first_use(fresh, threads)
        finally:
            fresh.stop()
    assert lost == []


def _claim_from_a_thread_that_dies(session: ReparkSession, frame: Any) -> threading.Thread:
    def claim() -> None:
        held = threading.Lock()
        held.acquire()
        pending = session._alive_token.setdefault("catalog_frames_unpersisting", {})
        pending[frame] = (threading.current_thread(), held)

    claimant = threading.Thread(target=claim)
    claimant.start()
    claimant.join(_JOIN_SECONDS)
    return claimant


def test_is_cached_of_a_frame_claimed_by_a_thread_that_died_answers_as_with_no_claim(
    table_session: ReparkSession,
) -> None:
    (frame,) = _stale_view_frames(table_session, 1, (0,))
    claimant = _claim_from_a_thread_that_dies(table_session, frame)
    answers: list[bool] = []

    def ask() -> None:
        answers.append(table_session.catalog.isCached("tv"))
        answers.append(table_session.catalog.isCached("tv"))

    asker = threading.Thread(target=ask, daemon=True)
    asker.start()
    asker.join(_JOIN_SECONDS)
    hung = asker.is_alive()
    table_session._alive_token.get("catalog_frames_unpersisting", {}).pop(frame, None)
    assert claimant.is_alive() is False
    assert hung is False
    assert answers == [False, False]
    assert frame.is_cached is False


class _Gate(threading.Thread):
    def __init__(self, held_in_check: threading.Event, other_inside: threading.Event) -> None:
        super().__init__(target=lambda: None)
        self.held_in_check = held_in_check
        self.other_inside = other_inside

    def is_alive(self) -> bool:
        if threading.current_thread().name == "first-walker":
            self.held_in_check.set()
            self.other_inside.wait(_WAIT)
        return False


def test_a_dead_claim_replaced_by_another_walker_is_unpersisted_once(
    table_session: ReparkSession,
) -> None:
    from repark.spark.dataframe import DataFrame

    table_session.table("hc.ns.t").createOrReplaceTempView("tv")
    frame = table_session.table("tv")
    frame.cache()
    frame.count()
    table_session.table("hc.ns.t").createOrReplaceTempView("tv")
    held_in_check, other_inside, first_done = (
        threading.Event(),
        threading.Event(),
        threading.Event(),
    )
    gate = _Gate(held_in_check, other_inside)
    gate.start()
    gate.join(_WAIT)
    claim_lock = threading.Lock()
    claim_lock.acquire()
    table_session._alive_token.setdefault("catalog_frames_unpersisting", {})[frame] = (
        gate,
        claim_lock,
    )
    calls: list[str] = []
    errors: list[BaseException] = []
    original = DataFrame.unpersist

    def hooked(self: Any, blocking: bool = False) -> Any:
        if self is frame:
            calls.append(threading.current_thread().name)
            if threading.current_thread().name == "second-walker":
                other_inside.set()
                first_done.wait(_WAIT)
        return original(self, blocking)

    def walk(done: threading.Event | None) -> None:
        try:
            table_session.table("tv")
        except BaseException as error:
            errors.append(error)
        finally:
            if done is not None:
                done.set()

    first = threading.Thread(target=walk, args=(first_done,), name="first-walker", daemon=True)
    second = threading.Thread(target=walk, args=(None,), name="second-walker", daemon=True)
    DataFrame.unpersist = hooked
    try:
        first.start()
        held_in_check.wait(_WAIT)
        second.start()
        first.join(_WAIT * 3)
        second.join(_WAIT * 3)
    finally:
        DataFrame.unpersist = original
        table_session._alive_token.get("catalog_frames_unpersisting", {}).pop(frame, None)
    assert not first.is_alive()
    assert not second.is_alive()
    assert errors == []
    assert len(calls) == 1
    assert frame.is_cached is False


class _AliveToTheWalkOnly(threading.Thread):
    def __init__(self, in_wait: threading.Event, other_inside: threading.Event) -> None:
        super().__init__(target=lambda: None)
        self.in_wait = in_wait
        self.other_inside = other_inside
        self.asked = 0

    def is_alive(self) -> bool:
        if threading.current_thread().name != "asker":
            return False
        self.asked += 1
        if self.asked == 1:
            return True
        self.in_wait.set()
        self.other_inside.wait(_WAIT)
        return False


def test_is_cached_beside_a_walk_that_replaced_a_dead_claim_answers_false(
    table_session: ReparkSession,
) -> None:
    race = _Race(table_session)
    (stale,) = _stale_view_frames(table_session, 1, (0,))
    in_wait, other_inside, answered = threading.Event(), threading.Event(), threading.Event()
    owner = _AliveToTheWalkOnly(in_wait, other_inside)
    owner.start()
    owner.join(_JOIN_SECONDS)
    held = threading.Lock()
    held.acquire()
    pending = table_session._alive_token.setdefault("catalog_frames_unpersisting", {})
    pending[stale] = (owner, held)
    answers: list[Any] = []

    def hook(frame: Any) -> None:
        if frame is stale and threading.current_thread().name == "walker":
            other_inside.set()
            answered.wait(_JOIN_SECONDS)

    def ask() -> None:
        answers.append(race.call(lambda: table_session.catalog.isCached("tv")))
        answered.set()

    def walk() -> None:
        in_wait.wait(_JOIN_SECONDS)
        race.call(lambda: table_session.table("tv"))

    asker = threading.Thread(target=ask, name="asker", daemon=True)
    walker = threading.Thread(target=walk, name="walker", daemon=True)
    with _unpersist_hook(hook):
        walker.start()
        asker.start()
        asker.join(_JOIN_SECONDS)
        walker.join(_JOIN_SECONDS)
    left = pending.pop(stale, None)
    assert not asker.is_alive()
    assert not walker.is_alive()
    assert race.internal == []
    assert race.other == []
    assert answers == [False]
    assert left is None
    assert stale.is_cached is False


def test_is_cached_of_a_frame_claimed_by_a_thread_threading_did_not_start_answers_as_with_no_claim(
    table_session: ReparkSession,
) -> None:
    (stale,) = _stale_view_frames(table_session, 1, (0,))
    pending = table_session._alive_token.setdefault("catalog_frames_unpersisting", {})
    planted = threading.Event()
    owners: list[threading.Thread] = []

    def claim() -> None:
        held = threading.Lock()
        held.acquire()
        owners.append(threading.current_thread())
        pending[stale] = (owners[0], held)
        planted.set()

    _thread.start_new_thread(claim, ())
    planted.wait(_JOIN_SECONDS)
    answers: list[bool] = []

    def ask() -> None:
        answers.append(table_session.catalog.isCached("tv"))
        answers.append(table_session.catalog.isCached("tv"))

    asker = threading.Thread(target=ask, daemon=True)
    asker.start()
    asker.join(_JOIN_SECONDS)
    hung = asker.is_alive()
    left = pending.pop(stale, None)
    assert isinstance(owners[0], threading._DummyThread)
    assert hung is False
    assert answers == [False, False]
    assert left is None
    assert stale.is_cached is False


def test_short_lived_views_of_many_names_leave_a_bounded_registry_of_cached_frames(
    table_session: ReparkSession,
) -> None:
    for number in range(600):
        name = f"g{number}"
        table_session.table("hc.ns.t").createOrReplaceTempView(name)
        frame = table_session.table(name)
        frame.cache()
        frame.count()
        frame.unpersist()
        table_session.catalog.dropTempView(name)
        del frame
    gc.collect()
    tables = table_session._alive_token.get("catalog_table_cached_frames") or {}
    assert len(tables) < 200


def _configure_branch_or_read(race: _Race, role: int, index: int, calls: int) -> None:
    for step in range(calls):
        key = f"spark.repark.threads.k{index}x{step}"
        if role == 0:
            race.call(lambda key=key: ReparkSession.builder.config(key, "v").getOrCreate())
        elif role == 1:
            child = race.call(race.session.newSession)
            if child is not None:
                race.call(child.stop)
        else:
            race.call(lambda: race.session.conf.get("repark.display.max_rows"))


def test_new_session_and_display_reads_beside_builder_config_raise_no_python_internal_error(
    table_session: ReparkSession,
) -> None:
    assert ReparkSession.builder.getOrCreate() is table_session
    race = _Race(table_session)
    workers = [
        threading.Thread(
            target=_configure_branch_or_read, args=(race, role, index, 60), daemon=True
        )
        for index, role in enumerate([0, 0, 0, 1, 1, 2, 2, 2])
    ]
    hung = _run(workers)
    assert hung == []
    assert race.internal == []
    assert race.other == []
    assert race.calls == 600
    assert ReparkSession.getActiveSession() is table_session


def _register_or_query(race: _Race, role: int, index: int, calls: int) -> None:
    for step in range(calls):
        name = f"threads_{index}_{step}"
        if role == 0:
            race.call(lambda name=name: race.session.udf.register(name, str))
        elif role == 1:
            race.call(lambda name=name: race.session.udtf.register(name, _OneRow))
        else:
            race.call(lambda: race.session.sql("SELECT 1 AS x"))


def test_spark_sql_beside_udf_and_udtf_register_raises_no_python_internal_error(
    table_session: ReparkSession,
) -> None:
    table_session.udf.register("threads_seed_udf", str)
    table_session.udtf.register("threads_seed_udtf", _OneRow)
    race = _Race(table_session)
    workers = [
        threading.Thread(target=_register_or_query, args=(race, role, index, 60), daemon=True)
        for index, role in enumerate([0, 0, 1, 1, 2, 2, 2, 2])
    ]
    hung = _run(workers)
    assert hung == []
    assert race.internal == []
    assert race.other == []
    assert race.calls == 480
