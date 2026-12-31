from __future__ import annotations

import contextlib
import ctypes
import linecache
import sys
import threading
from pathlib import Path

from repark import ReparkSession


def test_a_thread_interrupted_while_it_waits_for_the_session_lock_leaves_the_session_usable(
    tmp_path: Path,
) -> None:
    from repark.spark.dataframe.cache_handle import _state_lock

    session = (
        ReparkSession.builder.appName("session-lock-interrupt")
        .config("spark.sql.catalog.hc", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.hc.type", "hadoop")
        .config("spark.sql.catalog.hc.warehouse", str(tmp_path / "warehouse"))
        .getOrCreate()
    )
    try:
        session.sql("CREATE NAMESPACE hc.ns")
        session.sql("CREATE TABLE hc.ns.t (id INT, s STRING) USING iceberg")
        session.sql("INSERT INTO hc.ns.t VALUES (1, 'a')")
        session.table("hc.ns.t").createOrReplaceTempView("tv")
        lock = _state_lock(session._alive_token)
        holding = threading.Event()
        release = threading.Event()
        waiting = threading.Event()

        def holder() -> None:
            with lock:
                holding.set()
                release.wait(60)

        finished = threading.Event()

        def victim() -> None:
            waiting.set()
            with contextlib.suppress(KeyboardInterrupt):
                session.table("tv").cache()
            finished.wait(60)

        held = threading.Thread(target=holder, daemon=True)
        held.start()
        assert holding.wait(10)
        hit = threading.Thread(target=victim, daemon=True)
        hit.start()
        assert waiting.wait(10)
        blocked = False
        for _ in range(10_000_000):
            frame = sys._current_frames().get(hit.ident)
            names = []
            while frame is not None:
                names.append((frame.f_code.co_name, frame.f_code.co_filename, frame.f_lineno))
                frame = frame.f_back
            if len(names) > 1 and names[0][0] == "__enter__" and "repark" in names[1][1]:
                blocked = True
                break
            line = linecache.getline(names[0][1], names[0][2]).strip() if names else ""
            if "repark" in names[0][1] and line.startswith("with ") and "lock" in line:
                blocked = True
                break
        assert blocked
        ctypes.pythonapi.PyThreadState_SetAsyncExc(
            ctypes.c_ulong(hit.ident), ctypes.py_object(KeyboardInterrupt)
        )
        release.set()
        held.join(30)
        done = threading.Event()

        def probe() -> None:
            session.table("tv").cache()
            session.catalog.isCached("tv")
            done.set()

        other = threading.Thread(target=probe, daemon=True)
        other.start()
        other.join(30)
        finished.set()
        hit.join(30)
        assert done.is_set()
    finally:
        session.stop()
