from __future__ import annotations

import contextlib
import ctypes
import faulthandler
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path
from typing import Any, NamedTuple

import pytest

GRACE = 30.0
BACKSTOP = 90.0
IDLE_STALL = 120.0
POLL = 1.0
DUMP_WAIT = 1.0
TOOL_SECONDS = 120
STALL_EXIT = 3
DIRECTORY_KEY = "repark_hang_guard_dir"
ENDED = "ended.tsv"
RECORD = 4096
PR_SET_PTRACER = 0x59616D61


class _State(NamedTuple):
    worker: str
    pid: int
    deadline: float | None
    limit: str
    nodeid: str
    changed: float


def _stderr_copy() -> int:
    try:
        return os.dup(sys.stderr.fileno())
    except (AttributeError, ValueError, OSError):
        stream = sys.__stderr__
        return os.dup(stream.fileno() if stream is not None else 2)


def _let_trace(pid: int) -> None:
    if sys.platform != "linux":
        return
    with contextlib.suppress(OSError, AttributeError):
        ctypes.CDLL(None, use_errno=True).prctl(PR_SET_PTRACER, pid, 0, 0, 0)


def _native_command(pid: int) -> list[str] | None:
    search = os.pathsep.join([str(Path(sys.executable).parent), os.environ.get("PATH", "")])
    spy = shutil.which("py-spy", path=search)
    if spy is not None:
        return [spy, "dump", "--native", "--pid", str(pid)]
    gdb = shutil.which("gdb")
    if gdb is not None:
        return [gdb, "-p", str(pid), "-batch", "-nx", "-ex", "thread apply all bt"]
    return None


def _native_stacks(pid: int) -> str:
    command = _native_command(pid)
    if command is None:
        return "hang-guard: neither py-spy nor gdb is installed, so there are no native stacks"
    try:
        done = subprocess.run(
            command, capture_output=True, text=True, timeout=TOOL_SECONDS, check=False
        )
    except (OSError, subprocess.SubprocessError) as error:
        return f"hang-guard: {command[0]} failed: {error}"
    return f"hang-guard: {' '.join(command)}\n{done.stdout}{done.stderr}"


def _read_state(path: Path) -> _State | None:
    try:
        changed = path.stat().st_mtime
        line = path.read_bytes().split(b"\n", 1)[0].decode(errors="replace")
        pid, deadline, limit, nodeid = line.split("\t", 3)
        return _State(
            path.stem, int(pid), float(deadline) if deadline else None, limit, nodeid, changed
        )
    except (OSError, ValueError):
        return None


def _ended_by(path: Path | None, nodeid: str) -> str | None:
    if path is None:
        return None
    try:
        lines = path.read_text().splitlines()
    except OSError:
        return None
    for line in lines:
        worker, _, ended = line.partition("\t")
        if ended == nodeid:
            return worker
    return None


class _Worker:
    def __init__(self, state: Path | None) -> None:
        self.fd = None if state is None else os.open(state, os.O_RDWR | os.O_CREAT, 0o600)
        self.ended = None if state is None else state.parent / ENDED
        self.stderr = _stderr_copy()
        faulthandler.register(signal.SIGUSR1, file=self.stderr, all_threads=True)
        _let_trace(os.getppid())

    def _publish(self, deadline: str, limit: str, nodeid: str) -> None:
        if self.fd is not None:
            line = f"{os.getpid()}\t{deadline}\t{limit}\t{nodeid}".encode()[: RECORD - 1]
            os.pwrite(self.fd, (line + b"\n").ljust(RECORD), 0)

    @pytest.hookimpl(tryfirst=True, optionalhook=True)
    def pytest_timeout_set_timer(self, item: pytest.Item, settings: Any) -> None:
        limit = float(settings.timeout)
        self._publish(f"{time.time() + limit + GRACE:.3f}", f"{limit:g}", item.nodeid)
        faulthandler.dump_traceback_later(limit + BACKSTOP, exit=True, file=self.stderr)

    @pytest.hookimpl(tryfirst=True)
    def pytest_runtest_setup(self, item: pytest.Item) -> None:
        worker = _ended_by(self.ended, item.nodeid)
        if worker is not None:
            pytest.fail(
                f"hang-guard: this test hung on {worker}, "
                "the guard ended it and it is not run again",
                pytrace=False,
            )

    @pytest.hookimpl(tryfirst=True, optionalhook=True)
    def pytest_timeout_cancel_timer(self, item: pytest.Item) -> None:
        faulthandler.cancel_dump_traceback_later()
        self._publish("", "", "")

    def pytest_unconfigure(self, config: pytest.Config) -> None:
        faulthandler.cancel_dump_traceback_later()
        faulthandler.unregister(signal.SIGUSR1)
        os.close(self.stderr)
        if self.fd is not None:
            os.close(self.fd)


class _Watchdog:
    def __init__(self, config: pytest.Config) -> None:
        self.config = config
        self.directory = Path(tempfile.mkdtemp(prefix="repark-hang-guard-"))
        self.stop = threading.Event()
        self.finished = threading.Event()
        self.ended: set[int] = set()
        self.moved = time.time()
        self.stderr = _stderr_copy()
        self.thread = threading.Thread(target=self._watch, name="repark-hang-guard", daemon=True)
        _let_trace(os.getpid())

    @pytest.hookimpl(optionalhook=True)
    def pytest_configure_node(self, node: Any) -> None:
        node.workerinput[DIRECTORY_KEY] = str(self.directory)

    def pytest_sessionstart(self, session: pytest.Session) -> None:
        self.thread.start()

    @pytest.hookimpl(tryfirst=True)
    def pytest_sessionfinish(self, session: pytest.Session) -> None:
        self.finished.set()

    def pytest_unconfigure(self, config: pytest.Config) -> None:
        self.stop.set()
        if self.thread.is_alive():
            self.thread.join(TOOL_SECONDS + 10)
        shutil.rmtree(self.directory, ignore_errors=True)
        os.close(self.stderr)

    def _say(self, text: str) -> None:
        reporter = self.config.pluginmanager.get_plugin("terminalreporter")
        if reporter is None:
            print(text, file=sys.stderr, flush=True)
            return
        reporter.write("\n")
        reporter.write_line(text)
        reporter.flush()

    def _watch(self) -> None:
        while not self.stop.wait(POLL):
            states = [
                state
                for state in map(_read_state, sorted(self.directory.glob("*.running")))
                if state is not None and state.pid not in self.ended
            ]
            now = time.time()
            for state in states:
                if state.deadline is not None and now >= state.deadline:
                    self._end(state)
            idle = all(state.deadline is None for state in states)
            if states and idle and not self.finished.is_set():
                quiet = now - max(self.moved, *(state.changed for state in states))
                if quiet >= IDLE_STALL:
                    self._stall(states, quiet)

    def _dump(self, pid: int) -> None:
        with contextlib.suppress(OSError):
            os.kill(pid, signal.SIGUSR1)
        time.sleep(DUMP_WAIT)
        self._say(_native_stacks(pid))

    def _end(self, state: _State) -> None:
        self.ended.add(state.pid)
        with contextlib.suppress(OSError):
            os.kill(state.pid, 0)
            self._say(
                f"hang-guard: {state.worker} (pid {state.pid}) is still running {state.nodeid} "
                f"{GRACE:g} s after its {state.limit} s limit; its Python stacks, its native "
                "stacks, then its end follow"
            )
            self._dump(state.pid)
            with contextlib.suppress(OSError), (self.directory / ENDED).open("a") as ended:
                ended.write(f"{state.worker}\t{state.nodeid}\n")
            os.kill(state.pid, signal.SIGKILL)
            self._say(f"hang-guard: killed {state.worker} (pid {state.pid}) in {state.nodeid}")
        self.moved = time.time()

    def _stall(self, states: list[_State], quiet: float) -> None:
        self._say(
            f"hang-guard: no test has started or ended for {quiet:.0f} s, none is running and "
            "the guard ended none; "
            "the stacks of pytest and of every worker follow, then pytest ends"
        )
        faulthandler.dump_traceback(file=self.stderr, all_threads=True)
        self._say(_native_stacks(os.getpid()))
        for state in states:
            self._say(f"hang-guard: {state.worker} (pid {state.pid}) is idle")
            self._dump(state.pid)
        if self.finished.is_set():
            self._say("hang-guard: the session ended while the stacks were taken; pytest goes on")
            return
        for state in states:
            with contextlib.suppress(OSError):
                os.kill(state.pid, signal.SIGKILL)
        self._say("hang-guard: pytest ends with status 3 after a stall")
        os._exit(STALL_EXIT)


def pytest_configure(config: pytest.Config) -> None:
    workerinput = getattr(config, "workerinput", None)
    if workerinput is not None:
        directory = workerinput.get(DIRECTORY_KEY)
        state = (
            None if directory is None else Path(directory) / f"{workerinput['workerid']}.running"
        )
        config.pluginmanager.register(_Worker(state), "repark-hang-guard-worker")
        return
    if config.getoption("dist", default="no") != "no":
        config.pluginmanager.register(_Watchdog(config), "repark-hang-guard")
        return
    config.pluginmanager.register(_Worker(None), "repark-hang-guard-worker")
