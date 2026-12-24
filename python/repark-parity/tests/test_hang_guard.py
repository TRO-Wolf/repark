from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import pytest

pytestmark = pytest.mark.skipif(sys.platform != "linux", reason="the planted hangs are Linux")

_SRC = Path(__file__).resolve().parents[1] / "src"
_REPO = Path(__file__).resolve().parents[3]

_CONFTEST = """
import ctypes
import os

import repark_parity._hang_guard as guard

guard.GRACE = float(os.environ["PLANT_GRACE"])
guard.BACKSTOP = float(os.environ["PLANT_BACKSTOP"])
guard.IDLE_STALL = float(os.environ["PLANT_IDLE"])
guard.POLL = 0.2
guard.DUMP_WAIT = 0.5


def deadlock(library):
    lock = ctypes.create_string_buffer(64)
    library.pthread_mutex_lock(lock)
    library.pthread_mutex_lock(lock)


def pytest_sessionfinish(session):
    if os.environ.get("PLANT_STALL") == os.environ.get("PYTEST_XDIST_WORKER", "-"):
        deadlock(ctypes.PyDLL(None))
"""

_TESTS = """
import ctypes
import os

from conftest import deadlock


def test_answers():
    assert True


def test_planted():
    if PLANT:
        with open(os.environ["HANG_RUNS"], "a", encoding="utf-8") as runs:
            runs.write("planted\\n")
        deadlock(ctypes.{library}(None))
"""


def _run(
    tmp_path: Path,
    library: str,
    *options: str,
    plant: bool = True,
    stall: str = "",
    grace: str = "1",
    idle: str = "",
    backstop: str = "4",
) -> subprocess.CompletedProcess[str]:
    (tmp_path / "conftest.py").write_text(_CONFTEST, encoding="utf-8")
    body = _TESTS.format(library=library).replace("PLANT", str(plant))
    (tmp_path / "test_planted.py").write_text(body, encoding="utf-8")
    (tmp_path / "pytest.ini").write_text("[pytest]\n", encoding="utf-8")
    env = {
        **os.environ,
        "PYTHONPATH": os.pathsep.join([str(_SRC), str(tmp_path)]),
        "PATH": "",
        "PLANT_STALL": stall,
        "PLANT_IDLE": idle or ("3" if stall else "60"),
        "PLANT_GRACE": grace,
        "PLANT_BACKSTOP": backstop,
        "HANG_RUNS": str(tmp_path / "runs.txt"),
    }
    command = [
        sys.executable,
        "-m",
        "pytest",
        "-q",
        "-p",
        "no:cacheprovider",
        "-p",
        "repark_parity._hang_guard",
        "--timeout=1",
        *options,
    ]
    return subprocess.run(
        command, cwd=tmp_path, env=env, capture_output=True, text=True, timeout=120, check=False
    )


@pytest.mark.parametrize("library", ["PyDLL", "CDLL"])
def test_a_native_hang_under_xdist_is_named_dumped_and_ended(tmp_path: Path, library: str) -> None:
    done = _run(tmp_path, library, "-n", "2")
    output = done.stdout + done.stderr
    assert done.returncode == 1, output
    assert "is still running test_planted.py::test_planted 1 s after its 1 s limit" in output
    assert "in test_planted" in output
    assert "hang-guard: killed gw" in output
    assert "crashed while running 'test_planted.py::test_planted'" in output
    assert "1 failed, 1 passed" in output


def test_a_hang_longer_than_the_idle_limit_ends_as_a_crash_not_a_stall(tmp_path: Path) -> None:
    done = _run(tmp_path, "PyDLL", "-n", "2", grace="8", idle="6", backstop="30")
    output = done.stdout + done.stderr
    assert done.returncode == 1, output
    assert "hang-guard: killed gw" in output
    assert "crashed while running 'test_planted.py::test_planted'" in output
    assert "no test has started or ended" not in output
    assert "1 failed, 1 passed" in output


def test_a_hung_test_that_xdist_hands_out_again_is_not_run_again(tmp_path: Path) -> None:
    done = _run(tmp_path, "PyDLL", "-n", "2", "--dist", "loadscope")
    output = done.stdout + done.stderr
    assert done.returncode == 1, output
    assert (tmp_path / "runs.txt").read_text(encoding="utf-8") == "planted\n", output
    assert "crashed while running 'test_planted.py::test_planted'" in output
    assert "the guard ended it and it is not run again" in output
    assert "1 failed, 1 passed, 1 error" in output


def test_a_stall_outside_every_test_ends_pytest_with_its_stacks(tmp_path: Path) -> None:
    done = _run(tmp_path, "PyDLL", "-n", "2", plant=False, stall="gw0")
    output = done.stdout + done.stderr
    assert done.returncode == 3, output
    assert "hang-guard: no test has started or ended for" in output
    assert "in pytest_sessionfinish" in output
    assert "hang-guard: pytest ends with status 3 after a stall" in output


def test_a_native_hang_in_one_process_ends_at_the_backstop(tmp_path: Path) -> None:
    done = _run(tmp_path, "PyDLL")
    output = done.stdout + done.stderr
    assert done.returncode != 0, output
    assert "Timeout (0:00:05)!" in output
    assert "in test_planted" in output


@pytest.mark.parametrize("workers", [(), ("-n", "2")])
def test_a_suite_without_a_hang_runs_as_before(tmp_path: Path, workers: tuple[str, ...]) -> None:
    done = _run(tmp_path, "PyDLL", *workers, plant=False)
    output = done.stdout + done.stderr
    assert done.returncode == 0, output
    assert "hang-guard" not in output
    assert "2 passed" in output


def test_the_pytest_jobs_load_the_guard_at_their_limits() -> None:
    smoke = (_REPO / ".github/workflows/smoke.yml").read_text(encoding="utf-8")
    ci = (_REPO / ".github/workflows/ci.yml").read_text(encoding="utf-8")
    makefile = (_REPO / "Makefile").read_text(encoding="utf-8")
    guard = "-p repark_parity._hang_guard --timeout=240"
    assert smoke.count(guard) == 2
    assert ci.count(guard) == 1
    assert makefile.count(guard) == 1
    facade = smoke.split("\n  facade:\n", 1)[1].split("\n  dbt:\n", 1)[0]
    assert "\n    timeout-minutes: 12\n" in facade
    assert "\n        timeout-minutes: 10\n" in facade
    assert " py-spy==" in facade
