from __future__ import annotations

import json
import os
import shutil
import tempfile
import time
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import _stand_in

from repark.spark.session import _reset_active_session_for_tests
from repark_parity.icematrix.cells import Cell
from repark_parity.icematrix.runner import chosen_cells, local_answers, repark_session
from repark_parity.icematrix.service_verdict import Judgement, judge_all
from repark_parity.icematrix.services import service_answers

MEMORY = Path("/dev/shm")
KINDS = ("glue", "s3tables")
PARTS = {
    "ddl": (*(f"ddl#{share}/3" for share in range(3)), "props", "v3"),
    "proc": (*(f"proc#{share}/5" for share in range(5)), "local"),
    "read_1": tuple(f"read#{share}/10" for share in range(5)),
    "read_2": tuple(f"read#{share}/10" for share in range(5, 10)),
    "write": (
        *(f"write#{share}/3" for share in range(3)),
        "deep dfmerge drop",
        "edge extra misc codec",
    ),
}
PATH_LOADS = {"R-DF-LOAD-PATH", "R-DF-LOAD-METADATA-JSON"}


@contextmanager
def scratch() -> Iterator[Path]:
    made = tempfile.mkdtemp(prefix="repark-matrix-", dir=MEMORY if MEMORY.is_dir() else None)
    zone = os.environ.get("TZ")
    os.environ["TZ"] = "UTC"
    time.tzset()
    try:
        yield Path(made)
    finally:
        os.environ.pop("TZ")
        if zone is not None:
            os.environ["TZ"] = zone
        time.tzset()
        shutil.rmtree(made, ignore_errors=True)


def cells_of(part: str) -> list[Cell]:
    families, _, share = part.partition("#")
    cells = chosen_cells(families.split())
    if not share:
        return cells
    first, _, step = share.partition("/")
    return cells[int(first) :: int(step)]


def by_cell(lines: Iterator[str]) -> dict[str, dict[str, Any]]:
    answers = {answer["id"]: answer for answer in map(json.loads, lines)}
    _reset_active_session_for_tests()
    return answers


def judged(cells: Sequence[Cell]) -> tuple[list[tuple[str, Judgement]], set[str]]:
    with scratch() as root:
        warehouse = root / "local"
        warehouse.mkdir()
        local = by_cell(local_answers(repark_session(warehouse), "repark", warehouse, cells))
        found = []
        fallback = set()
        for kind in KINDS:
            answers = by_cell(service_answers(_stand_in, kind, root / kind, cells))
            found += [(kind, row) for row in judge_all(kind, cells, local, answers)]
            fallback |= {cell for cell, answer in answers.items() if answer["unconfigured"]}
        return found, fallback


def unexplained(part: str) -> list[str]:
    rows, fallback = judged(cells_of(part))
    assert rows
    assert fallback <= PATH_LOADS
    return [f"{kind} {row.cell}: {row.why}" for kind, row in rows if row.unexpected()]
