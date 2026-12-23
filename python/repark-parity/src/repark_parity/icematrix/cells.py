from __future__ import annotations

import gzip
import hashlib
import sys
import types
from collections.abc import Callable, Sequence
from functools import cache, partial
from pathlib import Path
from typing import Any

DATA_DIR = Path(__file__).resolve().parent / "data"
FAMILIES: tuple[str, ...] = (
    "codec",
    "ddl",
    "deep",
    "dfmerge",
    "drop",
    "edge",
    "extra",
    "local",
    "misc",
    "proc",
    "props",
    "read",
    "v3",
    "write",
)
RECORDING_RUNS: dict[str, tuple[str, ...]] = {
    "core": ("ddl", "read", "write"),
    "proc": ("proc",),
    "props": ("props",),
    "misc": ("misc",),
    "deep": ("deep",),
    "dfmerge": ("dfmerge",),
    "edge": ("edge",),
    "extra": ("extra",),
    "codec": ("codec",),
    "v3": ("v3",),
    "local": ("local",),
    "drop": ("drop",),
}

Cell = dict[str, Any]


class RegisterCell:
    """Decorator the stored sources call as `harness.cell` to record one cell."""

    def __init__(
        self,
        registry: list[Cell],
        family: str,
        cid: str,
        group: str,
        title: str,
        reg: Sequence[str] | None = None,
        v: int = 2,
        spark_conf: dict[str, str] | None = None,
        needs: object = None,
        cat: str = "sc",
    ) -> None:
        """Hold the definition until its body arrives."""
        self.registry = registry
        self.definition: Cell = {
            "id": cid,
            "family": family,
            "group": group,
            "title": title,
            "reg": list(reg or []),
            "v": v,
            "spark_conf": dict(spark_conf or {}),
            "needs": needs,
            "cat": cat,
        }

    def __call__(self, body: Callable[[Any], object]) -> Callable[[Any], object]:
        """Register the body and return it unchanged."""
        self.registry.append({**self.definition, "fn": body})
        return body


def source_path(family: str) -> Path:
    """Return the stored source file of one family."""
    if family not in FAMILIES:
        raise ValueError(f"unknown family {family!r}; known: {', '.join(FAMILIES)}")
    return DATA_DIR / "cells" / f"{family}.py.gz"


def read_source(family: str) -> str:
    """Return the cell source text of one family."""
    return gzip.decompress(source_path(family).read_bytes()).decode("utf-8")


@cache
def source_digest(family: str) -> str:
    """Return the SHA-256 of one family's cell source text."""
    return hashlib.sha256(read_source(family).encode("utf-8")).hexdigest()


def _execute_family(family: str, registry: list[Cell]) -> None:
    shim = types.ModuleType("harness")
    shim.cell = partial(RegisterCell, registry, family)
    sys.modules["harness"] = shim
    module = types.ModuleType(f"cells_{family}")
    module.__file__ = f"cells_{family}.py"
    sys.modules[module.__name__] = module
    exec(compile(read_source(family), module.__file__, "exec"), module.__dict__)


def load_cells(families: Sequence[str] = FAMILIES) -> list[Cell]:
    """Execute each family's source in order and return the cells it defines."""
    registry: list[Cell] = []
    previous = sys.modules.get("harness")
    try:
        for family in families:
            _execute_family(family, registry)
    finally:
        if previous is None:
            sys.modules.pop("harness", None)
        else:
            sys.modules["harness"] = previous
    seen: set[str] = set()
    for cell in registry:
        if cell["id"] in seen:
            raise ValueError(f"duplicate cell id {cell['id']}")
        seen.add(cell["id"])
    return registry
