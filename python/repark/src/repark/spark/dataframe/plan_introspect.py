"""Plan-introspection bodies bound on ``DataFrame`` (DF-PLAN-INTROSPECT-1)."""

from __future__ import annotations

import weakref
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from repark.spark.dataframe.core import DataFrame

_INPUT_FILES_MEMO: weakref.WeakKeyDictionary[Any, tuple[int, list[str]]] = (
    weakref.WeakKeyDictionary()
)


def _cache_lineages(frame: DataFrame) -> dict[str, Any]:
    """Map each live cache-view name to its pre-cache native plan."""
    from repark.spark._temp_views import local_view_name

    lineages: dict[str, Any] = {}
    registry = frame._alive_token.get("cache_frames")
    if registry is None:
        return lineages
    from repark.spark.dataframe.cache_handle import _live

    for cached in _live(registry):
        view = cached._cache_view
        lineage = cached._lineage_inner
        if view is None or lineage is None:
            continue
        lineages.setdefault(local_view_name(view), lineage)
    return lineages


def inputFiles(frame: DataFrame) -> list[str]:  # noqa: N802
    """List source files (PySpark ``DataFrame.inputFiles``). pins: df-plan-introspect-1/C-001"""
    frame._ensure_alive()
    from repark import _native

    native = frame._lineage_inner if frame._lineage_inner is not None else frame._plan()
    hit = _INPUT_FILES_MEMO.get(frame)
    if hit is not None and hit[0] == id(native):
        return list(hit[1])
    files = list(_native.input_files(native))
    _INPUT_FILES_MEMO[frame] = (id(native), files)
    return list(files)


def semanticHash(frame: DataFrame) -> int:  # noqa: N802
    """Hash the plan (PySpark ``DataFrame.semanticHash``). pins: df-plan-introspect-1/C-002"""
    frame._ensure_alive()
    from repark import _native

    native = frame._lineage_inner if frame._lineage_inner is not None else frame._plan()
    return int(_native.semantic_hash(native, _cache_lineages(frame)))


def sameSemantics(frame: DataFrame, other: Any) -> bool:  # noqa: N802
    """Whether ``other`` carries the same analyzed plan (PySpark ``DataFrame.sameSemantics``)."""
    from repark.errors import PySparkTypeError
    from repark.spark.dataframe.core import DataFrame as _Frame

    if not isinstance(other, _Frame):
        raise PySparkTypeError(
            errorClass="NOT_DATAFRAME",
            messageParameters={
                "arg_name": "other",
                "arg_type": type(other).__name__,
            },
        )
    frame._ensure_alive()
    other._ensure_alive()
    from repark import _native

    left = frame._lineage_inner if frame._lineage_inner is not None else frame._plan()
    right = other._lineage_inner if other._lineage_inner is not None else other._plan()
    lineages = _cache_lineages(frame)
    for name, lineage in _cache_lineages(other).items():
        lineages.setdefault(name, lineage)
    return bool(_native.same_semantics(left, right, lineages))
