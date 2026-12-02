from __future__ import annotations

import re
import weakref
from typing import Any

from repark import _native

_SOURCES: weakref.WeakKeyDictionary[Any, tuple[Any, ...]] = weakref.WeakKeyDictionary()
_TOKENS = re.compile(r"\w+|[(),]")
_QUERIES = frozenset({"SELECT", "VALUES", "TABLE"})
_ANSI = "spark.sql.ansi.enabled"
_REASONS = {
    "columns": "its columns changed",
    "relation": "a name in it now resolves to another relation",
    "recreated": "its table was dropped and created again",
    "snapshot": "a branch, tag or timestamp in it now resolves to another snapshot",
    "function": "a function it calls was registered again with another body",
}


def _ansi(facade: Any) -> str:
    return str(facade.conf.get(_ANSI)).lower()


def _statement(text: str) -> str:
    from repark.spark.session.sql_relations import _sql_mask_strings_and_comments

    tokens = [token.upper() for token in _TOKENS.findall(_sql_mask_strings_and_comments(text))]
    start = next((index for index, token in enumerate(tokens) if token != "("), len(tokens))
    if start == len(tokens) or tokens[start] != "WITH":
        return tokens[start] if start < len(tokens) else ""
    depth, closed = 0, False
    for token in tokens[start + 1 :]:
        if token in ("(", ")"):
            depth += 1 if token == "(" else -1
            closed = depth == 0
        elif depth == 0 and token in (",", "AS"):
            closed = False
        elif depth == 0 and closed:
            return token
    return ""


def _note_source(
    frame: Any,
    kind: str,
    name: str,
    travel: dict[str, Any] | None = None,
    udfs: dict[str, Any] | None = None,
    held: Any = None,
) -> Any:
    facade = frame._alive_token.get("facade_session")
    if facade is None or (kind == "sql" and _statement(name) not in _QUERIES):
        return frame
    _SOURCES[frame] = (kind, name, travel, _ansi(facade), udfs, held)
    return frame


def _forget(frame: Any) -> None:
    _SOURCES.pop(frame, None)


def _udf_entries(facade: Any, text: str) -> dict[str, Any]:
    from repark.spark.session.sql_udf_discovery import _sql_collect_registry_udf_hits

    registry = facade._udf_registry()
    hits = _sql_collect_registry_udf_hits(text, registry)
    return {hit[0]: registry[hit[0]] for hit in hits if hit[0] in registry}


def _read_table(facade: Any, name: str, travel: dict[str, Any]) -> Any:
    return _note_source(facade.read_iceberg_table(name, **travel), "read", name, travel)


def _code(func: Any) -> tuple[Any, ...] | None:
    code = getattr(func, "__code__", None)
    if code is None:
        return None
    defaults = getattr(func, "__defaults__", None)
    return (code.co_code, code.co_consts, code.co_names, defaults, func.__closure__)


def _same_function(was: dict[str, Any], now: dict[str, Any] | None) -> bool:
    if now is None or was.get("return_type_sql") != now.get("return_type_sql"):
        return False
    old, new = was.get("func"), now.get("func")
    return old is new or (_code(old) is not None and _code(old) == _code(new))


def _replanned(facade: Any, kind: str, name: str, travel: Any, ansi: str) -> Any:
    from repark.spark.catalog_surface import _resolve_table_identity
    from repark.spark.session.sql_relations import _sql_table_ref
    from repark.spark.session.sql_run import run_sql

    live = _ansi(facade)
    if live != ansi:
        facade.conf.set(_ANSI, ansi)
    try:
        if kind == "table":
            resolved, _kind = _resolve_table_identity(facade, name)
            return facade._ensure_alive().sql_built("SELECT * FROM " + _sql_table_ref(resolved))
        if kind == "read":
            return facade.read_iceberg_table(name, **travel)._inner
        return run_sql(facade, name, built=False)._inner
    finally:
        if live != ansi:
            facade.conf.set(_ANSI, live)


def _cached_relations(token: dict[str, Any]) -> list[Any]:
    from repark.spark.catalog_surface import _CACHED_TABLES_KEY
    from repark.spark.dataframe.cache_handle import _TABLE_LEVEL_KEY

    tables, frames = token.get(_CACHED_TABLES_KEY), token.get(_TABLE_LEVEL_KEY)
    entries = [entry[0] for entry in tables.values()] if isinstance(tables, dict) else []
    found = [*entries, *(frames or ())]
    return [
        frame._lineage_inner
        for frame in found
        if frame.is_cached and frame._lineage_inner is not None
    ]


def _cache_serves(
    frame: Any, reason: str, source: tuple[Any, ...], plans: tuple[Any, Any], matching: str
) -> bool:
    kind, name, travel, _hold_ansi, _udfs, held = source
    cached = held is not None or frame.is_cached
    if reason == "snapshot":
        return cached and "branch" not in (travel or {}) and ".branch_" not in name.lower()
    if reason != "columns":
        return False
    plan, fresh = plans
    if kind == "sql" and frame.is_cached:
        same = sorted(plan.column_names()) == sorted(fresh.column_names())
        return matching != "ordered" and same
    if cached:
        return not _native.held_columns_written(plan, fresh)
    relations = _cached_relations(frame._alive_token) if kind == "sql" else []
    return bool(relations) and not _native.held_columns_written(plan, fresh, relations)


def refuse_replanned_frame(frame: Any, matching: str) -> None:
    """Raise Spark's error or HELD_FRAME_REPLAN when a bare frame no longer re-plans the same."""
    source = _SOURCES.get(frame)
    if source is None:
        return
    from repark.spark.catalog_surface import _raise_analysis

    kind, name, travel, ansi, udfs, held = source
    facade = frame._alive_token["facade_session"]
    registry = facade._udf_registry() if udfs else {}
    if udfs and not all(_same_function(entry, registry.get(key)) for key, entry in udfs.items()):
        reason: str | None = "function"
    else:
        fresh = _replanned(facade, kind, name, travel, ansi)
        plan = held if held is not None else frame._lineage_inner
        plan = frame._inner if plan is None else plan
        reason = _native.held_replan_difference(plan, fresh, matching)
        if reason is not None and _cache_serves(frame, reason, source, (plan, fresh), matching):
            reason = None
    if reason is None:
        return
    built = "a SQL text" if kind == "sql" else f"the table name {name!r}"
    _raise_analysis(
        "[UNSUPPORTED_FEATURE.HELD_FRAME_REPLAN] The feature is not supported: writing a frame "
        f"built from {built} after {_REASONS[reason]}. Spark re-plans a frame built only from a "
        "table name or SQL text at each writeTo or mergeInto action; RePark refuses instead of "
        "writing the frame as it was held. Build the frame again after the change to write what "
        "Spark writes. SQLSTATE: 0A000",
        "UNSUPPORTED_FEATURE.HELD_FRAME_REPLAN",
        message_parameters={"source": built, "reason": _REASONS[reason]},
        sql_state="0A000",
    )
