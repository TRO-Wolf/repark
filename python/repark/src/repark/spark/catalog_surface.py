"""Catalog method bodies for the 13-name catalog surface (CATALOG-SURFACE-1).

pins: catalog-surface-1/C-001, C-002, C-003, C-004, C-005, C-006, C-009
"""

from __future__ import annotations

import itertools
import re
import threading
import time
import warnings
import weakref
from operator import itemgetter
from types import MethodType
from typing import TYPE_CHECKING, Any, NoReturn

from repark.errors import (
    AnalysisException,
    IllegalArgumentException,
    PySparkTypeError,
    PySparkValueError,
    UnsupportedOperationException,
)
from repark.spark._idents import quote_ident_if_needed as _quote_ident
from repark.spark._idents import sql_string_literal
from repark.spark._integral import (
    _attached_error_class,
    _attached_message_parameters,
    _attached_sql_state,
)
from repark.spark.catalog import (
    Column,
    Function,
    Table,
    _is_refused_listing,
    _pattern_matches,
    _require_str,
    _split_identifier,
)
from repark.spark.session.catalog_resolution import (
    _join_table_identifier_segments,
    _quoted_segment,
    _temp_view_home_ref,
)
from repark.spark.session.sql_relations import _sql_table_ref

if TYPE_CHECKING:
    from repark.spark.catalog import Catalog
    from repark.spark.dataframe import DataFrame
    from repark.spark.session import ReparkSession

_CACHED_TABLES_KEY = "catalog_cached_tables"
_FRAME_IDENTITIES_KEY = "catalog_table_frame_identities"
_FRAME_TOKENS_KEY = "catalog_frame_cache_tokens"
_VIEW_REGISTRATIONS_KEY = "catalog_view_registrations"
_TABLE_CACHED_FRAMES_KEY = "catalog_table_cached_frames"
_UNPERSISTING_KEY = "catalog_frames_unpersisting"
_CLAIM_RECHECK_SECONDS = 0.05
_CLAIM_WAIT_SECONDS = 2.0
_TABLES_BOUND_KEY = "catalog_table_cached_frames_bound"
_TABLES_FLOOR = 64
_FRAME_ORDER = itertools.count()
_BUILTIN_CLASS_NAME = "repark.builtin"
_UDF_CLASS_NAME = "repark.python_udf"
_UNKNOWN_TOKEN = object()
_UNSET = object()


def _raise_analysis(
    message: str,
    error_class: str,
    message_parameters: dict[str, str] | None = None,
    sql_state: str | None = None,
) -> NoReturn:
    """Raise ``AnalysisException`` carrying Spark's errorClass, params, and SQLSTATE."""
    error = AnalysisException(message)
    error._spark_error_class = error_class
    error._spark_message_parameters = message_parameters
    error._spark_sql_state = sql_state
    error.getErrorClass = MethodType(_attached_error_class, error)
    error.getCondition = MethodType(_attached_error_class, error)
    error.getMessageParameters = MethodType(_attached_message_parameters, error)
    error.getSqlState = MethodType(_attached_sql_state, error)
    raise error


def _raise_table_or_view_not_found(table_name: str) -> NoReturn:
    _raise_analysis(
        f"[TABLE_OR_VIEW_NOT_FOUND] The table or view `{table_name}` cannot be found. "
        "Verify the spelling and correctness of the schema and catalog.\n"
        "If you did not qualify the name with a schema, verify the current_schema() "
        "output, or qualify the name with the correct schema and catalog.\n"
        "To tolerate the error on drop use DROP VIEW IF EXISTS or DROP TABLE IF EXISTS. "
        "SQLSTATE: 42P01",
        "TABLE_OR_VIEW_NOT_FOUND",
        message_parameters={"relationName": f"`{table_name}`"},
    )


def _raise_table_or_view_already_exists(resolved: str) -> NoReturn:
    dotted = ".".join(f"`{part}`" for part in resolved.split("."))
    _raise_analysis(
        f"[TABLE_OR_VIEW_ALREADY_EXISTS] Cannot create table or view {dotted} because it "
        "already exists.\n"
        "Choose a different name, drop or replace the existing object, or add the "
        "IF NOT EXISTS clause to tolerate pre-existing objects.",
        "TABLE_OR_VIEW_ALREADY_EXISTS",
        message_parameters={"relationName": dotted},
    )


def _resolve_table_identity(session: ReparkSession, table_name: str) -> tuple[str, str]:
    session._ensure_alive().refuse_table_identifier_grammar(table_name)
    resolved = session.resolve_table_name(table_name, prefer_temp_view=True)
    parts = _split_identifier(table_name)
    if len(parts) == 1 and _temp_view_home_ref(session._ensure_alive(), _quoted_segment(parts[0])):
        return resolved, "view"
    return resolved, "table"


def _known_table(session: ReparkSession, resolved: str) -> bool:
    inner = session._ensure_alive()
    parts = resolved.split(".")
    unanswered: RuntimeError | None = None
    try:
        if bool(inner.table_exists(resolved)):
            return True
    except (UnsupportedOperationException, IllegalArgumentException):
        raise
    except RuntimeError as error:
        unanswered = error
    namespace = ".".join(parts[1:-1])
    try:
        if parts[-1] in set(session.list_iceberg_table_names(parts[0], namespace)):
            return True
    except (UnsupportedOperationException, IllegalArgumentException):
        raise
    except Exception as error:
        if unanswered is not None and _is_refused_listing(error):
            raise unanswered from error
        try:
            return parts[-1] in set(session.list_df_schema_table_names(parts[0], namespace))
        except (UnsupportedOperationException, IllegalArgumentException):
            raise
        except Exception:
            return False
    return False


def _describe_extended_rows(
    inner: Any, token: dict[str, Any], resolved: str
) -> list[tuple[Any, ...]]:
    from repark.spark.dataframe import DataFrame

    frame = DataFrame(
        inner.sql_built(f"DESCRIBE TABLE EXTENDED {_sql_table_ref(resolved)}"),
        inner,
        token,
    )
    return [tuple(row) for row in frame.collect()]


def _parse_table_properties(text: str) -> dict[str, str]:
    body = text.strip()
    if body.startswith("[") and body.endswith("]"):
        body = body[1:-1]
    properties: dict[str, str] = {}
    current_key: str | None = None
    for piece in body.split(","):
        if "=" in piece:
            key, _, value = piece.partition("=")
            current_key = key.strip()
            properties[current_key] = value
        elif current_key is not None:
            properties[current_key] += f",{piece}"
    return properties


def _table_properties(inner: Any, token: dict[str, Any], resolved: str) -> dict[str, str]:
    for row in _describe_extended_rows(inner, token, resolved):
        if len(row) >= 2 and row[0] == "Table Properties" and isinstance(row[1], str):
            return _parse_table_properties(row[1])
    return {}


def _table_comment(inner: Any, token: dict[str, Any], resolved: str) -> str | None:
    in_detail = False
    for row in _describe_extended_rows(inner, token, resolved):
        head = row[0] if row else ""
        if head == "# Detailed Table Information":
            in_detail = True
        elif in_detail and head == "Comment" and len(row) >= 2 and isinstance(row[1], str):
            return row[1]
    return None


def _partition_source_columns(inner: Any, token: dict[str, Any], resolved: str) -> set[str]:
    names: set[str] = set()
    in_partitioning = False
    in_partition_information = False
    for row in _describe_extended_rows(inner, token, resolved):
        head = row[0] if row else ""
        if isinstance(head, str) and head.startswith("#"):
            if head == "# col_name" and in_partition_information:
                continue
            in_partitioning = head == "# Partitioning"
            in_partition_information = head == "# Partition Information"
            continue
        if in_partition_information:
            if isinstance(head, str):
                names.add(head.strip().strip('`"'))
            continue
        if in_partitioning and head:
            value = row[1] if len(row) > 1 else None
            if isinstance(value, str) and value:
                transform = re.match(r"^\w+\s*\((?P<args>.*)\)\s*$", value)
                source = transform.group("args").rsplit(",", 1)[-1] if transform else value
                names.add(source.strip().strip('`"'))
    return names


def _cached_tables(token: dict[str, Any]) -> dict[str, Any]:
    from repark.spark.dataframe.cache_handle import _token_slot

    return _token_slot(token, _CACHED_TABLES_KEY, dict)


def _frame_identities(token: dict[str, Any]) -> weakref.WeakKeyDictionary[Any, str]:
    from repark.spark.dataframe.cache_handle import _token_slot

    return _token_slot(token, _FRAME_IDENTITIES_KEY, weakref.WeakKeyDictionary)


def _unpersist_identity_frames(token: dict[str, Any], resolved: str) -> None:
    identities = token.get(_FRAME_IDENTITIES_KEY)
    if not isinstance(identities, weakref.WeakKeyDictionary):
        return
    from repark.spark.dataframe.cache_handle import _live_items

    for frame, identity in _live_items(identities):
        if identity[0] == resolved:
            frame.unpersist()


def _cache_identity_token(inner: Any, token: dict[str, Any], resolved: str, kind: str) -> Any:
    """The table snapshot id or view registration object the cache answers for."""
    if kind == "view":
        registrations = token.get(_VIEW_REGISTRATIONS_KEY)
        if isinstance(registrations, dict):
            return registrations.get(resolved)
        return None
    try:
        return _table_properties(inner, token, resolved).get("current-snapshot-id")
    except Exception:
        return _UNKNOWN_TOKEN


def _token_matches(kind: str, stored: Any, current: Any) -> bool:
    if stored is _UNKNOWN_TOKEN or current is _UNKNOWN_TOKEN:
        return False
    if kind == "view":
        return stored is current
    return stored == current


def _drop_stale_identity_frames(
    inner: Any, token: dict[str, Any], resolved: str, kind: str
) -> None:
    tables = token.get(_TABLE_CACHED_FRAMES_KEY)
    frame_tokens = token.get(_FRAME_TOKENS_KEY)
    if not isinstance(tables, dict) or not isinstance(frame_tokens, weakref.WeakKeyDictionary):
        return
    members = tables.get(resolved)
    if members is None:
        return
    from repark.spark.dataframe.cache_handle import _held_by_table_fill, _live_items

    current: Any = _UNSET
    for frame, _ in sorted(_live_items(members), key=itemgetter(1)):
        baseline = frame_tokens.get(frame)
        if baseline is None or not frame.is_cached or _held_by_table_fill(frame):
            continue
        if current is _UNSET:
            current = _cache_identity_token(inner, token, resolved, kind)
        if not _token_matches(kind, baseline, current):
            _unpersist_stale(token, frame_tokens, frame, baseline)


def _unpersist_stale(
    token: dict[str, Any],
    frame_tokens: weakref.WeakKeyDictionary[Any, Any],
    frame: Any,
    baseline: Any,
) -> None:
    from repark.spark.dataframe.cache_handle import _state_lock, _token_slot

    lock = _state_lock(token)
    pending = _token_slot(token, _UNPERSISTING_KEY, dict)
    entry = pending.get(frame)
    if entry is not None and _claimed_by_a_live_thread(lock, pending, frame, entry):
        return
    claim = (threading.current_thread(), threading.Lock())
    claim[1].acquire()
    claimed = False
    try:
        with lock:
            if frame in pending or frame_tokens.get(frame) is not baseline:
                return
            pending[frame] = claim
            claimed = True
        frame.unpersist()
        with lock:
            if frame_tokens.get(frame) is baseline:
                del frame_tokens[frame]
    finally:
        if claimed:
            pending.pop(frame, None)
            claim[1].release()


def _await_unpersists(token: dict[str, Any], frames: list[Any]) -> set[int]:
    pending = token.get(_UNPERSISTING_KEY)
    if not pending or not frames:
        return set()
    from repark.spark.dataframe.cache_handle import _state_lock

    lock = _state_lock(token)
    if lock._is_owned():
        return set()
    wanted = {id(frame) for frame in frames}
    me = threading.current_thread()
    deadline = time.monotonic() + _CLAIM_WAIT_SECONDS
    while True:
        held = _claims_to_await(lock, pending, wanted, me)
        left = deadline - time.monotonic()
        if not held or left <= 0:
            return set(held)
        claim = next(iter(held.values()))
        if claim.acquire(True, min(_CLAIM_RECHECK_SECONDS, left)):
            claim.release()


def _claims_to_await(
    lock: Any, pending: dict[Any, Any], wanted: set[int], me: threading.Thread
) -> dict[int, Any]:
    claims = tuple(pending.items())
    if any(entry[0] is me for _, entry in claims):
        return {}
    held: dict[int, Any] = {}
    for frame, entry in claims:
        if id(frame) not in wanted:
            continue
        while entry is not None and not _claimed_by_a_live_thread(lock, pending, frame, entry):
            entry = pending.get(frame)
        if entry is not None:
            held[id(frame)] = entry[1]
    return held


def _claimed_by_a_live_thread(lock: Any, pending: dict[Any, Any], frame: Any, entry: Any) -> bool:
    if not isinstance(entry[0], threading._DummyThread) and entry[0].is_alive():
        return True
    with lock:
        if pending.get(frame) is entry:
            del pending[frame]
    return False


def _pop_cached_entry(
    token: dict[str, Any], cached: dict[str, Any], resolved: str, entry: Any
) -> bool:
    from repark.spark.dataframe.cache_handle import _state_lock

    with _state_lock(token):
        if cached.get(resolved) is not entry:
            return False
        popped = cached.pop(resolved, None)
        if popped is entry:
            return True
        if popped is not None:
            cached.setdefault(resolved, popped)
        return False


def _note_frame_cached(frame: DataFrame) -> None:
    """Record the identity token for a cached frame. pins: catalog-surface-1/C-009"""
    token = frame._alive_token
    identities = token.get(_FRAME_IDENTITIES_KEY)
    if not isinstance(identities, weakref.WeakKeyDictionary):
        return
    identity = identities.get(frame)
    if identity is None:
        return
    resolved, kind, order = identity
    from repark.spark.dataframe.cache_handle import _state_lock, _token_slot

    baseline = _cache_identity_token(frame._session, token, resolved, kind)
    lock = _state_lock(token)
    outermost = not lock._is_owned()
    with lock:
        _token_slot(token, _FRAME_TOKENS_KEY, weakref.WeakKeyDictionary)[frame] = baseline
        tables = _token_slot(token, _TABLE_CACHED_FRAMES_KEY, dict)
        members = tables.get(resolved)
        if members is None:
            if outermost and len(tables) >= token.get(_TABLES_BOUND_KEY, _TABLES_FLOOR):
                _drop_empty_tables(token, tables)
            members = tables[resolved] = weakref.WeakKeyDictionary()
        members[frame] = order


def _drop_empty_tables(token: dict[str, Any], tables: dict[str, Any]) -> None:
    for name, members in tuple(tables.items()):
        if not members:
            del tables[name]
    token[_TABLES_BOUND_KEY] = max(_TABLES_FLOOR, 2 * len(tables))


def _note_view_registered(inner: Any, token: dict[str, Any], name: str, registration: Any) -> None:
    """Record the object identity of a temp-view registration. pins: catalog-surface-1/C-009"""
    home = _temp_view_home_ref(inner, name)
    if not home:
        return
    from repark.spark.dataframe.cache_handle import _token_slot

    registrations = _token_slot(token, _VIEW_REGISTRATIONS_KEY, dict)
    registrations[_join_table_identifier_segments(list(home))] = registration


def _refuse_unparsable_view_name(name: str) -> None:
    stripped = name.strip()
    if stripped.startswith(("`", '"')) or "." in stripped:
        return
    if re.fullmatch(r"[A-Za-z0-9_]+", stripped) is not None:
        return
    _raise_analysis(
        f"Invalid view name: {name}.",
        "_LEGACY_ERROR_TEMP_1321",
        message_parameters={"viewName": name},
    )


def _register_temp_view(frame: DataFrame, name: str, *, rename_fields: bool = True) -> None:
    """Register a temp view and note its object identity. pins: catalog-surface-1/C-009"""
    from repark.spark.dataframe.writer_layout import _rename_to_unique_display_names

    _refuse_unparsable_view_name(name)

    registration = frame._native_for_registration()
    if rename_fields:
        registration = _rename_to_unique_display_names(frame, registration)
    frame._session.create_or_replace_temp_view(name, registration)
    _note_view_registered(frame._session, frame._alive_token, name, registration)


def _builtin_function_names() -> list[str]:
    from repark.spark import functions as spark_functions
    from repark.spark.functions_declared import DECLARED_REFUSE_NAMES

    return sorted(name for name in spark_functions.__all__ if name not in DECLARED_REFUSE_NAMES)


def session_table(session: ReparkSession, table_name: str) -> DataFrame:
    """spark.table body with the catalog cache overlay. pins: catalog-surface-1/C-004, C-009"""
    from repark.spark.dataframe import DataFrame
    from repark.spark.writer_replan import _note_source

    inner = session._ensure_alive()
    token = session._alive_token
    resolved, kind = _resolve_table_identity(session, table_name)
    scan_ref = _sql_table_ref(resolved)
    held: Any = None
    cached = token.get(_CACHED_TABLES_KEY)
    if isinstance(cached, dict):
        entry = cached.get(resolved)
        if entry is not None:
            frame, entry_kind, stored_token = entry
            if not frame.is_cached or frame._cache_view is None:
                _pop_cached_entry(token, cached, resolved, entry)
            elif _token_matches(
                entry_kind,
                stored_token,
                _cache_identity_token(inner, token, resolved, entry_kind),
            ):
                scan_ref, held = frame._cache_view, frame._lineage_inner
            elif _pop_cached_entry(token, cached, resolved, entry):
                frame.unpersist()
    _drop_stale_identity_frames(inner, token, resolved, kind)
    frame = DataFrame(inner.sql_built(f"SELECT * FROM {scan_ref}"), inner, token)
    _frame_identities(token)[frame] = (resolved, kind, next(_FRAME_ORDER))
    if held is not None or scan_ref == _sql_table_ref(resolved):
        _note_source(frame, "table", table_name, held=held)
    if kind == "table":
        from repark.spark.dataframe.cache_handle import _note_table_level

        _note_table_level(frame)
    return frame


def get_table(catalog: Catalog, table_name: str) -> Any:
    """Spark-shaped Table row for a table or temp view. pins: catalog-surface-1/C-001"""
    session = catalog._session
    inner = session._ensure_alive()
    table_name = _require_str(table_name, "tableName")
    resolved, kind = _resolve_table_identity(session, table_name)
    if kind == "view":
        return Table(
            name=_split_identifier(resolved)[-1],
            catalog=None,
            namespace=[],
            description=None,
            tableType="TEMPORARY",
            isTemporary=True,
        )
    if not _known_table(session, resolved):
        _raise_table_or_view_not_found(table_name)
    try:
        description = _table_comment(inner, session._alive_token, resolved)
    except Exception:
        _raise_table_or_view_not_found(table_name)
    parts = resolved.split(".")
    return Table(
        name=parts[-1],
        catalog=parts[0],
        namespace=parts[1:-1],
        description=description,
        tableType="MANAGED",
        isTemporary=False,
    )


def list_columns(catalog: Catalog, table_name: str, db_name: str | None = None) -> list[Any]:
    """One Spark-shaped Column per schema field. pins: catalog-surface-1/C-002"""
    session = catalog._session
    inner = session._ensure_alive()
    table_name = _require_str(table_name, "tableName")
    if db_name is not None:
        db_name = _require_str(db_name, "dbName")
        warnings.warn(
            "`dbName` has been deprecated since Spark 3.4 and might be removed in a "
            "future version. Use listColumns(`dbName.tableName`) instead.",
            FutureWarning,
            stacklevel=3,
        )
        table_name = f"{db_name}.{table_name}"
    resolved, kind = _resolve_table_identity(session, table_name)
    if kind == "table" and not _known_table(session, resolved):
        _raise_table_or_view_not_found(table_name)
    try:
        schema = session.table(table_name).schema
        partition_names = (
            _partition_source_columns(inner, session._alive_token, resolved)
            if kind == "table"
            else set()
        )
    except Exception:
        _raise_table_or_view_not_found(table_name)
    return [
        Column(
            name=field.name,
            description=None,
            dataType=field.dataType.simpleString(),
            nullable=field.nullable,
            isPartition=field.name in partition_names,
            isBucket=False,
            isCluster=False,
        )
        for field in schema.fields
    ]


def list_functions(
    catalog: Catalog,
    db_name: str | None = None,
    pattern: str | None = None,
) -> list[Any]:
    """Built-in plus session-UDF Function rows sorted by name. pins: catalog-surface-1/C-003"""
    session = catalog._session
    session._ensure_alive()
    if db_name is not None:
        db_name = _require_str(db_name, "dbName")
        catalog_name = catalog.current_catalog()
        if not catalog._namespace_exists(catalog_name, db_name):
            _raise_analysis(
                f"[SCHEMA_NOT_FOUND] The schema `{catalog_name}`.`{db_name}` cannot be "
                "found. Verify the spelling and correctness of the schema and catalog.",
                "SCHEMA_NOT_FOUND",
                message_parameters={"schemaName": f"`{catalog_name}`.`{db_name}`"},
            )
    if pattern is not None:
        pattern = _require_str(pattern, "pattern")
    rows = [
        Function(
            name=name,
            catalog=None,
            namespace=None,
            description="",
            className=_BUILTIN_CLASS_NAME,
            isTemporary=True,
        )
        for name in _builtin_function_names()
    ]
    rows += [
        Function(
            name=name,
            catalog=None,
            namespace=None,
            description="N/A.",
            className=_UDF_CLASS_NAME,
            isTemporary=True,
        )
        for name in sorted(session._udf_registry())
    ]
    rows.sort(key=lambda row: row.name)
    if pattern is not None:
        rows = [row for row in rows if _pattern_matches(row.name, pattern)]
    return rows


def get_function(catalog: Catalog, function_name: str) -> Any:
    """One Function row for a UDF or built-in. pins: catalog-surface-1/C-003"""
    from repark.spark import functions as spark_functions
    from repark.spark.functions_declared import DECLARED_REFUSE_NAMES

    session = catalog._session
    session._ensure_alive()
    function_name = _require_str(function_name, "functionName")
    short = function_name.split(".")[-1]
    for key in tuple(session._udf_registry()):
        if key.split(".")[-1].lower() == short.lower():
            return Function(
                name=key.split(".")[-1],
                catalog=None,
                namespace=None,
                description="N/A.",
                className=_UDF_CLASS_NAME,
                isTemporary=True,
            )
    for name in spark_functions.__all__:
        if name not in DECLARED_REFUSE_NAMES and name.lower() == short.lower():
            return Function(
                name=name,
                catalog=None,
                namespace=None,
                description="",
                className=_BUILTIN_CLASS_NAME,
                isTemporary=True,
            )
    search_path = (
        f"[`system`.`builtin`, `system`.`session`, "
        f"`{catalog.current_catalog()}`.`{catalog.current_database()}`]"
    )
    _raise_analysis(
        f"[UNRESOLVED_ROUTINE] Cannot resolve routine `{short}` on search path {search_path}.",
        "UNRESOLVED_ROUTINE",
        message_parameters={"routineName": f"`{short}`", "searchPath": search_path},
    )


def cache_table(
    catalog: Catalog,
    table_name: str,
    storage_level: Any = None,
) -> None:
    """Eagerly cache a table or temp view under its identity. pins: catalog-surface-1/C-004"""
    from repark.spark.dataframe import DataFrame

    session = catalog._session
    inner = session._ensure_alive()
    table_name = _require_str(table_name, "tableName")
    resolved, kind = _resolve_table_identity(session, table_name)
    if kind == "table" and not _known_table(session, resolved):
        _raise_table_or_view_not_found(table_name)
    frame = DataFrame(
        inner.sql_built(f"SELECT * FROM {_sql_table_ref(resolved)}"),
        inner,
        session._alive_token,
    )
    if kind == "table":
        from repark.spark.dataframe.cache_handle import _note_table_level

        _note_table_level(frame)
    if storage_level is None:
        frame.cache()
    else:
        frame.persist(storage_level)
    frame.count()
    _cached_tables(session._alive_token)[resolved] = (
        frame,
        kind,
        _cache_identity_token(inner, session._alive_token, resolved, kind),
    )


def uncache_table(catalog: Catalog, table_name: str) -> None:
    """Release the catalog cache entry for a table or view. pins: catalog-surface-1/C-004"""
    session = catalog._session
    session._ensure_alive()
    table_name = _require_str(table_name, "tableName")
    resolved, kind = _resolve_table_identity(session, table_name)
    if kind == "table" and not _known_table(session, resolved):
        _raise_table_or_view_not_found(table_name)
    cached = session._alive_token.get(_CACHED_TABLES_KEY)
    if isinstance(cached, dict):
        entry = cached.pop(resolved, None)
        if entry is not None:
            entry[0].unpersist()
    _unpersist_identity_frames(session._alive_token, resolved)


def is_cached(catalog: Catalog, table_name: str) -> bool:
    """Whether the resolved identity has a live cache. pins: catalog-surface-1/C-004"""
    session = catalog._session
    inner = session._ensure_alive()
    token = session._alive_token
    table_name = _require_str(table_name, "tableName")
    resolved, kind = _resolve_table_identity(session, table_name)
    if kind == "table" and not _known_table(session, resolved):
        _raise_table_or_view_not_found(table_name)
    cached = token.get(_CACHED_TABLES_KEY)
    if isinstance(cached, dict):
        entry = cached.get(resolved)
        if entry is not None:
            frame, entry_kind, stored_token = entry
            if not frame.is_cached:
                _pop_cached_entry(token, cached, resolved, entry)
            elif _token_matches(
                entry_kind,
                stored_token,
                _cache_identity_token(inner, token, resolved, entry_kind),
            ):
                return True
            elif _pop_cached_entry(token, cached, resolved, entry):
                frame.unpersist()
    _drop_stale_identity_frames(inner, token, resolved, kind)
    identities = token.get(_FRAME_IDENTITIES_KEY)
    if isinstance(identities, weakref.WeakKeyDictionary):
        from repark.spark.dataframe.cache_handle import _live_items

        frames = [frame for frame, identity in _live_items(identities) if identity[0] == resolved]
        claimed = _await_unpersists(token, frames)
        for frame in frames:
            if frame.is_cached and id(frame) not in claimed:
                return True
    return False


def _ddl_type(data_type: Any) -> str:
    from repark.spark.types import ArrayType

    if isinstance(data_type, ArrayType):
        return f"ARRAY<{_ddl_type(data_type.elementType)}>"
    return data_type.simpleString()


def create_table(
    catalog: Catalog,
    table_name: str,
    path: str | None = None,
    source: str | None = None,
    schema: Any = None,
    description: str | None = None,
    **options: Any,
) -> DataFrame:
    """Create an empty Iceberg table and return its DataFrame. pins: catalog-surface-1/C-005"""
    from repark.spark.types import StructType

    session = catalog._session
    inner = session._ensure_alive()
    table_name = _require_str(table_name, "tableName")
    inner.refuse_table_identifier_grammar(table_name)
    resolved = session.resolve_table_name(table_name, prefer_temp_view=False)
    if _known_table(session, resolved):
        _raise_table_or_view_already_exists(resolved)
    if path is not None or "path" in options:
        raise PySparkValueError(
            "repark.catalog.createTable supports only source('iceberg') managed tables; "
            "an external location is not supported, "
            f"got path={path if path is not None else options['path']!r}"
        )
    if source is not None and source.lower() != "iceberg":
        raise PySparkValueError(
            f"repark.catalog.createTable supports only source('iceberg'), got {source!r}"
        )
    if schema is None:
        _raise_analysis(
            "[UNABLE_TO_INFER_SCHEMA] Unable to infer schema for Iceberg. "
            "It must be specified manually.",
            "UNABLE_TO_INFER_SCHEMA",
        )
    if isinstance(schema, StructType):
        column_defs = ", ".join(
            f"{_quote_ident(field.name)} {_ddl_type(field.dataType)}"
            f"{'' if field.nullable else ' NOT NULL'}"
            for field in schema.fields
        )
    elif isinstance(schema, str):
        column_defs = schema
    else:
        raise PySparkTypeError(
            f"[CATALOG_ARG_TYPE] Argument `schema` must be a StructType or str, "
            f"got {type(schema).__name__}."
        )
    properties = dict(options)
    if description is not None:
        properties["comment"] = description
    ddl = f"CREATE TABLE {_sql_table_ref(resolved)} ({column_defs})"
    if properties:
        pairs = ", ".join(
            f"{sql_string_literal(str(key))}={sql_string_literal(str(value))}"
            for key, value in properties.items()
        )
        ddl += f" TBLPROPERTIES ({pairs})"
    session._sql_built(ddl).collect()
    return session.table(table_name)


def create_external_table(
    catalog: Catalog,
    table_name: str,
    path: str | None = None,
    source: str | None = None,
    schema: Any = None,
    description: str | None = None,
    **options: Any,
) -> DataFrame:
    """Deprecated alias of createTable with Spark's warning. pins: catalog-surface-1/C-005"""
    warnings.warn(
        "createExternalTable is deprecated since Spark 2.2, please use createTable instead.",
        FutureWarning,
        stacklevel=3,
    )
    return create_table(
        catalog,
        table_name,
        path=path,
        source=source,
        schema=schema,
        description=description,
        **options,
    )


def drop_global_temp_view(catalog: Catalog, view_name: str) -> bool:
    """False always: global temp views stay refused under EX-DF-2. pins: catalog-surface-1/C-006"""
    catalog._session._ensure_alive()
    _require_str(view_name, "viewName")
    return False


def recover_partitions(catalog: Catalog, table_name: str) -> None:
    """No-op for Iceberg tables; views and misses raise. pins: catalog-surface-1/C-006"""
    session = catalog._session
    session._ensure_alive()
    table_name = _require_str(table_name, "tableName")
    resolved, kind = _resolve_table_identity(session, table_name)
    if kind == "view":
        leaf = _split_identifier(table_name)[-1]
        _raise_analysis(
            "[EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE] 'recoverPartitions()' expects a "
            f"table but `{leaf}` is a view.",
            "EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE",
        )
    if not _known_table(session, resolved):
        _raise_table_or_view_not_found(table_name)


def refresh_table(catalog: Catalog, table_name: str) -> None:
    """Rebuild the table's catalog provider and drop its cache. pins: catalog-surface-1/C-006"""
    session = catalog._session
    session._ensure_alive()
    table_name = _require_str(table_name, "tableName")
    resolved, kind = _resolve_table_identity(session, table_name)
    if kind == "view":
        return
    if not _known_table(session, resolved):
        _raise_table_or_view_not_found(table_name)
    cached = session._alive_token.get(_CACHED_TABLES_KEY)
    if isinstance(cached, dict):
        entry = cached.pop(resolved, None)
        if entry is not None:
            entry[0].unpersist()
    _unpersist_identity_frames(session._alive_token, resolved)
    session._ensure_alive().sql_built(f"REFRESH TABLE {_sql_table_ref(resolved)}")


def refresh_by_path(catalog: Catalog, path: str) -> None:
    """No-op: repark keeps no path-keyed cache. pins: catalog-surface-1/C-006"""
    catalog._session._ensure_alive()
    _require_str(path, "path")
