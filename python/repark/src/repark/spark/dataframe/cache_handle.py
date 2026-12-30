"""Refcounted ownership of ``__repark_cache_*`` MemTable registrations (EAGER-OWN-1)."""

from __future__ import annotations

import logging
import threading
import warnings
import weakref
from collections import deque
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from repark.spark.dataframe.core import DataFrame

from repark import _native
from repark.spark.dataframe.eager import _resolve_cache_budgets

_LOGGER = logging.getLogger(__name__)
_TABLE_LEVEL_KEY = "cache_table_level_frames"
_STATE_LOCK_KEY = "session_state_lock"
_COLLECTED: deque[None] = deque()
_LIVE: weakref.WeakSet[Any] = weakref.WeakSet()


def _state_lock(token: dict[str, Any]) -> Any:
    lock = token.get(_STATE_LOCK_KEY)
    if lock is None:
        lock = token.setdefault(_STATE_LOCK_KEY, threading.Condition(threading.RLock()))
    return lock


def _token_slot(token: dict[str, Any], key: str, kind: type) -> Any:
    slot = token.get(key)
    if isinstance(slot, kind):
        return slot
    with _state_lock(token):
        slot = token.get(key)
        if not isinstance(slot, kind):
            slot = kind()
            token[key] = slot
        return slot


def _live(container: Any) -> list[Any]:
    members = (ref() for ref in tuple(container.data))
    return [member for member in members if member is not None]


def _live_items(mapping: Any) -> list[tuple[Any, Any]]:
    pairs = []
    for ref, value in tuple(mapping.data.items()):
        key = ref()
        if key is not None:
            pairs.append((key, value))
    return pairs


def _drop_cache_view_registration(
    session: Any,
    alive_token: dict[str, Any],
    view_name: str,
) -> None:
    """Finalizer callback: drop the registration unless the session already stopped."""
    _COLLECTED.append(None)
    if not alive_token.get("alive", True):
        return
    try:
        session.drop_temp_view(view_name)
    except Exception:
        _LOGGER.debug("cache-view finalizer could not drop %s", view_name, exc_info=True)


class CacheViewHandle:
    """Shared ownership of one ``__repark_cache_*`` view registration."""

    __slots__ = (
        "__weakref__",
        "_alive_token",
        "_finalizer",
        "_released",
        "_session",
        "_view_name",
    )

    def __init__(
        self,
        session: Any,
        alive_token: dict[str, Any],
        view_name: str,
    ) -> None:
        """Create the handle and register it for ``Catalog.clearCache`` enumeration."""
        self._session = session
        self._alive_token = alive_token
        self._view_name = view_name
        self._released = False
        _native.note_cache_view(True)
        _LIVE.add(self)
        self._finalizer = weakref.finalize(
            self, _drop_cache_view_registration, session, alive_token, view_name
        )
        self._finalizer.atexit = False
        _token_slot(alive_token, "cache_view_handles", weakref.WeakSet).add(self)

    @property
    def view_name(self) -> str:
        """The home-qualified name of the owned cache view."""
        return self._view_name

    @property
    def released(self) -> bool:
        """Whether the registration was already dropped explicitly."""
        return self._released

    def release(self) -> None:
        """Drop the registration and disarm the finalizer. Idempotent; errors propagate."""
        if self._released:
            return
        self._finalizer.detach()
        if self._alive_token.get("alive", True):
            self._session.release_lazy_cache(self._view_name)
            self._session.drop_temp_view(self._view_name)
        self._released = True
        _native.note_cache_view(False)


def _release_collected() -> None:
    for handle in _live(_LIVE):
        if not handle._alive_token.get("alive", True):
            handle.release()
    while _COLLECTED:
        try:
            _COLLECTED.pop()
        except IndexError:
            return
        _native.note_cache_view(False)


def union_handles(own: tuple[Any, ...], other: tuple[Any, ...]) -> tuple[Any, ...]:
    """Union two handle tuples, deduplicated by identity, order-stable."""
    merged = list(own)
    for handle in other:
        if handle not in merged:
            merged.append(handle)
    return tuple(merged)


def find_live_handle(frame: Any, view_name: str) -> CacheViewHandle | None:
    """Return the unreleased handle backing ``view_name`` on ``frame``, if any."""
    for handle in frame._handles:
        if handle.view_name == view_name and not handle.released:
            return handle
    return None


def bind_registered_view(frame: Any, view_name: str, lineage: Any) -> None:
    """Point ``frame`` at a freshly registered cache view and adopt its handle."""
    try:
        frame._inner = frame._session.sql_built(f"SELECT * FROM {view_name}")
        frame._inner = _native.copy_attribute_ids(frame._inner, lineage)
    except Exception:
        frame._session.drop_temp_view(view_name)
        raise
    frame._lineage_inner = lineage
    frame._cache_view = view_name
    handle = CacheViewHandle(frame._session, frame._alive_token, view_name)
    frame._cache_view_owned_handle = handle
    frame._handles = (*frame._handles, handle)
    from repark.spark.catalog_surface import _note_frame_cached

    _note_frame_cached(frame)


def _note_table_level(frame: Any) -> Any:
    _token_slot(frame._alive_token, _TABLE_LEVEL_KEY, weakref.WeakSet).add(frame)
    return frame


def _table_level(frame: Any) -> bool:
    frames = frame._alive_token.get(_TABLE_LEVEL_KEY)
    return isinstance(frames, weakref.WeakSet) and frame in frames


def _aliased(parent: Any, child: Any) -> Any:
    return _note_table_level(child) if _table_level(parent) else child


def _held_by_table_fill(frame: Any) -> bool:
    view = frame._cache_view
    if view is None or not _table_level(frame):
        return False
    return frame._session.lazy_cache_filled(view) is not None


def _materialize_now(frame: Any, view_name: str) -> None:

    lineage = frame._inner
    budgets = _resolve_cache_budgets(frame._alive_token)
    frame._session.materialize_as_cache_view(view_name, lineage, budgets)
    bind_registered_view(frame, view_name, lineage)
    _register_cache_frame(frame._alive_token, frame)


def _bind_lazy(frame: Any) -> None:
    if frame._map_bridge is not None or frame._checkpoint_lazy or frame._cache_view is not None:
        return
    from repark.spark._temp_views import scratch_view_name
    from repark.spark.dataframe.core import _CACHE_VIEW_PREFIX
    from repark.spark.dataframe.surface_a import _own_plan

    view_name = scratch_view_name(frame._session, _CACHE_VIEW_PREFIX)
    lineage = frame._inner
    level = _table_level(frame)
    try:
        budgets = _resolve_cache_budgets(frame._alive_token)
    except Exception:
        budgets = (None, None)
    try:
        _own_plan(
            frame,
            lambda _: frame._session.register_lazy_cache_view(view_name, lineage, budgets, level),
        )
    except Exception:
        _LOGGER.debug("lazy cache registration fell back to the action", exc_info=True)
        return
    bind_registered_view(frame, view_name, lineage)


def _refresh_budgets(frame: Any) -> None:
    views = [handle.view_name for handle in frame._handles if not handle.released]
    if not views:
        return

    budgets = _resolve_cache_budgets(frame._alive_token)
    for view in views:
        frame._session.set_lazy_cache_budgets(view, budgets)


def _view_filled(frame: Any) -> bool:
    view = frame._cache_view
    return view is not None and frame._session.lazy_cache_filled(view) is not False


def _writer_source(frame: Any, native: Any) -> Any:
    view = frame._cache_view
    if view is None or frame._lineage_inner is None:
        return native
    if not frame._session.lazy_cache_settings_differ(view):
        return native
    return frame._lineage_inner


def bind_checkpoint_scan(frame: Any, view_name: str, lineage: Any) -> None:
    """Point ``frame`` at a freshly materialized checkpoint view, keeping its ids."""
    frame._session.materialize_as_temp_view(view_name, lineage)
    fresh = frame._session.sql_built(f"SELECT * FROM {view_name}")
    frame._inner = _native.copy_attribute_ids(fresh, lineage)


def release_view_hold(frame: Any, view_name: str) -> None:
    """Release ``frame``'s hold on ``view_name``; the owner also drops the registration."""
    owned = frame._cache_view_owned_handle
    if owned is not None and owned.view_name == view_name:
        frame._cache_view_owned_handle = None
        owned.release()
    frame._handles = tuple(handle for handle in frame._handles if handle.view_name != view_name)


def _warn_storage_level_cosmetic_once(
    alive_token: dict[str, Any],
    level: Any,
    *,
    stacklevel: int = 3,
) -> None:
    """Warn once per session when StorageLevel flags claim disk/off-heap/replication.

    repark always pins to an in-process MemTable; those flags are signature parity only
    ``MEMORY_ONLY`` with replication 1 is honest and does not warn.
    """
    if alive_token.get("storage_level_cosmetic_warned"):
        return
    use_disk = bool(getattr(level, "useDisk", False))
    use_off_heap = bool(getattr(level, "useOffHeap", False))
    try:
        replication = int(getattr(level, "replication", 1))
    except (TypeError, ValueError):
        replication = 1
    if not (use_disk or use_off_heap or replication != 1):
        return
    warnings.warn(
        "repark StorageLevel disk / off-heap / replication flags are accepted for PySpark "
        "signature parity but ignored — cache/persist always materializes to a single-node "
        "in-process MemTable (no disk spill, no off-heap, no replication). "
        "Set repark.cache.max_bytes to refuse oversized materialize (OTH-005/014).",
        UserWarning,
        stacklevel=stacklevel,
    )
    alive_token["storage_level_cosmetic_warned"] = True


def _register_cache_frame(alive_token: dict[str, Any], frame: DataFrame) -> None:
    """Track a DataFrame marked for cache/persist so :meth:`Catalog.clearCache` can drop it."""
    _token_slot(alive_token, "cache_frames", weakref.WeakSet).add(frame)
