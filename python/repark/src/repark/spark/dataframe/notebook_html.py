from __future__ import annotations

import functools
import html
from collections.abc import Callable, Iterable, Sequence
from datetime import UTC
from typing import Any

_NULL_KEY = "Spark map conversion rejects null keys; use toArrow() to preserve entries"
_UNHASHABLE_KEY = "Spark map conversion requires hashable keys; use toArrow() to preserve entries"
_DUPLICATE_KEY = "Spark map conversion rejects duplicate keys; use toArrow() to preserve entries"
_NULL_CELL = '<td style="padding:4px 8px;font-style:italic;opacity:0.65;">NULL</td>'
_FOOTER = '<div style="font-size:0.85em;opacity:0.75;margin-top:4px;">'


class _Row(tuple[Any, ...]):
    _names: tuple[str, ...]

    def __repr__(self) -> str:
        pairs = zip(self._names, self, strict=False)
        return "Row(" + ", ".join(f"{name}={value!r}" for name, value in pairs) + ")"


def _named_row(names: tuple[str, ...], values: Iterable[Any]) -> _Row:
    row = tuple.__new__(_Row, values)
    row._names = names
    return row


def _truncate(value: str, width: int) -> str:
    if width <= 0 or len(value) <= width:
        return value
    return value[: max(0, width - 3)] + "." * min(width, 3)


def _format_html_table(
    columns: Sequence[str],
    types: Sequence[str],
    rows: Sequence[Sequence[object]],
    *,
    truncate: int = 20,
    has_more: bool = False,
    max_rows: int = 20,
) -> str:
    headers = "".join(
        f'<th style="text-align:left;padding:4px 8px;border-bottom:2px solid #999;">'
        f"<div>{html.escape(name)}</div>"
        f'<div style="font-weight:normal;font-size:0.85em;opacity:0.7;">{html.escape(dtype)}</div>'
        f"</th>"
        for name, dtype in zip(columns, types, strict=False)
    )
    body_rows: list[str] = []
    for row in rows:
        cells = []
        for value in row:
            if value is None:
                cells.append(_NULL_CELL)
            else:
                text = _truncate(str(value), truncate)
                cells.append(f'<td style="padding:4px 8px;">{html.escape(text)}</td>')
        body_rows.append(f'<tr style="border-bottom:1px solid #ddd;">{"".join(cells)}</tr>')
    footer_text = (
        f"only showing top {max_rows} {'row' if max_rows == 1 else 'rows'}"
        if has_more
        else f"{len(rows)} {'row' if len(rows) == 1 else 'rows'}"
    )
    return (
        '<div style="overflow-x:auto;">'
        '<table style="border-collapse:collapse;'
        'font-family:var(--jp-code-font-family,monospace);font-size:0.9em;">'
        f"<thead><tr>{headers}</tr></thead>"
        f"<tbody>{''.join(body_rows)}</tbody>"
        "</table>"
        f"{_FOOTER}{html.escape(footer_text)}</div>"
        "</div>"
    )


def _format_html_notice(message: str) -> str:
    return (
        '<pre style="font-family:var(--jp-code-font-family,monospace);font-size:0.9em;">'
        f"{html.escape(message)}</pre>"
    )


def _utc_wall(value: Any) -> Any:
    return None if value is None else value.astimezone(UTC).replace(tzinfo=None)


def _convert_list(element: Callable[[Any], Any], value: Any) -> Any:
    return None if value is None else [element(item) for item in value]


def _convert_map(
    key_converter: Callable[[Any], Any] | None,
    value_converter: Callable[[Any], Any] | None,
    value: Any,
) -> Any:
    if value is None:
        return None
    result: dict[Any, Any] = {}
    for raw_key, item in value:
        key = raw_key if key_converter is None else key_converter(raw_key)
        if key is None:
            raise ValueError(_NULL_KEY)
        try:
            duplicate = key in result
        except TypeError:
            raise ValueError(_UNHASHABLE_KEY) from None
        if duplicate:
            raise ValueError(_DUPLICATE_KEY)
        result[key] = item if value_converter is None else value_converter(item)
    return result


def _convert_struct(
    names: tuple[str, ...],
    children: tuple[Callable[[Any], Any] | None, ...],
    value: Any,
) -> Any:
    if value is None:
        return None
    return _named_row(
        names,
        (
            value[name] if child is None else child(value[name])
            for name, child in zip(names, children, strict=False)
        ),
    )


def _converter(dtype: Any) -> Callable[[Any], Any] | None:
    import pyarrow as pa

    if pa.types.is_timestamp(dtype) and dtype.tz is not None:
        return _utc_wall
    if pa.types.is_list(dtype):
        element = _converter(dtype.value_type)
        return None if element is None else functools.partial(_convert_list, element)
    if pa.types.is_map(dtype):
        return functools.partial(
            _convert_map, _converter(dtype.key_type), _converter(dtype.item_type)
        )
    if not pa.types.is_struct(dtype):
        return None
    names = tuple(field.name for field in dtype)
    children = tuple(_converter(field.type) for field in dtype)
    return functools.partial(_convert_struct, names, children)


def _spark_rows(table: Any) -> list[tuple[Any, ...]]:
    converters = [_converter(field.type) for field in table.schema]
    columns = [column.to_pylist() for column in table.columns]
    for index, convert in enumerate(converters):
        if convert is not None:
            columns[index] = [convert(value) for value in columns[index]]
    return list(zip(*columns, strict=False))


def _native_rows(table: Any) -> list[tuple[Any, ...]]:
    if not table.num_columns:
        return [() for _ in range(table.num_rows)]
    return list(zip(*(column.to_pylist() for column in table.columns), strict=False))
