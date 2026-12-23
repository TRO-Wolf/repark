"""Polars-style cell and type spellings for show previews."""

from __future__ import annotations

import re
import string
from typing import Any

_POLARS_NESTED_DEPTH_CAP = 8

_POLARS_SCIENTIFIC_BOUND = 999999.0

_MAX_DECIMAL_PRECISION = 38

_OFFSET_ZONE = re.compile(r"([+-])(\d{2}):?(\d{2})")

_ASCII_LOWER = str.maketrans(string.ascii_uppercase, string.ascii_lowercase)

_POLARS_UNITS = {"s": "ms", "ms": "ms", "us": "μs", "ns": "ns"}

_POLARS_NAMES = {
    "null": "null",
    "bool": "bool",
    "int8": "i8",
    "int16": "i16",
    "int32": "i32",
    "int64": "i64",
    "uint8": "u8",
    "uint16": "u16",
    "uint32": "u32",
    "uint64": "u64",
    "halffloat": "f16",
    "float": "f32",
    "double": "f64",
    "string": "str",
    "large_string": "str",
    "string_view": "str",
    "binary": "binary",
    "large_binary": "binary",
    "binary_view": "binary",
    "date32[day]": "date",
    "date64[ms]": "datetime[ms]",
    "time32[s]": "time",
    "time32[ms]": "time",
    "time64[us]": "time",
    "time64[ns]": "time",
    "duration[s]": "duration[ms]",
    "duration[ms]": "duration[ms]",
    "duration[us]": "duration[μs]",
    "duration[ns]": "duration[ns]",
}

_DUCKDB_TOP_NAMES = {
    "int8": "int8",
    "int16": "int16",
    "int32": "int32",
    "int64": "int64",
    "uint8": "uint8",
    "uint16": "uint16",
    "uint32": "uint32",
    "uint64": "uint64",
}

_DUCKDB_NAMES = {
    "null": '"null"',
    "bool": "boolean",
    "int8": "tinyint",
    "int16": "smallint",
    "int32": "integer",
    "int64": "bigint",
    "uint8": "utinyint",
    "uint16": "usmallint",
    "uint32": "uinteger",
    "uint64": "ubigint",
    "halffloat": "f16",
    "float": "float",
    "double": "double",
    "string": "varchar",
    "large_string": "varchar",
    "string_view": "varchar",
    "binary": "blob",
    "large_binary": "blob",
    "binary_view": "blob",
    "date32[day]": "date",
    "date64[ms]": "date",
    "time32[s]": "time",
    "time32[ms]": "time",
    "time64[us]": "time",
    "time64[ns]": "time_ns",
    "timestamp[s]": "timestamp_s",
    "timestamp[ms]": "timestamp_ms",
    "timestamp[us]": "timestamp",
    "timestamp[ns]": "timestamp_ns",
    "duration[s]": "interval",
    "duration[ms]": "interval",
    "duration[us]": "interval",
    "duration[ns]": "interval",
    "month_day_nano_interval": "interval",
}

_DUCKDB_KEYWORD_TEXT = (
    "abort absolute access action add admin after aggregate all also alter always analyse "
    "analyze and anti any approx array as asc asof assertion assignment asymmetric at attach "
    "attribute authorization backward before begin between bigint binary bit boolean both by "
    "cache call called cascade cascaded case cast catalog centuries century chain char "
    "character characteristics check checkpoint class close cluster coalesce collate "
    "collation column columns comment comments commit committed compression concurrently "
    "configuration conflict connect connection constraint constraints content continue "
    "conversion copy cost create cross csv cube current cursor cycle data database day days "
    "deallocate dec decade decades decimal declare default defaults deferrable deferred "
    "definer delete delimiter delimiters depends desc describe destroy detach dictionary "
    "disable discard disconnect distance distinct do document domain double drop each else "
    "enable encoding encrypted end enum error escape event exact except exclude excluding "
    "exclusive execute exists explain export export_state extension extensions external "
    "extract false family fetch filter first float following for force foreign forward "
    "freeze from full function functions generated glob global grant granted group grouping "
    "grouping_id groups handler having header hold hour hours identity if ignore ilike "
    "immediate immutable implicit import in include including increment index indexes "
    "inherit inherits initially inline inner inout input insensitive insert install instead "
    "int integer intersect interval into invoker is isnull isolation join json key label "
    "lambda language large last lateral leading leakproof left level like limit listen load "
    "local location lock locked logged macro map mapping match matched materialized maxvalue "
    "merge method microsecond microseconds millennia millennium millisecond milliseconds "
    "minute minutes minvalue mode month months move name names national natural nchar "
    "nearest new next no none not nothing notify notnull nowait null nullif nulls numeric "
    "object of off offset oids old on only operator option options or order ordinality "
    "others out outer over overlaps overlay overriding owned owner parallel parser partial "
    "partition partitioned passing password percent persistent pivot pivot_longer "
    "pivot_wider placing plans policy position positional pragma preceding precision prepare "
    "prepared preserve primary prior privileges procedural procedure program publication "
    "qualify quarter quarters quote range read real reassign recheck recursive ref "
    "references referencing refresh register reindex relative release rename repeatable "
    "replace replica reset resource resources respect restart restrict returning returns "
    "revoke right role rollback rollup row rows rule sample savepoint schema schemas scope "
    "scroll search second seconds secret secure security select semi sequence sequences "
    "serializable server session set setof sets share show similar similarity simple skip "
    "smallint snapshot some sorted source sql stable standalone start statement statistics "
    "stdin stdout storage stored strict strip struct subscription substring summarize "
    "symmetric sysid system table tables tablesample tablespace target temp template "
    "temporary text then ties time timestamp to trailing transaction transform treat trigger "
    "trim true truncate trusted try_cast tuple type types unbounded uncommitted unencrypted "
    "union unique unknown unlisten unlogged unpack unpivot until update use user using "
    "vacuum valid validate validator value values varchar variable variadic varying verbose "
    "version view views virtual volatile week weeks when where whitespace window with within "
    "without work wrapper write xml xmlattributes xmlconcat xmlelement xmlexists xmlforest "
    "xmlnamespaces xmlparse xmlpi xmlroot xmlserialize xmltable year years yes zone "
)

_DUCKDB_KEYWORDS = frozenset(_DUCKDB_KEYWORD_TEXT.split())


def _polars_short_sci(negative: bool, int_part: str, int_digits: int) -> str:
    """Spell an integer float in shortest scientific form (``5e8``, ``1.5e8``)."""
    digits = int_part.lstrip("0").rstrip("0") or "0"
    mantissa = digits[0] + ("." + digits[1:] if len(digits) > 1 else "")
    sign = "-" if negative else ""
    return f"{sign}{mantissa}e{int_digits - 1}"


def _polars_padded_sci(value: float) -> str:
    """Spell a float in four-decimal scientific form without padded exponents."""
    mantissa, _, exponent = f"{value:.4e}".partition("e")
    sign = "-" if exponent.startswith("-") else ""
    trimmed = exponent.lstrip("+-").lstrip("0") or "0"
    return f"{mantissa}e{sign}{trimmed}"


def _polars_round_six(value: float) -> str:
    """Round a float to six decimals, trimming spare zeros but keeping one."""
    text = f"{value:.6f}".rstrip("0")
    if text.endswith("."):
        text += "0"
    return text


def _polars_float_text(value: float) -> str:
    """Spell a float the way polars mixed mode spells it, from the shortest expansion."""
    if value != value:
        return "NaN"
    if value == float("inf"):
        return "inf"
    if value == float("-inf"):
        return "-inf"
    from decimal import Decimal

    fixed = format(Decimal(repr(value)), "f")
    negative = fixed.startswith("-")
    unsigned = fixed[1:] if negative else fixed
    int_part, _, frac_part = unsigned.partition(".")
    magnitude = abs(value)
    if not frac_part.strip("0"):
        if magnitude < _POLARS_SCIENTIFIC_BOUND:
            return fixed
        if len(int_part) + int(negative) <= 9:
            return _polars_short_sci(negative, int_part, len(int_part))
        return _polars_padded_sci(value)
    if len(fixed) > 9:
        if magnitude < 1e-6 or magnitude > _POLARS_SCIENTIFIC_BOUND:
            return _polars_padded_sci(value)
        return _polars_round_six(value)
    return fixed


def _polars_nested_text(value: Any, arrow_type: Any | None, *, truncate_at: int | None) -> str:
    """Spell a struct or list cell the way polars spells it, recursing with a depth cap."""
    return _polars_nested_at_depth(value, arrow_type, truncate_at=truncate_at, depth=0)


def _polars_nested_at_depth(
    value: Any,
    arrow_type: Any | None,
    *,
    truncate_at: int | None,
    depth: int,
) -> str:
    """Spell one nested value; past the depth cap values fall back to plain text."""
    import pyarrow.types as pat

    if value is None:
        return "null"
    if depth > _POLARS_NESTED_DEPTH_CAP:
        return str(value)
    if isinstance(value, str):
        if truncate_at is not None and truncate_at > 0 and len(value) > truncate_at:
            value = value[:truncate_at] + "…"
        return '"' + value + '"'
    if isinstance(value, dict) and arrow_type is not None and pat.is_struct(arrow_type):
        parts = [
            _polars_nested_at_depth(
                value.get(field.name), field.type, truncate_at=truncate_at, depth=depth + 1
            )
            for field in arrow_type
        ]
        return "{" + ",".join(parts) + "}"
    if (
        isinstance(value, (list, tuple))
        and arrow_type is not None
        and (
            pat.is_list(arrow_type)
            or pat.is_large_list(arrow_type)
            or pat.is_fixed_size_list(arrow_type)
        )
    ):
        element_type: Any | None = arrow_type.value_field.type
        items = [
            _polars_nested_at_depth(item, element_type, truncate_at=truncate_at, depth=depth + 1)
            for item in value
        ]
        if len(items) > 3:
            return "[" + ", ".join(items[:2]) + ", … " + items[-1] + "]"
        return "[" + ", ".join(items) + "]"
    return _cell_text(value, style="polars", truncate_at=truncate_at)


def _cell_text(
    value: Any,
    *,
    style: str,
    truncate_at: int | None,
    arrow_type: Any | None = None,
) -> str:
    """Format one cell with the null, NaN, boolean, and truncation spellings for ``style``."""
    if value is None:
        text = "null" if style == "polars" else "NULL"
    elif isinstance(value, bool):
        text = "true" if value else "false"
    elif isinstance(value, float):
        if style == "polars":
            text = _polars_float_text(value)
        elif value != value:
            text = "nan"
        else:
            text = str(value)
    elif style == "polars" and arrow_type is not None and isinstance(value, (dict, list, tuple)):
        text = _polars_nested_text(value, arrow_type, truncate_at=None)
        if truncate_at is not None and truncate_at > 0 and len(text) > truncate_at:
            text = text[:truncate_at] + "…"
        return text
    else:
        text = str(value)
    if truncate_at is not None and truncate_at > 0 and len(text) > truncate_at:
        if style == "polars":
            text = text[:truncate_at] + "…"
        elif truncate_at >= 3:
            text = text[: max(0, truncate_at - 3)] + "..."
        else:
            text = text[:truncate_at]
    return text


def _table_to_cell_rows(
    table: Any,
    *,
    truncate_at: int | None,
    style: str,
) -> list[list[str]]:
    """Convert an Arrow table to string cell rows for a show style."""
    import pyarrow as pa
    import pyarrow.types as pat

    names = list(table.column_names)
    column_types = [field.type for field in table.schema]
    narrow_float = [
        pat.is_float32(column_type) or pat.is_float16(column_type) for column_type in column_types
    ]
    rows: list[list[str]] = []
    for mapping in table.to_pylist():
        cells: list[str] = []
        for name, column_type, is_narrow in zip(names, column_types, narrow_float, strict=True):
            raw = mapping.get(name)
            if is_narrow and isinstance(raw, float):
                raw = pa.scalar(raw, type=column_type).as_py()
            cells.append(
                _cell_text(raw, style=style, truncate_at=truncate_at, arrow_type=column_type)
            )
        rows.append(cells)
    return rows


def _arrow_pa_type_label(arrow_type: Any, *, style: str) -> str:
    """Map a ``pyarrow.DataType`` to a polars- or duckdb-style display label."""
    if style == "polars":
        return _polars_type_label(arrow_type)
    return _duckdb_type_label(arrow_type, top=True)


def _polars_zone(zone: str) -> str | None:
    if zone in {"+00:00", "utc"}:
        return "UTC"
    if zone[:1] not in {"+", "-"}:
        return zone
    offset = _OFFSET_ZONE.fullmatch(zone)
    if offset is None:
        return None
    sign, hours, minutes = offset.groups()
    if minutes != "00" or int(hours) > (14 if sign == "+" else 12):
        return None
    return f"Etc/GMT{'-' if sign == '+' else '+'}{int(hours)}"


def _is_variable_list(arrow_type: Any) -> bool:
    import pyarrow.types as pat

    return (
        pat.is_list(arrow_type)
        or pat.is_large_list(arrow_type)
        or pat.is_list_view(arrow_type)
        or pat.is_large_list_view(arrow_type)
    )


def _polars_type_label(arrow_type: Any) -> str:
    import pyarrow.types as pat

    named = _POLARS_NAMES.get(str(arrow_type))
    if named is not None:
        return named
    if pat.is_decimal(arrow_type):
        if arrow_type.precision > _MAX_DECIMAL_PRECISION:
            return f"decimal({arrow_type.precision},{arrow_type.scale})"
        return f"decimal[{arrow_type.precision},{arrow_type.scale}]"
    if pat.is_fixed_size_binary(arrow_type):
        return "binary"
    if pat.is_timestamp(arrow_type):
        unit = _POLARS_UNITS[arrow_type.unit]
        if arrow_type.tz is None:
            return f"datetime[{unit}]"
        zone = _polars_zone(arrow_type.tz)
        if zone is None:
            return _duckdb_type_label(arrow_type, top=True)
        return f"datetime[{unit}, {zone}]"
    if pat.is_interval(arrow_type):
        return _duckdb_type_label(arrow_type, top=True)
    if pat.is_dictionary(arrow_type):
        value_type = arrow_type.value_type
        if _POLARS_NAMES.get(str(value_type)) == "str":
            return "cat"
        return _polars_type_label(value_type)
    if pat.is_fixed_size_list(arrow_type):
        sizes: list[str] = []
        element = arrow_type
        while pat.is_fixed_size_list(element):
            sizes.append(str(element.list_size))
            element = element.value_type
        shape = sizes[0] if len(sizes) == 1 else "(" + ", ".join(sizes) + ")"
        return f"array[{_polars_type_label(element)}, {shape}]"
    if _is_variable_list(arrow_type):
        return f"list[{_polars_type_label(arrow_type.value_type)}]"
    if pat.is_struct(arrow_type):
        return f"struct[{arrow_type.num_fields}]"
    if pat.is_map(arrow_type):
        key = _polars_type_label(arrow_type.key_type)
        return f"map[{key}, {_polars_type_label(arrow_type.item_type)}]"
    return _style_type_label(str(arrow_type), style="polars")


def _duckdb_identifier(name: str) -> str:
    plain = (
        name != ""
        and not name[0].isdigit()
        and all(char.isascii() and (char.isalnum() or char == "_") for char in name)
        and name.lower() not in _DUCKDB_KEYWORDS
    )
    text = name if plain else '"' + name.replace('"', '""') + '"'
    return text.translate(_ASCII_LOWER)


def _duckdb_type_label(arrow_type: Any, *, top: bool) -> str:
    import pyarrow.types as pat

    key = str(arrow_type)
    if top and key in _DUCKDB_TOP_NAMES:
        return _DUCKDB_TOP_NAMES[key]
    named = _DUCKDB_NAMES.get(key)
    if named is not None:
        return named
    if pat.is_decimal(arrow_type):
        return f"decimal({arrow_type.precision},{arrow_type.scale})"
    if pat.is_fixed_size_binary(arrow_type):
        return "blob"
    if pat.is_timestamp(arrow_type):
        return "timestamptz_ns" if arrow_type.unit == "ns" else "timestamp with time zone"
    if pat.is_dictionary(arrow_type):
        return _duckdb_type_label(arrow_type.value_type, top=top)
    if pat.is_fixed_size_list(arrow_type):
        element = _duckdb_type_label(arrow_type.value_type, top=False)
        return f"{element}[{arrow_type.list_size}]"
    if _is_variable_list(arrow_type):
        return _duckdb_type_label(arrow_type.value_type, top=top) + "[]"
    if pat.is_struct(arrow_type):
        if arrow_type.num_fields == 0:
            return "struct"
        fields = ", ".join(
            f"{_duckdb_identifier(field.name)} {_duckdb_type_label(field.type, top=False)}"
            for field in arrow_type
        )
        return f"struct({fields})"
    if pat.is_map(arrow_type):
        key_label = _duckdb_type_label(arrow_type.key_type, top=False)
        return f"map({key_label}, {_duckdb_type_label(arrow_type.item_type, top=False)})"
    return _style_type_label(key, style="duckdb")


def _style_type_label(type_key: str, *, style: str) -> str:
    """Map a logical type key (or Arrow type string) to a short polars/duckdb display label."""
    key = type_key.lower()
    if style == "polars":
        if key in {"int8", "byte", "tinyint"}:
            return "i8"
        if key in {"int16", "short", "smallint"}:
            return "i16"
        if key in {"int", "integer", "int32"}:
            return "i32"
        if key in {"long", "bigint", "int64"}:
            return "i64"
        if key in {"double", "float64"}:
            return "f64"
        if key in {"float", "float32", "real"}:
            return "f32"
        if key in {"string", "varchar", "utf8", "large_string", "string_view"}:
            return "str"
        if key in {"boolean", "bool"}:
            return "bool"
        if key.startswith("decimal"):
            return key
        if key in {"date"}:
            return "date"
        if key.startswith("timestamp"):
            return "datetime[μs]"
        return key
    if key in {"int8", "byte", "tinyint"}:
        return "int8"
    if key in {"int16", "short", "smallint"}:
        return "int16"
    if key in {"int", "integer", "int32"}:
        return "int32"
    if key in {"long", "bigint", "int64"}:
        return "int64"
    if key in {"double", "float64"}:
        return "double"
    if key in {"float", "float32", "real"}:
        return "float"
    if key in {"string", "varchar", "utf8", "large_string", "string_view"}:
        return "varchar"
    if key in {"boolean", "bool"}:
        return "boolean"
    if key.startswith("decimal"):
        return key
    if key in {"date"}:
        return "date"
    if key.startswith("timestamp"):
        return "timestamp"
    return key


def _polars_column_gap(
    names: list[str],
    type_labels: list[str],
    head_rows: list[list[str]],
    tail_rows: list[list[str]],
    max_cols: int | None,
) -> tuple[list[str], list[str], list[list[str]], list[list[str]], int | None]:
    """Hide columns past ``max_cols`` behind one gap column; ``None`` when everything fits."""
    if max_cols is None or len(names) <= max_cols:
        return names, type_labels, head_rows, tail_rows, None
    head_cols = (max_cols + 1) // 2
    tail_cols = max_cols - head_cols
    keep = list(range(head_cols)) + list(range(len(names) - tail_cols, len(names)))
    gap_names = [names[index] for index in keep]
    gap_labels = [type_labels[index] for index in keep]
    gap_head = [[row[index] for index in keep] for row in head_rows]
    gap_tail = [[row[index] for index in keep] for row in tail_rows]
    gap_names.insert(head_cols, "…")
    gap_labels.insert(head_cols, "")
    gap_head = [[*row[:head_cols], "…", *row[head_cols:]] for row in gap_head]
    gap_tail = [[*row[:head_cols], "…", *row[head_cols:]] for row in gap_tail]
    return gap_names, gap_labels, gap_head, gap_tail, head_cols
