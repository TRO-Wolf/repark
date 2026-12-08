from __future__ import annotations

import math
import struct
import unicodedata
from typing import Any

LEAVES = (
    "null",
    "boolean",
    "byte",
    "short",
    "int",
    "long",
    "float",
    "double",
    "binary",
    "date",
    "timestamp",
    "timestamp_ntz",
    "calendar_interval",
    "variant",
    "string",
)
INTEGRAL = ("byte", "short", "int", "long", "date", "timestamp", "timestamp_ntz")
UNHELD = ("variant", "geometry", "geography")
BINARY_COLLATION = "UTF8_BINARY"


class UnheldValueError(ValueError):
    """A Spark value the stored form cannot hold, such as a non-null variant."""


def quote(text: str) -> str:
    """Quote a string as the stored text form does."""
    out = ['"']
    for character in text:
        if character == "\\":
            out.append("\\\\")
        elif character == '"':
            out.append('\\"')
        elif character == "\n":
            out.append("\\n")
        elif character == "\t":
            out.append("\\t")
        elif character == "\r":
            out.append("\\r")
        elif unicodedata.category(character) == "Cc":
            out.append("\\u{" + format(ord(character), "x") + "}")
        else:
            out.append(character)
    out.append('"')
    return "".join(out)


def _rust_float(text: str) -> str:
    if "e" not in text:
        return text
    mantissa, exponent = text.split("e")
    return f"{mantissa}e{int(exponent)}"


def _single_bits(value: float) -> int | None:
    try:
        return struct.unpack("<I", struct.pack("<f", value))[0]
    except OverflowError:
        return None


def float_text(value: float, single: bool) -> str:
    """Return a float's stored text: shortest digits that read back to the same bits, sign kept."""
    if math.isnan(value):
        if single:
            return f"nan:{_single_bits(value):08x}"
        return f"nan:{struct.unpack('<Q', struct.pack('<d', value))[0]:016x}"
    if not single or math.isinf(value):
        return _rust_float(repr(value))
    bits = _single_bits(value)
    for digits in range(1, 10):
        candidate = f"{value:.{digits}g}"
        if _single_bits(float(candidate)) == bits:
            return _rust_float(repr(float(candidate)))
    return _rust_float(repr(value))


def metadata_text(entries: dict[str, Any]) -> str:
    """Return a field's metadata, from Spark's JSON object, in the stored form."""
    return (
        "[" + " ".join(f"(entry {quote(key)} {_meta(item)})" for key, item in entries.items()) + "]"
    )


def _meta(item: Any) -> str:
    if item is None:
        return "null"
    if isinstance(item, bool):
        return "true" if item else "false"
    if isinstance(item, int):
        return f"(long {item})"
    if isinstance(item, float):
        return f"(double {float_text(item, single=False)})"
    if isinstance(item, str):
        return quote(item)
    if isinstance(item, dict):
        return f"(metadata {metadata_text(item)})"
    if isinstance(item, list):
        return "(array [" + " ".join(_meta(part) for part in item) + "])"
    raise UnheldValueError(f"metadata value of type {type(item).__name__}")


def field_text(field: dict[str, Any]) -> str:
    """Return one struct field or output column in the stored form."""
    tail = "true" if field["nullable"] else "false"
    if field.get("metadata"):
        tail += " :metadata " + metadata_text(field["metadata"])
    return f"(field {quote(field['name'])} {type_text(field['type'])} {tail})"


def type_text(kind: dict[str, Any]) -> str:
    """Return a type, described as a dict built from Spark's type object, in the stored form."""
    tag = kind["t"]
    if tag == "string" and kind.get("collation", BINARY_COLLATION) != BINARY_COLLATION:
        return f"(string {quote(kind['collation'])})"
    if tag in LEAVES:
        return tag
    if tag == "decimal":
        return f"(decimal {kind['precision']} {kind['scale']})"
    if tag in ("char", "varchar"):
        return f"({tag} {kind['length']})"
    if tag == "time":
        return f"(time {kind['precision']})"
    if tag in ("year_month", "day_time"):
        return f"({tag} {kind['start']} {kind['end']})"
    if tag in ("geometry", "geography"):
        srid = kind.get("srid")
        return f"({tag} {'-' if srid is None else srid})"
    if tag == "array":
        flag = "true" if kind["contains_null"] else "false"
        return f"(array {type_text(kind['element'])} {flag})"
    if tag == "map":
        flag = "true" if kind["value_contains_null"] else "false"
        return f"(map {type_text(kind['key'])} {type_text(kind['value'])} {flag})"
    if tag == "struct":
        return "(struct" + "".join(" " + field_text(field) for field in kind["fields"]) + ")"
    raise UnheldValueError(f"type {tag!r}")


def value_text(kind: dict[str, Any], value: Any) -> str:
    """Return one value of the given type in the stored form; a typed null when value is None."""
    tag = kind["t"]
    if value is None:
        return f"(null {type_text(kind)})"
    if tag in UNHELD or tag == "null":
        raise UnheldValueError(f"a non-null {tag} value")
    if tag == "boolean":
        return "true" if value else "false"
    if tag in INTEGRAL:
        return f"({tag} {int(value)})"
    if tag in ("float", "double"):
        return f"({tag} {float_text(float(value), single=tag == 'float')})"
    if tag == "decimal":
        return f"(decimal {kind['precision']} {kind['scale']} {int(value)})"
    if tag == "string":
        if kind.get("collation", BINARY_COLLATION) == BINARY_COLLATION:
            return quote(value)
        return f"(string {quote(value)} {quote(kind['collation'])})"
    if tag in ("char", "varchar"):
        return f"({tag} {kind['length']} {quote(value)})"
    if tag == "binary":
        return f"(binary {quote(bytes(value).hex())})"
    if tag == "time":
        return f"(time {kind['precision']} {int(value)})"
    if tag == "calendar_interval":
        months, days, micros = value
        return f"(calendar_interval {months} {days} {micros})"
    if tag in ("year_month", "day_time"):
        return f"({tag} {kind['start']} {kind['end']} {int(value)})"
    return _nested_text(kind, value)


def _nested_text(kind: dict[str, Any], value: Any) -> str:
    tag = kind["t"]
    if tag == "array":
        items = " ".join(value_text(kind["element"], item) for item in value)
        return f"(array {type_text(kind)} [{items}])"
    if tag == "map":
        entries = " ".join(
            f"(entry {value_text(kind['key'], key)} {value_text(kind['value'], item)})"
            for key, item in value
        )
        return f"(map {type_text(kind)} [{entries}])"
    if tag == "struct":
        items = " ".join(
            value_text(field["type"], item)
            for field, item in zip(kind["fields"], value, strict=True)
        )
        return f"(struct {type_text(kind)} [{items}])"
    raise UnheldValueError(f"type {tag!r}")


def canonical_rows(rows: list[list[str]], kept: bool) -> list[list[str]]:
    """Return rows in Spark's order when the query fixes one, else sorted by their stored text."""
    if kept:
        return list(rows)
    return sorted(rows, key="\t".join)
