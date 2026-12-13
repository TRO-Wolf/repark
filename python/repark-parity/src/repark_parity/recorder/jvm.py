from __future__ import annotations

import decimal
import json
import re
from typing import Any

from repark_parity.recorder.form import line
from repark_parity.recorder.values import UnheldValueError, field_text

LEAF_CLASSES = {
    "NullType": "null",
    "BooleanType": "boolean",
    "ByteType": "byte",
    "ShortType": "short",
    "IntegerType": "int",
    "LongType": "long",
    "FloatType": "float",
    "DoubleType": "double",
    "BinaryType": "binary",
    "DateType": "date",
    "TimestampType": "timestamp",
    "TimestampNTZType": "timestamp_ntz",
    "CalendarIntervalType": "calendar_interval",
    "VariantType": "variant",
}
EXPRESSION_ID = re.compile(r"#\d+")
YEAR_MONTH = ("year", "month")
DAY_TIME = ("day", "hour", "minute", "second")
PASSED_VALUES = (
    "boolean",
    "byte",
    "short",
    "int",
    "long",
    "float",
    "double",
    "date",
    "timestamp",
    "timestamp_ntz",
    "time",
    "year_month",
    "day_time",
)
UNORDERED = ("Join", "Aggregate", "Generate", "Sample", "Distinct")
DESCRIBES = (
    "org.apache.spark.sql.execution.command.DescribeCommandBase",
    "org.apache.spark.sql.execution.command.DescribeColumnCommand",
    "org.apache.spark.sql.catalyst.plans.logical.DescribeRelation",
    "org.apache.spark.sql.catalyst.plans.logical.DescribeColumn",
)
THROUGH = ("Project", "Filter")
COLLATE = " collate "


def class_name(item: Any) -> str:
    """Return a JVM object's simple class name without Scala's trailing dollar."""
    return str(item.getClass().getSimpleName()).rstrip("$")


def describe(jtype: Any) -> dict[str, Any]:
    """Describe a Spark type object as the dict the stored-form writer reads."""
    name = class_name(jtype)
    if name in LEAF_CLASSES:
        return {"t": LEAF_CLASSES[name], "jvm": jtype}
    if name in ("CharType", "VarcharType"):
        return {"t": name[:-4].lower(), "length": int(jtype.length()), "jvm": jtype}
    if name == "StringType":
        type_name = str(jtype.typeName())
        collation = type_name.split(COLLATE, 1)[1] if COLLATE in type_name else "UTF8_BINARY"
        return {"t": "string", "collation": collation, "jvm": jtype}
    if name == "DecimalType":
        return {
            "t": "decimal",
            "precision": int(jtype.precision()),
            "scale": int(jtype.scale()),
            "jvm": jtype,
        }
    if name == "TimeType":
        return {"t": "time", "precision": int(jtype.precision()), "jvm": jtype}
    if name in ("YearMonthIntervalType", "DayTimeIntervalType"):
        words = YEAR_MONTH if name == "YearMonthIntervalType" else DAY_TIME
        tag = "year_month" if name == "YearMonthIntervalType" else "day_time"
        start, end = int(jtype.startField()), int(jtype.endField())
        return {"t": tag, "start": words[start], "end": words[end], "jvm": jtype}
    if name in ("GeometryType", "GeographyType"):
        return {"t": name[:-4].lower(), "srid": int(jtype.srid()), "jvm": jtype}
    return _describe_nested(name, jtype)


def _describe_nested(name: str, jtype: Any) -> dict[str, Any]:
    if name == "ArrayType":
        return {
            "t": "array",
            "element": describe(jtype.elementType()),
            "contains_null": bool(jtype.containsNull()),
            "jvm": jtype,
        }
    if name == "MapType":
        return {
            "t": "map",
            "key": describe(jtype.keyType()),
            "value": describe(jtype.valueType()),
            "value_contains_null": bool(jtype.valueContainsNull()),
            "jvm": jtype,
        }
    if name == "StructType":
        return {
            "t": "struct",
            "fields": [describe_field(item) for item in jtype.fields()],
            "jvm": jtype,
        }
    raise UnheldValueError(f"Spark type {name}")


def describe_field(field: Any) -> dict[str, Any]:
    """Describe a Spark struct field: name, type, nullability and metadata."""
    return {
        "name": str(field.name()),
        "type": describe(field.dataType()),
        "nullable": bool(field.nullable()),
        "metadata": json.loads(str(field.metadata().json())),
    }


def printed_forms(jtype: Any) -> list[str]:
    """Return Spark's three printed forms of a type: simple string, catalog string, SQL."""
    return [str(jtype.simpleString()), str(jtype.catalogString()), str(jtype.sql())]


def column_lines(schema: Any) -> list[str]:
    """Return each output column as a stored field followed by Spark's printed forms of its type."""
    lines = []
    for field in schema.fields():
        lines.append(line("column", field_text(describe_field(field))))
        lines.append(line("printed", *printed_forms(field.dataType())))
    return lines


def extract(container: Any, index: int, kind: dict[str, Any], get_field: Any) -> Any:
    """Return one value of an internal row or array as a Python value, None for NULL."""
    if container.isNullAt(index):
        return None
    return convert(container.get(index, kind["jvm"]), kind, get_field)


def convert(raw: Any, kind: dict[str, Any], get_field: Any) -> Any:
    """Convert one internal Spark value to the Python value the stored-form writer takes."""
    tag = kind["t"]
    if tag in PASSED_VALUES:
        return raw
    if tag == "decimal":
        return unscaled(raw.toJavaBigDecimal(), kind["scale"])
    if tag in ("string", "char", "varchar"):
        return str(raw.toString())
    if tag == "binary":
        return bytes(raw)
    if tag == "calendar_interval":
        return tuple(int(get_field(raw, part)) for part in ("months", "days", "microseconds"))
    if tag == "array":
        return [extract(raw, at, kind["element"], get_field) for at in range(raw.numElements())]
    if tag == "map":
        keys, items = raw.keyArray(), raw.valueArray()
        return [
            (
                extract(keys, at, kind["key"], get_field),
                extract(items, at, kind["value"], get_field),
            )
            for at in range(raw.numElements())
        ]
    if tag == "struct":
        return [
            extract(raw, at, field["type"], get_field) for at, field in enumerate(kind["fields"])
        ]
    raise UnheldValueError(f"a non-null {tag} value")


def unscaled(value: decimal.Decimal, scale: int) -> int:
    """Return a decimal's exact unscaled integer at the given scale."""
    sign, digits, exponent = value.as_tuple()
    number = int("".join(str(digit) for digit in digits) or "0")
    shift = int(exponent) + scale
    if shift < 0 and number % 10**-shift:
        raise UnheldValueError(f"decimal {value} has more than {scale} fraction digits")
    number = number * 10**shift if shift >= 0 else number // 10**-shift
    return -number if sign else number


def is_sorted(plan: Any, jvm: Any) -> bool:
    """Apply Spark's own golden-file rule: is the analyzed plan's output in a fixed order."""
    name = class_name(plan)
    if name in UNORDERED:
        return False
    if any(_is_instance(jvm, described, plan) for described in DESCRIBES):
        return True
    node = plan
    while class_name(node) in THROUGH:
        node = node.child()
    if class_name(node) == "Sort" and bool(getattr(node, "global")()):
        return True
    children = plan.children()
    return any(is_sorted(children.apply(at), jvm) for at in range(children.size()))


def _is_instance(jvm: Any, name: str, item: Any) -> bool:
    try:
        return bool(jvm.java.lang.Class.forName(name).isInstance(item))
    except Exception:
        return False


def _option(value: Any) -> Any:
    if value is None or not value.isDefined():
        return None
    return value.get()


def _line_column(text: str, start: int) -> tuple[int, int]:
    before = text[:start]
    return before.count("\n") + 1, start - (before.rfind("\n") + 1)


def _call(target: Any, method: str) -> Any:
    found = getattr(target, method, None) if target is not None else None
    if found is None:
        return None
    try:
        return found()
    except Exception:
        return None


def error_lines(exc: BaseException, text: str) -> list[str]:
    """Return Spark's refusal as stored lines: classes, condition, parameters, context, texts."""
    origin = getattr(exc, "_origin", None) or getattr(exc, "java_exception", None)
    lines = [line("python", f"{type(exc).__module__}.{type(exc).__qualname__}")]
    if origin is not None:
        lines.append(line("java", str(origin.getClass().getName())))
    condition = _call(exc, "getCondition") or _call(origin, "getCondition")
    if condition:
        lines.append(line("condition", str(condition)))
    state = _call(exc, "getSqlState") or _call(origin, "getSqlState")
    if state:
        lines.append(line("sqlstate", str(state)))
    template = _call(origin, "getDefaultMessageTemplate")
    if template:
        lines.append(line("template", str(template)))
    parameters = _call(exc, "getMessageParameters") or {}
    lines.extend(
        line("parameter", str(key), EXPRESSION_ID.sub("#x", str(parameters[key])))
        for key in sorted(parameters)
    )
    lines.extend(_context_lines(exc, origin, text))
    message = _call(exc, "getMessage") or _call(origin, "getMessage") or str(exc)
    lines.append(line("message", EXPRESSION_ID.sub("#x", str(message))))
    shown = _call(origin, "getSimpleMessage") or _call(origin, "getMessage") or str(exc)
    lines.append(line("shown", EXPRESSION_ID.sub("#x", str(shown))))
    return lines


def _context_lines(exc: BaseException, origin: Any, text: str) -> list[str]:
    contexts = _call(exc, "getQueryContext") or []
    usable = [item for item in contexts if not isinstance(item, str)]
    if usable:
        context = usable[0]
        start, stop = int(context.startIndex()), int(context.stopIndex())
        number, column = _line_column(text, start) if start >= 0 else (0, 0)
        lines = [line("context", "fragment", str(start), str(stop), str(number), str(column))]
        if context.objectType() or context.objectName():
            lines.append(line("object", str(context.objectType()), str(context.objectName())))
        lines.append(line("fragment", str(context.fragment())))
        lines.append(line("summary", str(context.summary())))
        return lines
    position_line = _option(_call(origin, "line"))
    position_start = _option(_call(origin, "startPosition"))
    if position_line is not None and position_start is not None:
        return [line("context", "position", str(position_line), str(position_start))]
    return []
