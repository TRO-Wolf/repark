from __future__ import annotations

from typing import Any

from repark_parity.recorder.form import line
from repark_parity.recorder.jvm import class_name, column_lines

PASSED = ("Project", "Filter")
UNWRAPPED = ("Alias",)
STEPS = {"GetStructField": "field", "GetArrayStructFields": "fields"}
LOOKUPS = {"GetArrayItem": "item", "GetMapValue": "value"}
MAX_DEPTH = 64


def list_children(node: Any) -> list[Any]:
    """Return a JVM tree node's children as a Python list."""
    children = node.children()
    return [children.apply(at) for at in range(children.size())]


def list_relation_ids(plan: Any) -> list[int]:
    """Return the expression ids of the one relation a query reads, in its column order."""
    node = plan
    while class_name(node) in PASSED:
        node = node.child()
    output = node.output()
    return [int(output.apply(at).exprId().id()) for at in range(output.size())]


def render_reference(expression: Any, columns: list[int]) -> str:
    """Return a resolved column as its ordinal in the relation, or its name when none matches."""
    found = int(expression.exprId().id())
    if found in columns:
        return f"(col {columns.index(found)})"
    return f"(attribute {expression.name()})"


def render(expression: Any, columns: list[int], depth: int = 0) -> str:
    """Return a resolved expression in the binding form: columns by ordinal, then each step."""
    if depth > MAX_DEPTH:
        return "(deep)"
    name = class_name(expression)
    if name == "AttributeReference":
        return render_reference(expression, columns)
    if name == "Literal":
        return f"(lit {expression.sql()})"
    parts = [render(child, columns, depth + 1) for child in list_children(expression)]
    if name in UNWRAPPED:
        return parts[0]
    if name in STEPS:
        return f"({STEPS[name]} {parts[0]} {int(expression.ordinal())})"
    if name in LOOKUPS:
        return f"({LOOKUPS[name]} {parts[0]} {parts[1]})"
    return "(" + " ".join([name, *parts]) + ")"


def binding_lines(analyzed: Any) -> list[str]:
    """Return the output columns, then each projected item and each filter as Spark bound it."""
    columns = list_relation_ids(analyzed)
    lines = list(column_lines(analyzed.schema()))
    node = analyzed
    while class_name(node) in PASSED:
        if class_name(node) == "Project":
            lines.extend(line("bound", render(item, columns)) for item in list_items(node))
        else:
            lines.append(line("where", render(node.condition(), columns)))
        node = node.child()
    return lines


def list_items(project: Any) -> list[Any]:
    """Return a projection's items as a Python list."""
    items = project.projectList()
    return [items.apply(at) for at in range(items.size())]
