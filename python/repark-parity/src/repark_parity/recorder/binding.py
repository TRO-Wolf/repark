from __future__ import annotations

from typing import Any

from repark_parity.recorder.form import line
from repark_parity.recorder.jvm import class_name, column_lines

PASSED = (
    "Project",
    "Filter",
    "Sort",
    "Distinct",
    "GlobalLimit",
    "LocalLimit",
    "Offset",
    "Aggregate",
)
UNWRAPPED = ("Alias",)
STEPS = {"GetStructField": "field", "GetArrayStructFields": "fields"}
LOOKUPS = {"GetArrayItem": "item", "GetMapValue": "value"}
MAX_DEPTH = 64


def list_children(node: Any) -> list[Any]:
    """Return a JVM tree node's children as a Python list."""
    children = node.children()
    return [children.apply(at) for at in range(children.size())]


def list_chain(plan: Any) -> list[Any]:
    """Return the nodes above the relation that the binding form walks through, top first."""
    chain = []
    node = plan
    while class_name(node) in PASSED:
        chain.append(node)
        node = node.child()
    return chain


def list_relation_ids(plan: Any) -> list[int]:
    """Return the expression ids of the one relation a query reads, in its column order."""
    node = plan
    while class_name(node) in PASSED:
        node = node.child()
    output = node.output()
    return [int(output.apply(at).exprId().id()) for at in range(output.size())]


def map_renamed_columns(chain: list[Any]) -> dict[int, Any]:
    """Return each alias of a plain column in the chain's projections, by the alias's id."""
    renamed: dict[int, Any] = {}
    for node in chain:
        if class_name(node) == "Aggregate":
            for item in list_sequence(node.aggregateExpressions()):
                if class_name(item) == "Alias":
                    renamed[int(item.exprId().id())] = item.child()
        if class_name(node) != "Project":
            continue
        for item in list_items(node):
            if class_name(item) == "Alias" and class_name(item.child()) == "AttributeReference":
                renamed[int(item.exprId().id())] = item.child()
    return renamed


def render_reference(expression: Any, columns: list[int]) -> str:
    """Return a resolved column as its ordinal in the relation, or its name when none matches."""
    found = int(expression.exprId().id())
    if found in columns:
        return f"(col {columns.index(found)})"
    return f"(attribute {expression.name()})"


def render(
    expression: Any, columns: list[int], depth: int = 0, renamed: dict[int, Any] | None = None
) -> str:
    """Return a resolved expression in the binding form: columns by ordinal, then each step."""
    if depth > MAX_DEPTH:
        return "(deep)"
    name = class_name(expression)
    if name == "AttributeReference":
        seen = (renamed or {}).get(int(expression.exprId().id()))
        if seen is not None and class_name(seen) != "AttributeReference":
            return render(seen, columns, depth + 1, renamed)
        return render_reference(expression if seen is None else seen, columns)
    if name == "Literal":
        return f"(lit {expression.sql()})"
    parts = [render(child, columns, depth + 1, renamed) for child in list_children(expression)]
    if name in UNWRAPPED:
        return parts[0]
    if name in STEPS:
        return f"({STEPS[name]} {parts[0]} {int(expression.ordinal())})"
    if name in LOOKUPS:
        return f"({LOOKUPS[name]} {parts[0]} {parts[1]})"
    return "(" + " ".join([name, *parts]) + ")"


def render_order(order: Any, columns: list[int], renamed: dict[int, Any]) -> str:
    """Return one sort key as its direction, its null order and its resolved value."""
    direction = str(order.direction().sql()).lower()
    nulls = str(order.nullOrdering().sql()).lower().replace(" ", "_")
    return f"(order {direction} {nulls} {render(order.child(), columns, 0, renamed)})"


def list_aggregate_calls(expression: Any) -> list[Any]:
    """Return every aggregate call in an expression, in the order a reader meets them."""
    found = []
    pending = [expression]
    while pending:
        current = pending.pop()
        if class_name(current) == "AggregateExpression":
            found.append(current)
        else:
            pending.extend(reversed(list_children(current)))
    return found


def render_aggregate(call: Any, columns: list[int], renamed: dict[int, Any]) -> str:
    """Return one aggregate call as its function, DISTINCT or ALL, and each argument."""
    function = call.aggregateFunction()
    mode = "distinct" if call.isDistinct() else "all"
    parts = [render(child, columns, 1, renamed) for child in list_children(function)]
    return "(" + " ".join(["aggregate", class_name(function), mode, *parts]) + ")"


def binding_lines(analyzed: Any) -> list[str]:
    """Return the output columns, then each item, sort key and filter as Spark bound it."""
    columns = list_relation_ids(analyzed)
    chain = list_chain(analyzed)
    renamed = map_renamed_columns(chain)
    lines = list(column_lines(analyzed.schema()))
    bound: list[str] = []
    filters: list[str] = []
    for node in chain:
        kind = class_name(node)
        if kind == "Project":
            bound.extend(render(item, columns, 0, renamed) for item in list_items(node))
        elif kind == "Filter":
            filters.append(render(node.condition(), columns, 0, renamed))
        elif kind == "Sort":
            orders = node.order()
            bound.extend(
                render_order(orders.apply(at), columns, renamed) for at in range(orders.size())
            )
        elif kind == "Distinct":
            bound.append("(distinct)")
        elif kind == "Aggregate":
            bound.extend(
                f"(group {render(key, columns, 0, renamed)})"
                for key in list_sequence(node.groupingExpressions())
            )
            bound.extend(
                render_aggregate(call, columns, renamed)
                for item in list_sequence(node.aggregateExpressions())
                for call in list_aggregate_calls(item)
            )
    lines.extend(line("bound", text) for text in bound)
    lines.extend(line("where", text) for text in filters)
    return lines


def list_items(project: Any) -> list[Any]:
    """Return a projection's items as a Python list."""
    return list_sequence(project.projectList())


def list_sequence(items: Any) -> list[Any]:
    """Return a JVM sequence as a Python list."""
    return [items.apply(at) for at in range(items.size())]
