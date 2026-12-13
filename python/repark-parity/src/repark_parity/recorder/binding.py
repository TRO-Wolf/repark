from __future__ import annotations

import re
from typing import Any

from repark_parity.recorder.form import fields_of, line
from repark_parity.recorder.jvm import class_name, column_lines, describe, describe_field
from repark_parity.recorder.values import field_text, type_text

PASSED = (
    "Project",
    "Filter",
    "Sort",
    "Distinct",
    "GlobalLimit",
    "LocalLimit",
    "Offset",
    "Aggregate",
    "Window",
    "Generate",
)
LEAF_WRAPPERS = ("SubqueryAlias", "Project")
FRAME_UNITS = {"RowFrame": "rows", "RangeFrame": "range"}
FRAME_WORDS = {
    "UnboundedPreceding": "unboundedpreceding",
    "CurrentRow": "currentrow",
    "UnboundedFollowing": "unboundedfollowing",
}
UNWRAPPED = ("Alias",)
STEPS = {"GetStructField": "field", "GetArrayStructFields": "fields"}
LOOKUPS = {"GetArrayItem": "item", "GetMapValue": "value"}
MAX_DEPTH = 64
SUBQUERIES = {"ScalarSubquery": "scalar", "InSubquery": "in", "Exists": "exists"}
UNWALKED = ("ListQuery", "LateralSubquery")
THROUGH_JOIN = ("Project", "SubqueryAlias")
OUTER_MARK = re.compile(r"\(outer #\d+\)")


def list_children(node: Any) -> list[Any]:
    """Return a JVM tree node's children as a Python list."""
    children = node.children()
    return [children.apply(at) for at in range(children.size())]


def is_using(node: Any, tag: Any) -> bool:
    """Return whether a node is the projection Spark puts over a USING or NATURAL join."""
    return (
        tag is not None
        and class_name(node) == "Project"
        and bool(node.getTagValue(tag).isDefined())
    )


def unwrap_cte(plan: Any) -> Any:
    """Return the query under a WITH clause's common table expressions, or the plan itself."""
    return plan.plan() if class_name(plan) == "WithCTE" else plan


def list_chain(plan: Any, tag: Any = None) -> list[Any]:
    """Return the nodes above the relation that the binding form walks through, top first."""
    chain = []
    node = unwrap_cte(plan)
    while class_name(node) in PASSED and not is_using(node, tag):
        chain.append(node)
        node = node.child()
    return chain


def reaches_join(node: Any) -> bool:
    """Return whether a node is a join, or projections and aliases over one."""
    current = node
    while class_name(current) in THROUGH_JOIN:
        children = list_children(current)
        if len(children) != 1:
            return False
        current = children[0]
    return class_name(current) == "Join"


def output_ids(node: Any) -> list[int]:
    """Return the expression ids of a node's output, in its column order."""
    output = node.output()
    return [int(output.apply(at).exprId().id()) for at in range(output.size())]


def find_leaf(node: Any) -> Any | None:
    """Return the Generate or Range under a relation's aliases and projections, or None."""
    current = node
    for _ in range(MAX_DEPTH):
        kind = class_name(current)
        if kind in ("Generate", "Range"):
            return current
        if kind not in LEAF_WRAPPERS or len(list_children(current)) != 1:
            return None
        current = current.child()
    return None


def walk_join(
    node: Any,
    joins: list[Any],
    renamed: dict[int, Any],
    depth: int = 0,
    leaves: list[Any] | None = None,
) -> list[int]:
    """Return the ids of every relation a join reads, left to right, and collect each join."""
    kind = class_name(node)
    if depth > MAX_DEPTH or not reaches_join(node):
        leaf = find_leaf(node)
        if leaves is not None and leaf is not None:
            leaves.append(leaf)
        return output_ids(node)
    if kind == "Join":
        joins.append(node)
        left = walk_join(node.left(), joins, renamed, depth + 1, leaves)
        return left + walk_join(node.right(), joins, renamed, depth + 1, leaves)
    if kind == "Project":
        for item in list_items(node):
            if class_name(item) == "Alias":
                renamed[int(item.exprId().id())] = item.child()
    return walk_join(node.child(), joins, renamed, depth + 1, leaves)


def list_relation_ids(
    plan: Any,
    tag: Any = None,
    joins: list[Any] | None = None,
    renamed: dict[int, Any] | None = None,
    leaves: list[Any] | None = None,
) -> list[int]:
    """Return the ids of the relations a query reads, then each generator's added columns."""
    node = unwrap_cte(plan)
    generates = []
    while class_name(node) in PASSED and not is_using(node, tag):
        if class_name(node) == "Generate":
            generates.append(node)
        node = node.child()
    ids = walk_join(
        node, [] if joins is None else joins, {} if renamed is None else renamed, 0, leaves
    )
    for generate in reversed(generates):
        ids.extend(int(made.exprId().id()) for made in list_sequence(generate.generatorOutput()))
    return ids


def render_generate(node: Any, columns: list[int], renamed: dict[int, Any]) -> str:
    """Return a generator as its class, whether it is outer, its arguments and added columns."""
    generator = node.generator()
    arguments = [render(child, columns, 1, renamed) for child in list_children(generator)]
    made = [
        f"(output {made.name()} {type_text(describe(made.dataType()))} "
        f"{'true' if made.nullable() else 'false'})"
        for made in list_sequence(node.nullableOutput())
    ]
    outer = "outer" if node.outer() else "inner"
    return "(" + " ".join(["generate", class_name(generator), outer, *arguments, *made]) + ")"


def render_leaf(leaf: Any, columns: list[int], renamed: dict[int, Any]) -> str:
    """Return a relation's Generate as a generator, or its Range as its four values."""
    if class_name(leaf) == "Generate":
        return render_generate(leaf, columns, renamed)
    slices = leaf.numSlices()
    shown = str(slices.get()) if slices.isDefined() else "none"
    return f"(range {leaf.start()} {leaf.end()} {leaf.step()} {shown})"


def render_join(join: Any, columns: list[int], renamed: dict[int, Any]) -> str:
    """Return one join as its type and its resolved condition, or none."""
    condition = join.condition()
    shown = render(condition.get(), columns, 0, renamed) if condition.isDefined() else "none"
    return f"(join {str(join.joinType().sql()).lower().replace(' ', '_')} {shown})"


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


def list_named(node: Any) -> list[Any]:
    """Return the named expressions a projection, a window or an aggregate defines."""
    kind = class_name(node)
    if kind == "Project":
        return list_items(node)
    if kind == "Window":
        return list_sequence(node.windowExpressions())
    if kind == "Aggregate":
        return list_sequence(node.aggregateExpressions())
    return []


def map_windowed_columns(chain: list[Any]) -> dict[int, Any]:
    """Return every alias of the chain's projections, windows and aggregates, by the alias's id."""
    renamed: dict[int, Any] = {}
    for node in chain:
        for item in list_named(node):
            if class_name(item) == "Alias":
                renamed[int(item.exprId().id())] = item.child()
    return renamed


def render_bound(bound: Any, columns: list[int], depth: int, renamed: dict[int, Any]) -> str:
    """Return one frame bound as its word, or its resolved offset."""
    word = FRAME_WORDS.get(class_name(bound))
    return word if word is not None else render(bound, columns, depth + 1, renamed)


def render_window(expression: Any, columns: list[int], depth: int, renamed: dict[int, Any]) -> str:
    """Return one window call as its function, partition keys, sort keys and frame."""
    function = expression.windowFunction()
    if class_name(function) == "AggregateExpression":
        head = render_aggregate(function, columns, renamed)
    else:
        head = render(function, columns, depth + 1, renamed)
    spec = expression.windowSpec()
    keys = [render(key, columns, depth + 1, renamed) for key in list_sequence(spec.partitionSpec())]
    orders = [render_order(order, columns, renamed) for order in list_sequence(spec.orderSpec())]
    frame = spec.frameSpecification()
    unit = class_name(frame)
    bounds: list[str] = []
    if unit == "SpecifiedWindowFrame":
        unit = FRAME_UNITS.get(class_name(frame.frameType()), class_name(frame.frameType()))
        bounds = [render_bound(frame.lower(), columns, depth, renamed)]
        bounds.append(render_bound(frame.upper(), columns, depth, renamed))
    shown = "(" + " ".join(["frame", unit, *bounds]) + ")"
    partition = "(" + " ".join(["partition", *keys]) + ")"
    return "(" + " ".join(["window", head, partition, *orders, shown]) + ")"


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
    if name == "WindowExpression":
        return render_window(expression, columns, depth, renamed or {})
    if name == "OuterReference":
        return f"(outer #{int(expression.e().exprId().id())})"
    parts = [render(child, columns, depth + 1, renamed) for child in list_children(expression)]
    if name in UNWRAPPED:
        return parts[0]
    if name in STEPS:
        return f"({STEPS[name]} {parts[0]} {int(expression.ordinal())})"
    if name in LOOKUPS:
        return f"({LOOKUPS[name]} {parts[0]} {parts[1]})"
    if name == "Cast":
        return f"(Cast {parts[0]} {expression.dataType().sql()})"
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


def level_columns(
    plan: Any, tag: Any = None, leaves: list[Any] | None = None
) -> tuple[list[int], dict[int, Any], list[Any]]:
    """Return a level's relation ids, the aliases its chain defines by id, and its joins."""
    joins: list[Any] = []
    through: dict[int, Any] = {}
    columns = list_relation_ids(plan, tag, joins, through, leaves)
    chain = list_chain(plan, tag)
    windowed = any(class_name(node) == "Window" for node in chain)
    renamed = map_windowed_columns(chain) if windowed else map_renamed_columns(chain)
    renamed.update(through)
    return columns, renamed, joins


def resolve_outer(text: str, shown: dict[int, str]) -> str:
    """Return a level's text with each outer reference written as the outer column it binds to."""
    for number, written in shown.items():
        text = text.replace(f"(outer #{number})", f"(outer {written})")
    return OUTER_MARK.sub("(outer (attribute ?))", text)


def binding_lines(analyzed: Any, tag: Any = None, nested: bool = True) -> list[str]:
    """Return the output columns, then each item, sort key, join and filter as Spark bound it."""
    leaves: list[Any] = []
    columns, renamed, joins = level_columns(analyzed, tag, leaves)
    chain = list_chain(analyzed, tag)
    windowed = any(class_name(node) == "Window" for node in chain)
    lines = list(column_lines(analyzed.schema()))
    bound: list[str] = []
    filters: list[str] = []
    projected = False
    for node in chain:
        kind = class_name(node)
        if kind == "Project" and windowed and projected:
            continue
        if kind == "Project":
            projected = True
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
        elif kind == "Generate":
            bound.append(render_generate(node, columns, renamed))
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
    bound.extend(render_join(join, columns, renamed) for join in joins)
    bound.extend(render_leaf(leaf, columns, renamed) for leaf in leaves)
    lines.extend(line("bound", text) for text in bound)
    if nested:
        lines.extend(line("bound", text) for text in subquery_texts(analyzed, tag, 1))
    lines.extend(line("where", text) for text in filters)
    return lines


def list_subqueries(plan: Any) -> list[Any]:
    """Return every scalar, IN and EXISTS subquery in a plan's nodes, top node first."""
    found = []
    nodes = [plan]
    while nodes:
        node = nodes.pop()
        pending = list(reversed(list_sequence(node.expressions())))
        while pending:
            current = pending.pop()
            name = class_name(current)
            if name in SUBQUERIES:
                found.append(current)
            if name not in UNWALKED:
                pending.extend(reversed(list_children(current)))
        nodes.extend(reversed(list_children(node)))
    return found


def subquery_texts(plan: Any, tag: Any, depth: int) -> list[str]:
    """Return each subquery's kind, type, nullability and outer references, then its own binding."""
    texts: list[str] = []
    if depth > MAX_DEPTH:
        return ["(subquery deep)"]
    columns, renamed, _ = level_columns(plan, tag)
    for expression in list_subqueries(plan):
        kind = SUBQUERIES[class_name(expression)]
        held = expression.query() if kind == "in" else expression
        inner = held.plan()
        nullable = "true" if expression.nullable() else "false"
        typed = type_text(describe(expression.dataType()))
        attributes = list_sequence(held.outerAttrs())
        texts.append(f"(subquery {depth} {kind} {typed} {nullable} outer {len(attributes)})")
        texts.extend(
            f"(subquery {depth} column {field_text(describe_field(field))})"
            for field in inner.schema().fields()
        )
        shown: dict[int, str] = {}
        for attribute in attributes:
            text = render(attribute, columns, 0, renamed)
            texts.append(f"(subquery {depth} outer {text})")
            if class_name(attribute) == "AttributeReference":
                shown[int(attribute.exprId().id())] = text
        for raw in binding_lines(inner, tag, nested=False):
            key, *fields = fields_of(raw)
            if key in ("bound", "where"):
                texts.append(f"(subquery {depth} {key} {resolve_outer(fields[0], shown)})")
        texts.extend(subquery_texts(inner, tag, depth + 1))
    return texts


def list_items(project: Any) -> list[Any]:
    """Return a projection's items as a Python list."""
    return list_sequence(project.projectList())


def list_sequence(items: Any) -> list[Any]:
    """Return a JVM sequence as a Python list."""
    return [items.apply(at) for at in range(items.size())]
