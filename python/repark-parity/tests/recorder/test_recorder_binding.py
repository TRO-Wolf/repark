from __future__ import annotations

from types import SimpleNamespace
from typing import Any

from repark_parity.recorder.binding import (
    binding_lines,
    list_relation_ids,
    list_subqueries,
    render,
)
from repark_parity.recorder.form import parse_requests


def make_seq(items: list[Any]) -> SimpleNamespace:
    return SimpleNamespace(size=lambda: len(items), apply=lambda at: items[at])


def make_node(kind: str, children: list[Any], facts: dict[str, Any]) -> SimpleNamespace:
    calls: dict[str, Any] = {
        "getClass": lambda: SimpleNamespace(getSimpleName=lambda: kind),
        "children": lambda: make_seq(children),
        "child": lambda: children[0],
        "expressions": lambda: make_seq([]),
    }
    for name, value in facts.items():
        calls[name] = lambda value=value: value
    return SimpleNamespace(**calls)


def make_attribute(number: int, name: str) -> SimpleNamespace:
    return make_node(
        "AttributeReference", [], {"exprId": SimpleNamespace(id=lambda: number), "name": name}
    )


def make_literal(sql: str) -> SimpleNamespace:
    return make_node("Literal", [], {"sql": sql})


def test_a_resolved_expression_renders_columns_by_ordinal_and_each_extraction() -> None:
    columns = [11, 12, 13]
    field = make_node("GetStructField", [make_attribute(12, "st")], {"ordinal": 1})
    item = make_node("GetArrayItem", [make_attribute(13, "arr"), make_literal("0")], {})
    value = make_node("GetMapValue", [field, make_literal("'x'")], {})
    alias = make_node("Alias", [value], {})
    added = make_node("Add", [make_attribute(11, "k"), make_literal("1")], {})
    assert render(field, columns) == "(field (col 1) 1)"
    assert render(item, columns) == "(item (col 2) (lit 0))"
    assert render(alias, columns) == "(value (field (col 1) 1) (lit 'x'))"
    assert render(make_attribute(99, "other"), columns) == "(attribute other)"
    assert render(added, columns) == "(Add (col 0) (lit 1))"


def test_a_cast_records_its_target_type() -> None:
    target = make_node("DecimalType", [], {"sql": "DECIMAL(20,0)"})
    cast = make_node("Cast", [make_attribute(11, "k")], {"dataType": target})
    assert render(cast, [11]) == "(Cast (col 0) DECIMAL(20,0))"


def test_the_relation_is_the_first_node_under_the_projections_and_filters() -> None:
    output = make_seq([make_attribute(5, "k"), make_attribute(6, "v")])
    relation = make_node("SubqueryAlias", [], {"output": output})
    condition = make_node("IsNotNull", [make_attribute(6, "v")], {})
    filtered = make_node("Filter", [relation], {"condition": condition})
    schema = SimpleNamespace(fields=lambda: [])
    items = make_seq([make_attribute(5, "k")])
    project = make_node("Project", [filtered], {"projectList": items, "schema": schema})
    assert list_relation_ids(project) == [5, 6]
    assert binding_lines(project) == ["bound\t(col 0)", "where\t(IsNotNull (col 1))"]


def test_a_binding_request_is_a_kind_of_its_own() -> None:
    text = "cell\tb1\nkind\tbinding\ncatalog\ticeberg\nquestion\tSELECT k FROM ice.ns.t\nend\n"
    assert parse_requests(text)[0]["kind"] == "binding"


def make_order(child: Any, direction: str, nulls: str) -> SimpleNamespace:
    facts = {
        "child": child,
        "direction": SimpleNamespace(sql=lambda: direction),
        "nullOrdering": SimpleNamespace(sql=lambda: nulls),
    }
    return make_node("SortOrder", [child], facts)


def make_alias(child: Any, number: int) -> SimpleNamespace:
    return make_node("Alias", [child], {"exprId": SimpleNamespace(id=lambda: number)})


def test_a_sort_key_sees_through_a_renamed_column_and_a_hidden_column_is_walked() -> None:
    relation = make_node(
        "SubqueryAlias", [], {"output": make_seq([make_attribute(5, "a"), make_attribute(6, "b")])}
    )
    schema = SimpleNamespace(fields=lambda: [])
    renamed = make_alias(make_attribute(6, "b"), 9)
    lower = make_node(
        "Project",
        [relation],
        {"projectList": make_seq([renamed, make_attribute(5, "a")]), "schema": schema},
    )
    orders = make_seq(
        [
            make_order(make_attribute(9, "x"), "ASC", "NULLS FIRST"),
            make_order(make_attribute(5, "a"), "DESC", "NULLS LAST"),
        ]
    )
    sort = make_node("Sort", [lower], {"order": orders})
    distinct = make_node("Distinct", [sort], {})
    upper = make_node(
        "Project", [distinct], {"projectList": make_seq([make_attribute(9, "x")]), "schema": schema}
    )
    assert list_relation_ids(upper) == [5, 6]
    assert binding_lines(upper) == [
        "bound\t(col 1)",
        "bound\t(distinct)",
        "bound\t(order asc nulls_first (col 1))",
        "bound\t(order desc nulls_last (col 0))",
        "bound\t(col 1)",
        "bound\t(col 0)",
    ]


def test_an_aggregate_records_its_keys_and_a_sort_key_sees_through_its_aggregate() -> None:
    relation = make_node(
        "SubqueryAlias", [], {"output": make_seq([make_attribute(5, "a"), make_attribute(6, "b")])}
    )
    schema = SimpleNamespace(fields=lambda: [])
    counted = make_node("Count", [make_attribute(6, "b")], {})
    call = make_node("AggregateExpression", [counted], {"aggregateFunction": counted})
    call.isDistinct = lambda: False
    total = make_alias(call, 9)
    summed = make_node("Sum", [make_attribute(6, "b")], {})
    distinct = make_node("AggregateExpression", [summed], {"aggregateFunction": summed})
    distinct.isDistinct = lambda: True
    shifted = make_alias(make_node("Add", [distinct, make_literal("1")], {}), 10)
    facts = {
        "groupingExpressions": make_seq([make_attribute(5, "a")]),
        "aggregateExpressions": make_seq([make_attribute(5, "a"), total, shifted]),
        "schema": schema,
    }
    aggregate = make_node("Aggregate", [relation], facts)
    orders = make_seq([make_order(make_attribute(9, "count(b)"), "DESC", "NULLS LAST")])
    sort = make_node("Sort", [aggregate], {"order": orders, "schema": schema})
    assert list_relation_ids(sort) == [5, 6]
    assert binding_lines(sort) == [
        "bound\t(order desc nulls_last (AggregateExpression (Count (col 1))))",
        "bound\t(group (col 0))",
        "bound\t(aggregate Count all (col 1))",
        "bound\t(aggregate Sum distinct (col 1))",
    ]


def make_join(left: Any, right: Any, kind: str, condition: Any) -> SimpleNamespace:
    join_type = SimpleNamespace(sql=lambda: kind)
    present = SimpleNamespace(isDefined=lambda: condition is not None, get=lambda: condition)
    facts = {"left": left, "right": right, "joinType": join_type, "condition": present}
    return make_node("Join", [left, right], facts)


def test_a_join_numbers_the_columns_of_each_side_in_turn_and_records_each_join() -> None:
    left = make_node("SubqueryAlias", [], {"output": make_seq([make_attribute(5, "a")])})
    right = make_node("SubqueryAlias", [], {"output": make_seq([make_attribute(7, "a")])})
    third = make_node("SubqueryAlias", [], {"output": make_seq([make_attribute(9, "c")])})
    equal = make_node("EqualTo", [make_attribute(5, "a"), make_attribute(7, "a")], {})
    inner = make_join(left, right, "LEFT OUTER", equal)
    merged = make_alias(
        make_node("Coalesce", [make_attribute(5, "a"), make_attribute(7, "a")], {}), 11
    )
    using = make_node("Project", [inner], {"projectList": make_seq([merged])})
    using.getTagValue = lambda tag: SimpleNamespace(isDefined=lambda: tag == "hidden")
    outer = make_join(using, third, "CROSS", None)
    schema = SimpleNamespace(fields=lambda: [])
    items = make_seq([make_attribute(11, "a"), make_attribute(9, "c")])
    project = make_node("Project", [outer], {"projectList": items, "schema": schema})
    project.getTagValue = lambda tag: SimpleNamespace(isDefined=lambda: False)
    assert list_relation_ids(project, "hidden") == [5, 7, 9]
    assert binding_lines(project, "hidden") == [
        "bound\t(Coalesce (col 0) (col 1))",
        "bound\t(col 2)",
        "bound\t(join cross none)",
        "bound\t(join left_outer (EqualTo (col 0) (col 1)))",
    ]


def make_window(function: Any, keys: list[Any], orders: list[Any], frame: Any) -> SimpleNamespace:
    spec = make_node(
        "WindowSpecDefinition",
        [],
        {
            "partitionSpec": make_seq(keys),
            "orderSpec": make_seq(orders),
            "frameSpecification": frame,
        },
    )
    return make_node(
        "WindowExpression", [function], {"windowFunction": function, "windowSpec": spec}
    )


def test_a_window_records_its_function_keys_and_frame_and_only_the_top_projection() -> None:
    relation = make_node(
        "SubqueryAlias", [], {"output": make_seq([make_attribute(5, "a"), make_attribute(6, "b")])}
    )
    plus = make_alias(make_node("Add", [make_attribute(5, "a"), make_literal("1")], {}), 8)
    regular = make_node("Project", [relation], {"projectList": make_seq([plus])})
    order = make_node(
        "SortOrder",
        [make_attribute(8, "_w0")],
        {
            "direction": SimpleNamespace(sql=lambda: "ASC"),
            "nullOrdering": SimpleNamespace(sql=lambda: "NULLS FIRST"),
            "child": make_attribute(8, "_w0"),
        },
    )
    frame = make_node(
        "SpecifiedWindowFrame",
        [],
        {
            "frameType": make_node("RowFrame", [], {}),
            "lower": make_node("UnboundedPreceding", [], {}),
            "upper": make_node("UnaryMinus", [make_literal("1")], {}),
        },
    )
    rank = make_node("Rank", [make_attribute(8, "_w0")], {})
    window = make_window(rank, [make_attribute(6, "b")], [order], frame)
    windows = make_node(
        "Window", [regular], {"windowExpressions": make_seq([make_alias(window, 9)])}
    )
    middle = make_node("Project", [windows], {"projectList": make_seq([make_attribute(9, "r")])})
    schema = SimpleNamespace(fields=lambda: [])
    items = make_seq([make_attribute(9, "r")])
    project = make_node("Project", [middle], {"projectList": items, "schema": schema})
    for node in (project, middle, regular):
        node.getTagValue = lambda tag: SimpleNamespace(isDefined=lambda: False)
    assert binding_lines(project) == [
        "bound\t(window (Rank (Add (col 0) (lit 1))) (partition (col 1))"
        " (order asc nulls_first (Add (col 0) (lit 1)))"
        " (frame rows unboundedpreceding (UnaryMinus (lit 1))))",
    ]


def make_type(kind: str) -> SimpleNamespace:
    return make_node(kind, [], {})


def test_a_subquery_is_recorded_with_its_kind_type_and_its_own_binding() -> None:
    schema = SimpleNamespace(fields=lambda: [])
    inner_relation = make_node("SubqueryAlias", [], {"output": make_seq([make_attribute(7, "a")])})
    inner = make_node(
        "Project",
        [inner_relation],
        {"projectList": make_seq([make_attribute(7, "a")]), "schema": schema},
    )
    facts = {
        "plan": inner,
        "dataType": make_type("IntegerType"),
        "nullable": True,
        "outerAttrs": make_seq([]),
    }
    scalar = make_node("ScalarSubquery", [], facts)
    relation = make_node("SubqueryAlias", [], {"output": make_seq([make_attribute(5, "k")])})
    items = make_seq([make_alias(scalar, 9)])
    outer = make_node(
        "Project",
        [relation],
        {"projectList": items, "schema": schema, "expressions": items},
    )
    assert list_subqueries(outer) == [scalar]
    assert binding_lines(outer) == [
        "bound\t(ScalarSubquery)",
        "bound\t(subquery 1 scalar int true outer 0)",
        "bound\t(subquery 1 bound (col 0))",
    ]


def test_an_outer_reference_is_recorded_as_the_outer_column_it_binds_to() -> None:
    schema = SimpleNamespace(fields=lambda: [])
    outer_column = make_attribute(5, "k")
    inner_relation = make_node("SubqueryAlias", [], {"output": make_seq([make_attribute(7, "d")])})
    reference = make_node("OuterReference", [], {"e": outer_column})
    condition = make_node("EqualTo", [make_attribute(7, "d"), reference], {})
    inner = make_node("Filter", [inner_relation], {"condition": condition, "schema": schema})
    facts = {
        "plan": inner,
        "dataType": make_type("BooleanType"),
        "nullable": False,
        "outerAttrs": make_seq([outer_column]),
    }
    exists = make_node("Exists", [outer_column], facts)
    relation = make_node("SubqueryAlias", [], {"output": make_seq([make_attribute(5, "k")])})
    items = make_seq([make_alias(exists, 9)])
    outer = make_node(
        "Project",
        [relation],
        {"projectList": items, "schema": schema, "expressions": items},
    )
    assert binding_lines(outer) == [
        "bound\t(Exists (col 0))",
        "bound\t(subquery 1 exists boolean false outer 1)",
        "bound\t(subquery 1 outer (col 0))",
        "bound\t(subquery 1 where (EqualTo (col 0) (outer (col 0))))",
    ]


def test_a_with_clause_is_walked_through_to_the_query_under_it() -> None:
    schema = SimpleNamespace(fields=lambda: [])
    relation = make_node("SubqueryAlias", [], {"output": make_seq([make_attribute(5, "col")])})
    items = make_seq([make_attribute(5, "col")])
    project = make_node("Project", [relation], {"projectList": items, "schema": schema})
    definition = make_node("CTERelationDef", [], {})
    top = make_node("WithCTE", [definition, project], {"plan": project, "schema": schema})
    assert list_relation_ids(top) == [5]
    assert binding_lines(top) == ["bound\t(col 0)"]


def make_typed(number: int, name: str, nullable: bool) -> SimpleNamespace:
    made = make_attribute(number, name)
    made.dataType = lambda: make_node("IntegerType", [], {})
    made.nullable = lambda: nullable
    return made


def test_a_generator_numbers_its_added_columns_after_the_relation_and_is_recorded() -> None:
    relation = make_node("SubqueryAlias", [], {"output": make_seq([make_attribute(5, "a")])})
    explode = make_node("Explode", [make_attribute(5, "a")], {})
    facts = {
        "generator": explode,
        "outer": True,
        "generatorOutput": make_seq([make_attribute(8, "col")]),
        "nullableOutput": make_seq([make_typed(8, "col", True)]),
    }
    generate = make_node("Generate", [relation], facts)
    schema = SimpleNamespace(fields=lambda: [])
    items = make_seq([make_attribute(8, "col"), make_attribute(5, "a")])
    project = make_node("Project", [generate], {"projectList": items, "schema": schema})
    assert list_relation_ids(project) == [5, 8]
    assert binding_lines(project) == [
        "bound\t(col 1)",
        "bound\t(col 0)",
        "bound\t(generate Explode outer (col 0) (output col int true))",
    ]


def test_a_range_under_an_alias_is_recorded_with_its_four_values() -> None:
    absent = SimpleNamespace(isDefined=lambda: False)
    facts = {
        "output": make_seq([make_attribute(3, "id")]),
        "start": 0,
        "end": 5,
        "step": 2,
        "numSlices": absent,
    }
    leaf = make_node("Range", [], facts)
    alias = make_node("SubqueryAlias", [leaf], {"output": make_seq([make_attribute(3, "id")])})
    schema = SimpleNamespace(fields=lambda: [])
    items = make_seq([make_attribute(3, "id")])
    project = make_node("Project", [alias], {"projectList": items, "schema": schema})
    assert binding_lines(project) == ["bound\t(col 0)", "bound\t(range 0 5 2 none)"]
