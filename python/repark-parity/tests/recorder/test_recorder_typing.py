from __future__ import annotations

from types import SimpleNamespace
from typing import Any

from repark_parity.recorder.form import parse_requests
from repark_parity.recorder.typing_kind import answer_one, question_for, render_typed


def make_seq(items: list[Any]) -> SimpleNamespace:
    return SimpleNamespace(size=lambda: len(items), apply=lambda at: items[at])


def make_type(kind: str) -> SimpleNamespace:
    return SimpleNamespace(
        getClass=lambda: SimpleNamespace(getSimpleName=lambda: kind),
        equals=lambda other: other.getClass().getSimpleName() == kind,
    )


def make_node(kind: str, children: list[Any], facts: dict[str, Any]) -> SimpleNamespace:
    calls: dict[str, Any] = {
        "getClass": lambda: SimpleNamespace(getSimpleName=lambda: kind),
        "children": lambda: make_seq(children),
        "child": lambda: children[0],
    }
    for name, value in facts.items():
        calls[name] = lambda value=value: value
    return SimpleNamespace(**calls)


def make_column(number: int, data_type: str) -> SimpleNamespace:
    facts = {"exprId": SimpleNamespace(id=lambda: number), "dataType": make_type(data_type)}
    return make_node("AttributeReference", [], facts)


def make_cast(child: Any, data_type: str, mode: str) -> SimpleNamespace:
    return make_node("Cast", [child], {"dataType": make_type(data_type), "evalMode": mode})


def test_a_template_names_the_population_columns() -> None:
    names = ["c0", "c1", "c2"]
    assert question_for("SELECT {0} + {1} FROM p", names, (2, 0)) == "SELECT c2 + c0 FROM p"
    assert question_for("SELECT {0} IN ({1}, {2}) FROM p", names, (1, 1, 2)) == (
        "SELECT c1 IN (c1, c2) FROM p"
    )


def test_casts_print_their_type_and_whether_the_session_mode_made_them() -> None:
    columns = [7, 8]
    left = make_cast(make_column(7, "IntegerType"), "LongType", "ANSI")
    added = make_node(
        "Add", [left, make_column(8, "LongType")], {"dataType": make_type("LongType")}
    )
    assert render_typed(added, columns, "ansi") == "(Add (cast long (col 0)) (col 1))"
    assert render_typed(added, columns, "legacy") == "(Add (cast:ansi long (col 0)) (col 1))"
    tried = make_cast(make_column(8, "LongType"), "IntegerType", "TRY")
    assert render_typed(tried, columns, "ansi") == "(try_cast int (col 1))"


def test_a_cast_over_an_operator_that_changes_nothing_is_not_printed() -> None:
    columns = [1, 2]
    inner = make_node(
        "TimestampAddInterval",
        [make_column(1, "TimestampType"), make_column(2, "CalendarIntervalType")],
        {"dataType": make_type("TimestampType")},
    )
    outer = make_cast(inner, "TimestampType", "ANSI")
    assert render_typed(outer, columns, "ansi") == "(TimestampAddInterval (col 0) (col 1))"


PARAMETERS = {"sqlExpr": '"(c1 + c2)"', "left": '"INT"', "right": '"BOOLEAN"'}
RefusedError = type(
    "RefusedError",
    (Exception,),
    {
        "getCondition": lambda _self: "DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES",
        "getMessageParameters": lambda _self: PARAMETERS,
        "__module__": "pyspark.errors.exceptions.captured",
    },
)


def analyze_refusing(_: str) -> Any:
    raise RefusedError("refused")


def test_a_refusal_is_its_condition_and_sorted_parameters() -> None:
    analyze = analyze_refusing

    assert answer_one(analyze, "SELECT c1 + c2 FROM p", "ansi") == [
        "refused",
        "DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES",
        'left="INT"',
        'right="BOOLEAN"',
        'sqlExpr="(c1 + c2)"',
    ]


def test_a_typing_request_needs_an_arity() -> None:
    text = "cell\tt1\nkind\ttyping\nentry\tbinary\nquestion\tSELECT {0} + {1} FROM p\nend\n"
    assert parse_requests(text)[0]["entry"] == "binary"
