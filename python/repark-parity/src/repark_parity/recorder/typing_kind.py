from __future__ import annotations

import itertools
from collections.abc import Callable
from typing import Any

from repark_parity.recorder.binding import list_children, list_relation_ids
from repark_parity.recorder.form import line
from repark_parity.recorder.jvm import class_name, describe, describe_field
from repark_parity.recorder.values import UnheldValueError, field_text, type_text

ARITIES = {"unary": 1, "binary": 2, "ternary": 3}
POPULATION = "p"
ANSI_KEY = "spark.sql.ansi.enabled"
MODES = (("ansi", "true"), ("legacy", "false"))
LEAVES = ("AttributeReference", "Literal")
SESSION_CAST = {"ansi": "ANSI", "legacy": "LEGACY"}
MAX_DEPTH = 64


def question_for(template: str, names: list[str], combo: tuple[int, ...]) -> str:
    """Return the template with each placeholder replaced by the named population column."""
    text = template
    for slot, at in enumerate(combo):
        text = text.replace("{" + str(slot) + "}", names[at])
    return text


def render_cast(expression: Any, mode: str, inner: str) -> str:
    """Return a cast as `cast`, `try_cast` or `cast:MODE` with its target type."""
    evaluation = str(expression.evalMode())
    target = type_text(describe(expression.dataType()))
    if evaluation == "TRY":
        return f"(try_cast {target} {inner})"
    if evaluation == SESSION_CAST[mode]:
        return f"(cast {target} {inner})"
    return f"(cast:{evaluation.lower()} {target} {inner})"


def is_identity(expression: Any) -> bool:
    """Tell whether a cast over an operator changes nothing: its input already has the type."""
    child = expression.child()
    return class_name(child) not in LEAVES and bool(child.dataType().equals(expression.dataType()))


def render_typed(expression: Any, columns: list[int], mode: str, depth: int = 0) -> str:
    """Return an analyzed expression: columns by ordinal, casts with their type, literals typed."""
    if depth > MAX_DEPTH:
        return "(deep)"
    name = class_name(expression)
    if name == "AttributeReference":
        found = int(expression.exprId().id())
        return f"(col {columns.index(found)})" if found in columns else "(attribute)"
    if name == "Literal":
        return f"(lit {expression.sql()} {type_text(describe(expression.dataType()))})"
    if name == "Alias":
        return render_typed(expression.child(), columns, mode, depth + 1)
    if name == "Cast" and is_identity(expression):
        return render_typed(expression.child(), columns, mode, depth + 1)
    parts = [render_typed(child, columns, mode, depth + 1) for child in list_children(expression)]
    if name == "Cast":
        return render_cast(expression, mode, parts[0])
    if name == "Collate":
        return f"(collate {expression.dataType().typeName()} {parts[0]})"
    return "(" + " ".join([name, *parts]) + ")"


def render_plan(plan: Any, mode: str) -> str:
    """Return the first item of the top projection, or each branch of a set operation."""
    name = class_name(plan)
    if name == "Project":
        columns = list_relation_ids(plan)
        return render_typed(plan.projectList().apply(0), columns, mode)
    branches = [render_plan(child, mode) for child in list_children(plan)]
    return "(" + " ".join([name, *branches]) + ")"


def answer_one(analyze: Callable[[str], Any], text: str, mode: str) -> list[str]:
    """Return one question's answer: typed tree, type, nullability and name, or the refusal."""
    try:
        analyzed = analyze(text)
    except Exception as exc:
        if not type(exc).__module__.startswith(("pyspark.errors", "py4j.protocol")):
            raise
        condition = getattr(exc, "getCondition", lambda: None)() or "UNKNOWN"
        parameters = dict(getattr(exc, "getMessageParameters", lambda: {})() or {})
        return [
            "refused",
            str(condition),
            *(f"{key}={parameters[key]}" for key in sorted(parameters)),
        ]
    field = analyzed.schema().fields()[0]
    try:
        return [
            "typed",
            render_plan(analyzed, mode),
            type_text(describe(field.dataType())),
            "true" if field.nullable() else "false",
            str(field.name()),
        ]
    except UnheldValueError as exc:
        return ["unheld", str(exc)]


def typing_lines(session: Any, request: Any, analyze: Callable[[str], Any]) -> list[str]:
    """Answer every tuple of the population under both ANSI settings, once if they agree."""
    schema = session.sql(f"SELECT * FROM {POPULATION}")._jdf.schema()
    fields = list(schema.fields())
    names = [str(field.name()) for field in fields]
    lines = [line("column", field_text(describe_field(field))) for field in fields]
    combos = list(itertools.product(range(len(names)), repeat=ARITIES[request["entry"]]))
    found: dict[str, list[list[str]]] = {}
    for mode, value in MODES:
        session.conf.set(ANSI_KEY, value)
        found[mode] = [
            answer_one(analyze, question_for(request["question"], names, combo), mode)
            for combo in combos
        ]
    session.conf.unset(ANSI_KEY)
    for at, combo in enumerate(combos):
        tuple_id = ",".join(str(item) for item in combo)
        on, off = found["ansi"][at], found["legacy"][at]
        if on == off:
            lines.append(line("tuple", tuple_id, "both", *on))
        else:
            lines.append(line("tuple", tuple_id, "ansi", *on))
            lines.append(line("tuple", tuple_id, "legacy", *off))
    return lines
