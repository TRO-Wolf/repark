from __future__ import annotations

import json
import math
import re
from collections.abc import Callable
from typing import Any

TOKEN = re.compile(
    r"\s*(?:(?P<string>'(?:[^']|'')*')|(?P<number>-?[0-9]+(?:\.[0-9]+)?)"
    r"|(?P<op>==|!=|<=|>=|&&|\|\||[!<>()\[\],.])|(?P<name>[A-Za-z_][A-Za-z0-9_-]*))"
)
STATUS_CALL = re.compile(r"\b(?:always|success|failure|cancelled)\s*\(")
WRAPPED = re.compile(r"^\s*\$\{\{(.*)\}\}\s*$", re.DOTALL)
BINARY = (("||",), ("&&",), ("==", "!="), ("<", "<=", ">", ">="))


def tokens(text: str) -> list[tuple[str, Any]]:
    found: list[tuple[str, Any]] = []
    index = 0
    while index < len(text):
        if text[index:].strip() == "":
            break
        match = TOKEN.match(text, index)
        if match is None:
            raise ValueError(f"cannot read {text[index:]!r}")
        index = match.end()
        kind = match.lastgroup or ""
        value: Any = match.group(kind)
        if kind == "string":
            value = value[1:-1].replace("''", "'")
        elif kind == "number":
            value = float(value)
        elif kind == "name" and value in ("true", "false", "null"):
            kind, value = "literal", {"true": True, "false": False, "null": None}[value]
        found.append((kind, value))
    return found


def number(value: Any) -> float:
    if value is None:
        return 0.0
    if isinstance(value, bool):
        return 1.0 if value else 0.0
    if isinstance(value, int | float):
        return float(value)
    if isinstance(value, str):
        if value.strip() == "":
            return 0.0
        try:
            return float(value)
        except ValueError:
            return math.nan
    return math.nan


def truthy(value: Any) -> bool:
    if isinstance(value, float) and math.isnan(value):
        return False
    return value not in (None, False, 0, "")


def equal(left: Any, right: Any) -> bool:
    if isinstance(left, str) and isinstance(right, str):
        return left.lower() == right.lower()
    if type(left) is type(right) and not isinstance(left, dict | list):
        return left == right
    if isinstance(left, dict | list) or isinstance(right, dict | list):
        return left is right
    return number(left) == number(right)


def text_of(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    return str(value)


def format_text(template: str, *values: Any) -> str:
    return re.sub(r"\{(\d+)\}", lambda match: text_of(values[int(match.group(1))]), template)


class Expression:
    def __init__(self, text: str, context: dict[str, Any], status: dict[str, bool]) -> None:
        self.items = tokens(text)
        self.position = 0
        self.context = context
        self.status = status
        self.functions: dict[str, Callable[..., Any]] = {
            "always": lambda: True,
            "success": lambda: status["success"],
            "failure": lambda: status["failure"],
            "cancelled": lambda: status["cancelled"],
            "format": format_text,
            "fromJSON": lambda value: json.loads(value),
            "hashFiles": lambda *paths: "hash(" + ",".join(paths) + ")",
        }

    def peek(self) -> tuple[str, Any] | None:
        return self.items[self.position] if self.position < len(self.items) else None

    def take(self, value: str | None = None) -> tuple[str, Any]:
        item = self.peek()
        if item is None or (value is not None and item[1] != value):
            raise ValueError(f"expected {value!r} at {self.position}, got {item!r}")
        self.position += 1
        return item

    def evaluate(self) -> Any:
        value = self.binary(0)
        if self.peek() is not None:
            raise ValueError(f"trailing {self.items[self.position :]!r}")
        return value

    def binary(self, level: int) -> Any:
        if level == len(BINARY):
            return self.unary()
        left = self.binary(level + 1)
        while (item := self.peek()) is not None and item[0] == "op" and item[1] in BINARY[level]:
            operator = self.take()[1]
            right = self.binary(level + 1)
            left = self.combine(operator, left, right)
        return left

    def combine(self, operator: str, left: Any, right: Any) -> Any:
        if operator == "||":
            return left if truthy(left) else right
        if operator == "&&":
            return right if truthy(left) else left
        if operator == "==":
            return equal(left, right)
        if operator == "!=":
            return not equal(left, right)
        compare = {"<": float.__lt__, "<=": float.__le__, ">": float.__gt__, ">=": float.__ge__}
        return compare[operator](number(left), number(right))

    def unary(self) -> Any:
        item = self.peek()
        if item == ("op", "!"):
            self.take()
            return not truthy(self.unary())
        return self.postfix(self.primary())

    def primary(self) -> Any:
        kind, value = self.take()
        if kind in ("string", "number", "literal"):
            return value
        if (kind, value) == ("op", "("):
            inner = self.binary(0)
            self.take(")")
            return inner
        if kind != "name":
            raise ValueError(f"unexpected {value!r}")
        if self.peek() == ("op", "("):
            self.take()
            arguments = []
            while self.peek() != ("op", ")"):
                arguments.append(self.binary(0))
                if self.peek() == ("op", ","):
                    self.take()
            self.take(")")
            return self.functions[value](*arguments)
        return self.context.get(value)

    def postfix(self, value: Any) -> Any:
        while (item := self.peek()) in (("op", "."), ("op", "[")):
            self.take()
            if item == ("op", "."):
                key = self.take()[1]
            else:
                key = self.binary(0)
                self.take("]")
            value = value.get(key) if isinstance(value, dict) else None
        return value


def unwrap(text: str) -> str:
    match = WRAPPED.match(text)
    return match.group(1) if match else text


def evaluate(text: str, context: dict[str, Any], status: dict[str, bool] | None = None) -> Any:
    state = status or {"success": True, "failure": False, "cancelled": False}
    return Expression(unwrap(text), context, state).evaluate()


def job_runs(text: str | None, context: dict[str, Any], status: dict[str, bool]) -> bool:
    if text is None:
        return status["success"]
    body = unwrap(text)
    if STATUS_CALL.search(body) is None:
        body = f"success() && ({body})"
    return truthy(Expression(body, context, status).evaluate())


def interpolate(text: str, context: dict[str, Any]) -> str:
    return re.sub(
        r"\$\{\{(.*?)\}\}", lambda match: text_of(evaluate(match.group(1), context)), text
    )
