from __future__ import annotations

from collections import Counter
from pathlib import Path
from typing import TypedDict

from repark_parity.recorder.form import line

FIXTURES = (
    Path(__file__).resolve().parents[5] / "crates" / "repark-testkit" / "tests" / "fixtures"
) / "families"
MASK = (1 << 64) - 1
KINDS = ("column?", "column", "literal", "null", "foldable")
LITERAL_KINDS = ("literal", "null")
LAMBDAS = ("x -> x", "x -> x IS NOT NULL")
FIELDS = ("YEAR", "MONTH", "DAY", "HOUR", "MINUTE", "SECOND", "DAYOFWEEK", "QUARTER", "DOY")
DIGITS = "1234567890" * 4
STRUCT_NAMES = "abcdefghij"
DAY_TIME = ("day", "hour", "minute", "second")
TIME_KEY = "spark.sql.timeType.enabled"
GRID = (
    "void",
    "boolean",
    "byte",
    "short",
    "int",
    "long",
    "float",
    "double",
    "decimal(1,0)",
    "decimal(10,0)",
    "decimal(10,2)",
    "decimal(20,0)",
    "decimal(38,0)",
    "decimal(38,18)",
    "decimal(38,38)",
    "string",
    "string:UTF8_LCASE",
    "string:UNICODE_CI",
    "string:UTF8_BINARY_RTRIM",
    "binary",
    "date",
    "timestamp",
    "timestamp_ntz",
    "calendar_interval",
    "ym:year-year",
    "ym:year-month",
    "ym:month-month",
    "dt:day-day",
    "dt:day-hour",
    "dt:day-minute",
    "dt:day-second",
    "dt:hour-hour",
    "dt:hour-minute",
    "dt:hour-second",
    "dt:minute-minute",
    "dt:minute-second",
    "dt:second-second",
    "variant",
    "array<int>",
    "array<int?>",
    "array<string>",
    "struct<a int>",
    "struct<a int?>",
    "struct<A int>",
    "struct<a int? comment>",
    "map<string,int>",
)
NESTED = (
    "array<long>",
    "array<double>",
    "array<decimal(10,2)>",
    "array<boolean>",
    "array<binary>",
    "array<date>",
    "array<timestamp>",
    "array<timestamp_ntz>",
    "array<string:UTF8_LCASE>",
    "array<variant>",
    "array<calendar_interval>",
    "array<dt:day-day>",
    "array<array<int>>",
    "array<array<int?>?>",
    "array<map<string,int>>",
    "array<struct<a int>>",
    "map<int,string>",
    "map<string,string>",
    "map<string,int?>",
    "map<string,decimal(20,4)>",
    "map<string,array<int>>",
    "map<int,array<string>>",
    "struct<a int,b string>",
    "struct<a array<int>>",
    "struct<a map<string,int>>",
    "struct<a struct<b int>>",
    "struct<a string:UTF8_LCASE>",
    "struct<a variant>",
)
TYPES = GRID + NESTED


class GeneratorError(ValueError):
    """A type name, declared row or corpus form the generator cannot build."""


class Shape(TypedDict):
    """How one type is written: its SQL name, a non-null value, a literal and its edges."""

    sql: str | None
    value: str
    literal: str | None
    edges: tuple[str, ...]
    readable: bool


class Argument(TypedDict):
    """One drawn argument: its type name, its kind and, unless a column, its text."""

    type: str
    kind: str
    text: str


class Declared(TypedDict):
    """One row of the stored list of declared functions."""

    name: str
    kind: str
    counts: list[int]
    lambdas: list[int]


class Call(TypedDict):
    """One whole call: the written name, the declared kind and the arguments."""

    name: str
    kind: str
    arguments: list[Argument]


def _literal(sql: str, literal: str, edges: tuple[str, ...] = ()) -> Shape:
    return Shape(sql=sql, value=literal, literal=literal, edges=edges, readable=True)


def _opaque(sql: str | None, value: str) -> Shape:
    return Shape(sql=sql, value=value, literal=None, edges=(), readable=False)


def _stamps(prefix: str) -> Shape:
    return _literal(
        prefix,
        f"{prefix} '2024-01-31 10:00:00'",
        (f"{prefix} '0001-01-01 00:00:00'", f"{prefix} '9999-12-31 23:59:59.999999'"),
    )


SCALARS: dict[str, Shape] = {
    "void": Shape(sql=None, value="NULL", literal=None, edges=(), readable=True),
    "boolean": _literal("BOOLEAN", "true", ("false",)),
    "byte": _literal("TINYINT", "1Y", ("-128Y", "127Y", "0Y", "-1Y")),
    "short": _literal("SMALLINT", "1S", ("-32768S", "32767S", "0S", "-1S")),
    "int": _literal("INT", "1", ("-2147483648", "2147483647", "0", "-1")),
    "long": _literal(
        "BIGINT", "1L", ("-9223372036854775808L", "9223372036854775807L", "0L", "-1L")
    ),
    "float": _literal("FLOAT", "1.5F", ("0.0F", "-1.0F")),
    "double": _literal("DOUBLE", "1.5D", ("0.0D", "-1.0D")),
    "string": _literal("STRING", "'1'", ("''", "'abc'", "'7\\u0001'")),
    "binary": _literal("BINARY", "X'0102'", ("X''",)),
    "date": _literal("DATE", "DATE '2024-01-31'", ("DATE '0001-01-01'", "DATE '9999-12-31'")),
    "timestamp": _stamps("TIMESTAMP"),
    "timestamp_ntz": _stamps("TIMESTAMP_NTZ"),
    "time": _literal("TIME(6)", "TIME '10:00:00'"),
    "calendar_interval": _opaque("INTERVAL", "CAST('1 day' AS INTERVAL)"),
    "variant": _opaque("VARIANT", "parse_json('1')"),
    "struct<a int? comment>": _opaque(
        None, "CAST(named_struct('a', CAST(NULL AS INT)) AS STRUCT<a: INT COMMENT 'x'>)"
    ),
}


class _Draws:
    def __init__(self, seed: int) -> None:
        self.state = seed & MASK

    def below(self, bound: int) -> int:
        self.state = (self.state + 0x9E3779B97F4A7C15) & MASK
        mixed = ((self.state ^ (self.state >> 30)) * 0xBF58476D1CE4E5B9) & MASK
        mixed = ((mixed ^ (mixed >> 27)) * 0x94D049BB133111EB) & MASK
        return (mixed ^ (mixed >> 31)) % bound

    def pick(self, items: tuple[str, ...] | list[str]) -> str:
        return items[self.below(len(items))]

    def order(self, size: int) -> list[int]:
        out = list(range(size))
        for at in range(size - 1, 0, -1):
            other = self.below(at + 1)
            out[at], out[other] = out[other], out[at]
        return out


Draws = _Draws


def split_top(text: str) -> list[str]:
    """Split a type or call text at the commas outside any bracket."""
    parts: list[str] = []
    depth = 0
    current = ""
    for character in text:
        if character in "(<":
            depth += 1
        elif character in ")>":
            depth -= 1
        if character == "," and depth == 0:
            parts.append(current.strip())
            current = ""
        else:
            current += character
    return [*parts, current.strip()] if current.strip() else parts


def null_of(shape: Shape) -> str:
    """Return the NULL of a type: a typed cast where the type has a SQL name."""
    return "NULL" if shape["sql"] is None else f"CAST(NULL AS {shape['sql']})"


def _member(name: str) -> tuple[Shape, str]:
    nullable = name.endswith("?")
    shape = shape_of(name.removesuffix("?"))
    return shape, null_of(shape) if nullable else shape["value"]


def _decimal(name: str) -> Shape:
    precision, scale = (int(part) for part in name[len("decimal(") : -1].split(","))
    whole = DIGITS[: precision - scale] or "0"
    fraction = DIGITS[precision - scale : precision]
    text = whole + ("." + fraction if scale else "") + "BD"
    return _literal(f"DECIMAL({precision},{scale})", text, ("0BD", "-1BD"))


def _interval(name: str) -> Shape:
    family, fields = name.split(":")
    start, end = fields.split("-")
    if family == "ym":
        body = "1-1" if start != end else "1"
    else:
        count = DAY_TIME.index(end) - DAY_TIME.index(start)
        body = "1" + "".join(
            (" " if DAY_TIME[DAY_TIME.index(start) + at] == "day" else ":") + "01"
            for at in range(count)
        )
    units = start.upper() if start == end else f"{start.upper()} TO {end.upper()}"
    return _literal(f"INTERVAL {units}", f"INTERVAL '{body}' {units}")


def _nested(name: str) -> Shape:
    head, inner = name.split("<", 1)
    parts = split_top(inner[:-1])
    if head == "array":
        member, value = _member(parts[0]) if parts else (SCALARS["void"], "")
        sql = None if member["sql"] is None else f"ARRAY<{member['sql']}>"
        readable = member["readable"]
        return Shape(sql=sql, value=f"array({value})", literal=None, edges=(), readable=readable)
    if head == "map" and len(parts) == 2:
        (key, key_value), (item, item_value) = _member(parts[0]), _member(parts[1])
        known = key["sql"] is not None and item["sql"] is not None
        sql = f"MAP<{key['sql']}, {item['sql']}>" if known else None
        value = f"map({key_value}, {item_value})"
        readable = key["readable"] and item["readable"]
        return Shape(sql=sql, value=value, literal=None, edges=(), readable=readable)
    if head == "struct":
        fields = [
            part.split(" ", 1) if " " in part else [STRUCT_NAMES[at], part]
            for at, part in enumerate(parts)
        ]
        members = [(field, *_member(kind)) for field, kind in fields]
        sqls = [f"{field}: {member['sql']}" for field, member, _ in members]
        known = all(member["sql"] is not None for _, member, _ in members)
        value = ", ".join(f"'{field}', {text}" for field, _, text in members)
        readable = all(member["readable"] for _, member, _ in members)
        sql = f"STRUCT<{', '.join(sqls)}>" if known else None
        return Shape(
            sql=sql, value=f"named_struct({value})", literal=None, edges=(), readable=readable
        )
    raise GeneratorError(f"unknown type {name}")


def shape_of(name: str) -> Shape:
    """Return the shape of a type name from the generator's grammar or a corpus class."""
    if name in SCALARS:
        return SCALARS[name]
    if name == "decimal":
        return _decimal("decimal(10,2)")
    if name.startswith("decimal("):
        return _decimal(name)
    if name.startswith("string:"):
        collation = name.split(":", 1)[1]
        return _opaque(f"STRING COLLATE {collation}", f"'a' COLLATE {collation}")
    if name.startswith(("ym:", "dt:")):
        return _interval(name)
    if "<" in name:
        return _nested(name)
    raise GeneratorError(f"unknown type {name}")


def kinds_of(name: str) -> list[str]:
    """Return the kinds an argument of the type can take, in the fixed kind order."""
    shape = shape_of(name)
    offered = {"column?", "null"}
    if name != "void":
        offered.add("column")
        if shape["readable"]:
            offered.add("foldable")
    if shape["literal"] is not None:
        offered.add("literal")
    return [kind for kind in KINDS if kind in offered]


def text_for(name: str, kind: str, draws: _Draws | None) -> str:
    """Return an argument's written text; a column's text is given when the call is built."""
    shape = shape_of(name)
    if kind == "literal" and shape["literal"] is not None:
        if draws is None or not shape["edges"] or draws.below(2) == 0:
            return shape["literal"]
        return draws.pick(shape["edges"])
    if kind == "null":
        bare = shape["sql"] is None or (draws is not None and draws.below(2) == 0)
        return "NULL" if bare else null_of(shape)
    if kind == "foldable":
        return f"coalesce({shape['value']})"
    return ""


OFFERED = {kind: [name for name in TYPES if kind in kinds_of(name)] for kind in KINDS}


def read_declared(path: Path) -> list[Declared]:
    """Read the stored list of declared functions: name, id, family, kind, counts, lambdas."""
    rows: list[Declared] = []
    for raw in path.read_text(encoding="utf-8").splitlines()[1:]:
        name, _, _, kind, counts, lambdas = raw.split("\t")
        expanded: set[int] = set()
        for token in counts.split(","):
            low = int(token.rstrip("+"))
            expanded.update(range(low, low + 3) if token.endswith("+") else (low,))
        positions = [] if lambdas == "-" else [int(at) for at in lambdas.split(",")]
        rows.append(Declared(name=name, kind=kind, counts=sorted(expanded), lambdas=positions))
    return rows


def _argument(draws: _Draws, row: Declared, count: int, at: int, previous: str) -> Argument:
    if at in row["lambdas"]:
        return Argument(type="lambda", kind="lambda", text=draws.pick(LAMBDAS))
    if row["name"] == "extract" and count == 2 and at == 0:
        return Argument(type="field", kind="field", text=draws.pick(FIELDS))
    kind = draws.pick(KINDS)
    offered = OFFERED[kind]
    name = previous if previous in offered and draws.below(3) == 0 else draws.pick(offered)
    return Argument(type=name, kind=kind, text=text_for(name, kind, draws))


def draw_calls(seed: int, count: int, declared: list[Declared]) -> list[Call]:
    """Draw whole calls; the first draws take every declared name and count once."""
    draws = _Draws(seed)
    pairs = [(row, size) for row in declared for size in row["counts"]]
    order = draws.order(len(pairs))
    calls: list[Call] = []
    for number in range(count):
        row, size = pairs[order[number] if number < len(pairs) else draws.below(len(pairs))]
        arguments: list[Argument] = []
        for at in range(size):
            previous = arguments[-1]["type"] if arguments else ""
            arguments.append(_argument(draws, row, size, at, previous))
        calls.append(Call(name=row["name"], kind=row["kind"], arguments=arguments))
    return calls


def request_for(cell: str, call: Call) -> list[str]:
    """Return one typing request: a view of the call's columns, then the call over it."""
    columns: list[str] = []
    second: list[str] = []
    parts: list[str] = []
    for argument in call["arguments"]:
        if argument["kind"] in ("column", "column?"):
            value = shape_of(argument["type"])["value"]
            parts.append(f"c{len(columns)}")
            columns.append(f"{value} AS c{len(columns)}")
            second.append("NULL" if argument["kind"] == "column?" else value)
        else:
            parts.append(argument["text"])
    view = "SELECT " + ", ".join(columns or ["0 AS c0"])
    if any(argument["kind"] == "column?" for argument in call["arguments"]):
        view += " UNION ALL SELECT " + ", ".join(second)
    fields = [argument["kind"] for argument in call["arguments"]]
    if fields[:1] == ["field"] and len(parts) == 2:
        written = f"{call['name']}({parts[0]} FROM {parts[1]})"
    else:
        written = f"{call['name']}({', '.join(parts)})"
    if call["kind"] == "window":
        written += " OVER (ORDER BY 1)"
    timed = any(argument["type"] == "time" for argument in call["arguments"])
    return [
        line("cell", cell),
        line("kind", "typing"),
        line("entry", "unary"),
        *([line("setting", TIME_KEY, "true")] if timed else []),
        line("setup", f"CREATE TEMPORARY VIEW p AS {view}"),
        line("question", f"SELECT {written} FROM p"),
        "end",
    ]


def _form_argument(name: str, count: int, at: int, text: str) -> Argument:
    if name == "extract" and count == 2 and at == 0:
        return Argument(type="field", kind="field", text=FIELDS[0])
    shape_name, kind, nullable = text.split("|")
    shape = shape_of(shape_name)
    if kind == "lit" and nullable == "null":
        chosen = "null"
    elif kind == "lit" and shape["literal"] is not None:
        chosen = "literal"
    elif kind == "lit" and shape["readable"] and shape_name != "void":
        chosen = "foldable"
    else:
        chosen = "column?" if nullable == "null" or shape_name == "void" else "column"
    return Argument(type=shape_name, kind=chosen, text=text_for(shape_name, chosen, None))


def form_calls(forms: Path, declared: list[Declared]) -> list[Call]:
    """Build one call for each stored corpus form, through the generator's own argument texts."""
    kinds = {row["name"]: row["kind"] for row in declared}
    calls: list[Call] = []
    for raw in forms.read_text(encoding="utf-8").splitlines()[1:]:
        name, _, *texts = raw.split("\t")
        texts = [text for text in texts if text]
        arguments = [_form_argument(name, len(texts), at, text) for at, text in enumerate(texts)]
        calls.append(Call(name=name, kind=kinds.get(name, "scalar"), arguments=arguments))
    return calls


def requests_text(cells: list[tuple[str, Call]]) -> str:
    """Return a requests file holding one request per named call."""
    return "".join(raw + "\n" for cell, call in cells for raw in request_for(cell, call))


def tally(calls: list[Call]) -> dict[str, int]:
    """Count arguments per kind, and calls whose arguments are all literals or NULL."""
    counts = Counter(argument["kind"] for call in calls for argument in call["arguments"])
    counts["calls"] = len(calls)
    counts["all-literal calls"] = sum(
        1
        for call in calls
        if call["arguments"]
        and all(argument["kind"] in LITERAL_KINDS for argument in call["arguments"])
    )
    return dict(counts)
