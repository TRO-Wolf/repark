from __future__ import annotations

import hashlib
from typing import TypedDict

KINDS = ("verdict", "columns", "rows", "table", "printed", "facts", "binding", "typing")
ENTRIES = {
    "verdict": ("statement", "expression"),
    "printed": ("type", "literal"),
    "typing": ("unary", "binary", "ternary"),
}
CATALOGS = ("iceberg",)
ESCAPES = {"\\": "\\", "t": "\t", "n": "\n", "r": "\r"}
REQUEST_ORDER = ("cell", "kind", "entry", "setting", "catalog", "setup", "question", "read", "end")
REPEATED = ("setting", "setup")
VOLATILE = ("recorded", "digest")


class FormError(ValueError):
    """A request or answer text that does not follow the stored form."""


class Request(TypedDict):
    """One cell request: what a unit asks Spark, and the digest of its block."""

    id: str
    kind: str
    entry: str | None
    settings: list[tuple[str, str]]
    catalog: str | None
    setup: list[str]
    question: str
    read: str | None
    lines: list[str]
    digest: str


def escape(value: str) -> str:
    """Escape one field exactly as repark_error::text::escape does."""
    return (
        value.replace("\\", "\\\\").replace("\t", "\\t").replace("\n", "\\n").replace("\r", "\\r")
    )


def unescape(text: str) -> str:
    """Undo escape, refusing an unknown escape and a raw tab or line break."""
    out: list[str] = []
    pending = False
    for character in text:
        if pending:
            if character not in ESCAPES:
                raise FormError(f"unknown escape \\{character} in {text!r}")
            out.append(ESCAPES[character])
            pending = False
        elif character == "\\":
            pending = True
        elif character in "\t\n\r":
            raise FormError(f"raw control character in field {text!r}")
        else:
            out.append(character)
    if pending:
        raise FormError(f"escape at the end of field {text!r}")
    return "".join(out)


def line(key: str, *fields: str) -> str:
    """Return one stored line: the key, then each field escaped, separated by tabs."""
    return "\t".join([key, *(escape(field) for field in fields)])


def fields_of(raw: str) -> list[str]:
    """Return a stored line's key and its unescaped fields."""
    return [unescape(part) for part in raw.split("\t")]


def digest(lines: list[str]) -> str:
    """Return the SHA-256 of lines, each ended by a line feed, as lowercase hex."""
    return hashlib.sha256("".join(raw + "\n" for raw in lines).encode("utf-8")).hexdigest()


def blocks(text: str) -> list[list[str]]:
    """Split a stored file into cell blocks, each from its cell line to its end line."""
    if text and not text.endswith("\n"):
        raise FormError("a stored file ends with a line feed")
    out: list[list[str]] = []
    current: list[str] | None = None
    for number, raw in enumerate(text.split("\n")[:-1], start=1):
        key = raw.split("\t", 1)[0]
        if current is None:
            if key != "cell":
                raise FormError(f"line {number}: expected a cell line, found {raw!r}")
            current = [raw]
            continue
        current.append(raw)
        if key == "end":
            if raw != "end":
                raise FormError(f"line {number}: end takes no field")
            out.append(current)
            current = None
    if current is not None:
        raise FormError(f"cell {current[0]!r} has no end line")
    return out


def _single(cell: str, key: str, values: list[list[str]], count: int) -> list[str]:
    if len(values) != 1 or len(values[0]) != count:
        raise FormError(f"cell {cell}: {key} needs exactly one line of {count} fields")
    return values[0]


def _grouped(block: list[str], order: tuple[str, ...]) -> dict[str, list[list[str]]]:
    cell = fields_of(block[0])
    if len(cell) != 2 or not cell[1]:
        raise FormError(f"bad cell line {block[0]!r}")
    seen: dict[str, list[list[str]]] = {}
    position = 0
    for raw in block[1:-1]:
        parts = fields_of(raw)
        key = parts[0]
        if key not in order:
            raise FormError(f"cell {cell[1]}: unknown key {key!r}")
        at = order.index(key)
        if at < position or (at == position and key in seen and key not in REPEATED):
            raise FormError(f"cell {cell[1]}: key {key!r} out of order")
        position = at
        seen.setdefault(key, []).append(parts[1:])
    return seen


def parse_request(block: list[str]) -> Request:
    """Read one request block, checking its keys, its kind and the fields its kind needs."""
    cell = fields_of(block[0])[1]
    seen = _grouped(block, REQUEST_ORDER)
    kind = _single(cell, "kind", seen.get("kind", []), 1)[0]
    if kind not in KINDS:
        raise FormError(f"cell {cell}: unknown kind {kind!r}")
    entry = _single(cell, "entry", seen["entry"], 1)[0] if "entry" in seen else None
    if entry not in ENTRIES.get(kind, (None,)):
        raise FormError(f"cell {cell}: kind {kind} does not take entry {entry!r}")
    read = _single(cell, "read", seen["read"], 1)[0] if "read" in seen else None
    if (kind == "table") != (read is not None):
        raise FormError(
            f"cell {cell}: a table cell, and only a table cell, names the table to read"
        )
    catalog = _single(cell, "catalog", seen["catalog"], 1)[0] if "catalog" in seen else None
    if catalog is not None and catalog not in CATALOGS:
        raise FormError(f"cell {cell}: unknown catalog {catalog!r}")
    settings = [(pair[0], pair[1]) for pair in seen.get("setting", []) if len(pair) == 2]
    if len(settings) != len(seen.get("setting", [])):
        raise FormError(f"cell {cell}: a setting line holds a key and a value")
    if len({key for key, _ in settings}) != len(settings):
        raise FormError(f"cell {cell}: a setting is given twice")
    setup = [_single(cell, "setup", [parts], 1)[0] for parts in seen.get("setup", [])]
    return Request(
        id=cell,
        kind=kind,
        entry=entry,
        settings=settings,
        catalog=catalog,
        setup=setup,
        question=_single(cell, "question", seen.get("question", []), 1)[0],
        read=read,
        lines=block,
        digest=digest(block),
    )


def parse_requests(text: str) -> list[Request]:
    """Read a requests file, refusing a duplicate id."""
    requests = [parse_request(block) for block in blocks(text)]
    ids = [request["id"] for request in requests]
    duplicates = sorted({cell for cell in ids if ids.count(cell) > 1})
    if duplicates:
        raise FormError(f"duplicate cell ids: {', '.join(duplicates)}")
    return requests


def request_lines(request: Request) -> list[str]:
    """Return the request's own facts as the answer repeats them."""
    lines = [line("kind", request["kind"])]
    if request["entry"] is not None:
        lines.append(line("entry", request["entry"]))
    lines.extend(line("setup", statement) for statement in request["setup"])
    lines.append(line("question", request["question"]))
    if request["read"] is not None:
        lines.append(line("read", request["read"]))
    return lines


def seal(head: list[str], body: list[str]) -> list[str]:
    """Close an answer: append its digest over every line so far, then its end line."""
    lines = head + body
    return [*lines, line("digest", digest(lines)), "end"]


def check_answer(block: list[str]) -> str:
    """Return an answer block's id after checking its digest, which must be present and right."""
    cell = fields_of(block[0])[1] if len(fields_of(block[0])) == 2 else block[0]
    if len(block) < 3 or not block[-2].startswith("digest\t"):
        raise FormError(f"cell {cell}: the answer has no digest line")
    stored = fields_of(block[-2])[1]
    computed = digest(block[:-2])
    if stored != computed:
        raise FormError(f"cell {cell}: digest {stored} does not match the content ({computed})")
    return cell


def answer_request_digest(block: list[str]) -> str:
    """Return the request digest an answer block was recorded for."""
    parts = fields_of(block[1]) if len(block) > 1 else []
    if len(parts) != 2 or parts[0] != "request":
        raise FormError(f"answer {block[0]!r}: its second line names the request digest")
    return parts[1]


def stable_lines(block: list[str]) -> list[str]:
    """Return an answer block without the lines that change on every recording."""
    return [raw for raw in block if raw.split("\t", 1)[0] not in VOLATILE]
