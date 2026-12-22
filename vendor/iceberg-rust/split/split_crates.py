#!/usr/bin/env python3
from __future__ import annotations

import argparse
import collections
import difflib
import itertools
import re
import subprocess
import sys
import tomllib
from functools import cache
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
REPO = ROOT.parent.parent
CRATES = ROOT / "crates"
CRATES_IN_REPO = "vendor/iceberg-rust/crates"
MOVES = Path(__file__).resolve().parent / "moves.tsv"

IDENT = {
    "error": "repark_iceberg_error",
    "avro": "repark_avro",
    "io": "repark_iceberg_io",
    "format": "repark_iceberg_format",
    "expr": "repark_iceberg_expr",
    "iceberg": "iceberg",
}

ERROR_NAMES = frozenset({"Error", "ErrorKind", "Result", "ensure_data_valid"})
FORMAT_MODULES = frozenset(
    {
        "compression",
        "delete_vector",
        "metadata_columns",
        "puffin",
        "spec",
        "transform",
        "variant",
    }
)
CATALOG_NAMES = frozenset(
    {
        "MetadataLocation",
        "NamespaceIdent",
        "TableCreation",
        "TableIdent",
        "TableRequirement",
        "TableUpdate",
        "ViewCreation",
        "ViewRequirement",
        "ViewUpdate",
        "strip_trailing_slash",
        "write_metadata_dir",
    }
)
ARROW_SCHEMA_NAMES = frozenset(
    {
        "arrow_schema_to_schema",
        "get_arrow_datum",
        "get_parquet_stat_max_as_datum",
        "get_parquet_stat_min_as_datum",
        "schema",
        "schema_to_arrow_schema",
        "type_to_arrow_type",
    }
)
TEST_GATE = 'any(test, feature = "test-support")'

Segments = tuple[str, ...]


def home(segments: Segments) -> tuple[str, Segments]:
    first = segments[0]
    second = segments[1] if len(segments) > 1 else ""
    if first in ERROR_NAMES:
        return "error", segments
    if first == "error" and second:
        return "error", segments[1:]
    if first == "avro" and second:
        return ("avro", segments[1:]) if second in {"name", "ocf"} else ("format", segments)
    if first == "io" and second:
        return ("iceberg", segments) if second == "object_cache" else ("io", segments[1:])
    if first == "expr" and second == "visitors":
        return "expr", segments[1:]
    if first == "expr" and second == "predicate":
        return "format", ("expr", *segments[2:])
    if first in FORMAT_MODULES or first == "expr":
        return "format", segments
    if first == "arrow" and second in ARROW_SCHEMA_NAMES:
        return "format", segments
    if first in CATALOG_NAMES:
        return "format", ("catalog", *segments)
    if first == "catalog" and second in CATALOG_NAMES:
        return "format", segments
    return "iceberg", segments


RAW_STRING = re.compile(r'b?r(#*)"')
CHARACTER = re.compile(r"b?'(?:\\u\{[0-9a-fA-F_]+\}|\\x..|\\.|[^\\'])'")
Span = tuple[str, int, int]


def opaque(source: str) -> list[Span]:
    spans: list[Span] = []
    index = 0
    size = len(source)
    while index < size:
        char = source[index]
        end = 0
        name = "literal"
        starts_word = index == 0 or not (source[index - 1].isalnum() or source[index - 1] == "_")
        if source.startswith("//", index):
            name = "comment"
            end = source.find("\n", index)
            end = size if end < 0 else end
        elif source.startswith("/*", index):
            name = "comment"
            depth = 1
            end = index + 2
            while depth:
                step = re.compile(r"/\*|\*/").search(source, end)
                if step is None:
                    raise ValueError("unterminated comment")
                depth += 1 if step.group(0) == "/*" else -1
                end = step.end()
        elif starts_word and (raw := RAW_STRING.match(source, index)):
            closing = '"' + raw.group(1)
            end = source.index(closing, raw.end()) + len(closing)
        elif char == '"' or (starts_word and source.startswith('b"', index)):
            end = index + (1 if char == '"' else 2)
            while source[end] != '"':
                end += 2 if source[end] == "\\" else 1
            end += 1
        elif (char == "'" or starts_word) and (single := CHARACTER.match(source, index)):
            end = single.end()
        if end:
            spans.append((name, index, end))
            index = end
        else:
            index += 1
    return spans


def mask(source: str) -> str:
    out = list(source)
    for _, start, end in opaque(source):
        for index in range(start, end):
            if out[index] != "\n":
                out[index] = " "
    return "".join(out)


NAME = re.compile(r"(?:r#)?[A-Za-z_][A-Za-z0-9_]*|\*")
USE = re.compile(r"(?m)^([ \t]*)((?:pub(?:\s*\([^)]*\))?\s+)?)use\s+([^;]+);")
CRATE_PATH = re.compile(r"(?<![A-Za-z0-9_$:])crate(?=\s*::)")
ANY_ROOT = re.compile(
    r"(?<![A-Za-z0-9_$:])(crate|"
    + "|".join(IDENT[k] for k in IDENT if k != "iceberg")
    + r")(?=\s*::)"
)

Leaf = tuple[Segments, str | None]


def parse_tree(text: str) -> list[Leaf]:
    leaves: list[Leaf] = []
    position = 0

    def spaces() -> None:
        nonlocal position
        while position < len(text) and text[position].isspace():
            position += 1

    def tree(prefix: Segments) -> None:
        nonlocal position
        spaces()
        if text.startswith("::", position):
            position += 2
            spaces()
        if text[position] == "{":
            position += 1
            spaces()
            while text[position] != "}":
                tree(prefix)
                spaces()
                if text[position] == ",":
                    position += 1
                spaces()
            position += 1
            return
        found = NAME.match(text, position)
        if not found:
            raise ValueError(f"cannot parse use tree: {text!r}")
        position = found.end()
        name = found.group(0)
        spaces()
        if text.startswith("::", position):
            position += 2
            tree((*prefix, name))
            return
        renamed = re.compile(r"as\s+([A-Za-z_][A-Za-z0-9_]*)").match(text, position)
        if renamed:
            position = renamed.end()
        leaves.append(((*prefix, name), renamed.group(1) if renamed else None))

    tree(())
    return leaves


@cache
def renamed_dependencies(layer: str) -> dict[str, str]:
    manifest = CRATES / layer / "Cargo.toml"
    if not manifest.exists():
        return {}
    dependencies = tomllib.loads(manifest.read_text(encoding="utf-8")).get("dependencies", {})
    return {
        name: entry["package"].replace("-", "_")
        for name, entry in dependencies.items()
        if "package" in entry
    }


def relocate(path: Segments, layer: str) -> Segments:
    for name, package in renamed_dependencies(layer).items():
        if path[0] == package:
            return (name, *path[1:])
    if path[0] != "crate" or len(path) == 1:
        return path
    owner, rest = home(path[1:])
    return ("crate" if owner == layer else IDENT[owner], *rest)


def render(leaves: list[Leaf]) -> list[str]:
    groups: dict[Segments, list[str]] = collections.OrderedDict()
    for path, alias in leaves:
        groups.setdefault(path[:-1], []).append(path[-1] + (f" as {alias}" if alias else ""))
    lines = []
    for prefix, names in groups.items():
        inner = names[0] if len(names) == 1 else "{" + ", ".join(names) + "}"
        lines.append("::".join((*prefix, inner)))
    return lines


def rewrite(source: str, layer: str) -> str:
    masked = mask(source)
    edits: list[tuple[int, int, str]] = []
    covered: list[tuple[int, int]] = []
    for match in USE.finditer(masked):
        covered.append((match.start(), match.end()))
        leaves = parse_tree(match.group(3))
        moved = [(relocate(path, layer), alias) for path, alias in leaves]
        if moved == leaves:
            continue
        indent, visibility = match.group(1), match.group(2)
        text = "\n".join(f"{indent}{visibility}use {line};" for line in render(moved))
        edits.append((match.start(), match.end(), text))
    for match in CRATE_PATH.finditer(masked):
        if any(start <= match.start() < end for start, end in covered):
            continue
        end = match.end()
        segments: list[str] = []
        stops: list[int] = []
        while step := SEGMENT.match(masked, end):
            segments.append(step.group(1))
            end = step.end()
            stops.append(end)
        if not segments:
            continue
        path = ("crate", *segments)
        moved_path = relocate(path, layer)
        if moved_path != path:
            edits.append((match.start(), stops[-1], "::".join(moved_path)))
    for start, end, text in sorted(edits, reverse=True):
        source = source[:start] + text + source[end:]
    return source


def read_moves() -> list[tuple[str, str, str]]:
    rows = []
    for line in MOVES.read_text(encoding="utf-8").splitlines():
        layer, old, new = line.split("\t")
        rows.append((layer, old, new))
    return rows


def git(*arguments: str) -> bytes:
    return subprocess.run(["git", *arguments], cwd=REPO, capture_output=True, check=True).stdout


def move(layer: str) -> int:
    rows = [row for row in read_moves() if row[0] == layer]
    for _, old, new in rows:
        target = CRATES / new
        target.parent.mkdir(parents=True, exist_ok=True)
        git("mv", f"{CRATES_IN_REPO}/{old}", f"{CRATES_IN_REPO}/{new}")
        if target.suffix == ".rs":
            source = target.read_text(encoding="utf-8")
            target.write_text(rewrite(source, layer), encoding="utf-8")
    print(f"moved {len(rows)} files to {layer}")
    return 0


TOKEN = re.compile(
    r"(?:r#)?[A-Za-z_][A-Za-z0-9_]*|[0-9][A-Za-z0-9_.]*|::|->|=>|\.\.=|\.\.|&&|\|\||[=!<>+\-*/%^&|]=|<<|>>|\S"
)
SEGMENT = re.compile(r"\s*::\s*((?:r#)?[A-Za-z_][A-Za-z0-9_]*)")
CLOSING = frozenset({")", "]", "}", ">"})
LITERAL = "\N{SECTION SIGN}"
MARK = "\N{PILCROW SIGN}"
MARKED_TOKEN = re.compile(rf"{MARK}[^{MARK}]*{MARK}|{TOKEN.pattern}")
MODULE = re.compile(
    r"((?:#\[[^\]]*\]\s*)*)((?:\bpub(?:\s*\([^)]*\))?\s+)?)\bmod\s+([A-Za-z_][A-Za-z0-9_]*)\s*;"
)
VISIBILITY = re.compile(r"(?<![A-Za-z0-9_])pub(?:\s*\((?:crate|super|self|in [^)]*)\))?(?=\s)")


def canonical_use(path: Segments, layer: str) -> str:
    if path[0] == "crate" and len(path) > 1:
        owner, rest = home(path[1:]) if layer == "iceberg" else (layer, path[1:])
        return "::".join((IDENT[owner], *rest))
    return "::".join((renamed_dependencies(layer).get(path[0], path[0]), *path[1:]))


def canonical_paths(body: str, layer: str) -> str:
    edits = []
    for match in ANY_ROOT.finditer(body):
        end = match.end()
        segments: list[str] = []
        while step := SEGMENT.match(body, end):
            segments.append(step.group(1))
            end = step.end()
        if segments:
            edits.append((match.start(), end, canonical_use((match.group(1), *segments), layer)))
    for start, end, text in reversed(edits):
        body = body[:start] + text + body[end:]
    return body


def marked(match: re.Match[str]) -> str:
    return f" {MARK}{'_'.join(match.group(0).split())}{MARK} "


class Shape:
    def __init__(self, source: str, layer: str) -> None:
        source = source.replace(TEST_GATE, "test")
        spans = opaque(source)
        masked = mask(source)
        self.comments = [source[a:b].strip() for name, a, b in spans if name == "comment"]
        self.literals = [source[a:b] for name, a, b in spans if name == "literal"]
        self.uses: collections.Counter[tuple[str, str | None, bool]] = collections.Counter()
        self.names: dict[tuple[str, str], str] = {}
        body = list(masked)
        for name, start, _ in spans:
            if name == "literal":
                body[start] = LITERAL
        for match in USE.finditer(masked):
            exposure = match.group(2).strip()
            for path, alias in parse_tree(match.group(3)):
                self.uses[(canonical_use(path, layer), alias, bool(exposure))] += 1
                if exposure:
                    self.names[("use", "::".join(path[-2:]))] = exposure
            for index in range(match.start(), match.end()):
                body[index] = " "
        text = canonical_paths("".join(body), layer)
        self.modules = collections.Counter(
            (" ".join(TOKEN.findall(match.group(1))), match.group(3))
            for match in MODULE.finditer(text)
        )
        self.names |= {
            ("mod", match.group(3)): match.group(2).strip() for match in MODULE.finditer(text)
        }
        text = VISIBILITY.sub(marked, MODULE.sub(" ", text))
        self.tokens: list[str] = []
        self.exposure: dict[int, str] = {}
        tokens = MARKED_TOKEN.findall(text)
        for token, following in itertools.pairwise([*tokens, ""]):
            if token.startswith(MARK):
                self.exposure[len(self.tokens)] = token.strip(MARK).replace("_", " ")
            elif not (token == "," and following in CLOSING):
                self.tokens.append(token)
        self._drop_closure_braces()

    def _drop_closure_braces(self) -> None:
        dropped: set[int] = set()
        stack: list[tuple[int, bool]] = []
        for index, token in enumerate(self.tokens):
            if token == "{":
                stack.append((index, index > 0 and self.tokens[index - 1] == "|"))
            elif token == ";" and stack:
                stack[-1] = (stack[-1][0], False)
            elif token == "}" and stack:
                start, closure = stack.pop()
                if closure:
                    dropped |= {start, index}
        kept = [index for index in range(len(self.tokens)) if index not in dropped]
        position = {index: number for number, index in enumerate(kept)}
        self.exposure = {position[index]: value for index, value in self.exposure.items()}
        self.tokens = [self.tokens[index] for index in kept]


CONTAINERS = ("struct", "enum", "union", "trait", "impl")


def container(header: list[str]) -> str:
    for word in CONTAINERS:
        if word not in header:
            continue
        rest = header[header.index(word) + 1 :]
        if word == "impl":
            rest = rest[rest.index("for") + 1 :] if "for" in rest else rest
            depth = 0
            while rest and (rest[0] == "<" or depth):
                depth += {"<": 1, ">": -1}.get(rest[0], 0)
                rest = rest[1:]
        names = [token for token in rest if NAME.fullmatch(token)]
        if names:
            return names[0]
    return ""


def item(tokens: list[str], index: int) -> tuple[str, str]:
    words = tokens[index : index + 8]
    for position, word in enumerate(words):
        if word in {"fn", "struct", "enum", "trait", "type", "const", "static", "mod", "union"}:
            following = words[position + 1]
            if following not in {"fn", "unsafe", "async"}:
                return word, following
        elif word not in {"async", "unsafe", "extern"}:
            return "field", word
    return "item", words[0]


def widened(old: Shape, new: Shape) -> list[tuple[str, str]]:
    found = []
    stack: list[str] = []
    header: list[str] = []
    for index, token in enumerate(new.tokens):
        if new.exposure.get(index) == "pub" and old.exposure.get(index, "") != "pub":
            name, label = item(new.tokens, index)
            owner = next((entry for entry in reversed(stack) if entry), "")
            if new.tokens[index - 1] == "(" and "struct" in header:
                name, label, owner = "field", "0", container(header)
            found.append((name, f"{owner}::{label}" if owner else label))
        if token == "{":
            stack.append(container(header))
            header = []
        elif token == "}":
            if stack:
                stack.pop()
            header = []
        elif token == ";":
            header = []
        else:
            header.append(token)
    found += [
        (name, label)
        for (name, label), exposure in new.names.items()
        if exposure == "pub" and old.names.get((name, label), "") != "pub"
    ]
    return found


def original(old: str, new: str) -> str:
    added = git(
        "log",
        "--no-renames",
        "--diff-filter=A",
        "--format=%H",
        "-n1",
        "--",
        f"{CRATES_IN_REPO}/{new}",
    )
    revision = f"{added.decode().strip()}^" if added.strip() else "HEAD"
    return git("show", f"{revision}:{CRATES_IN_REPO}/{old}").decode("utf-8")


def kinds(old: str, new: str) -> collections.Counter[str]:
    def used_lines(source: str) -> set[int]:
        masked = mask(source)
        lines: set[int] = set()
        for match in USE.finditer(masked):
            first = masked.count("\n", 0, match.start())
            lines.update(range(first, first + masked.count("\n", match.start(), match.end()) + 1))
        return lines

    old_lines, new_lines = old.splitlines(), new.splitlines()
    old_uses, new_uses = used_lines(old), used_lines(new)
    counts: collections.Counter[str] = collections.Counter()
    matcher = difflib.SequenceMatcher(None, old_lines, new_lines, autojunk=False)
    for tag, old_from, old_to, new_from, new_to in matcher.get_opcodes():
        if tag == "equal":
            continue
        for number in range(old_from, old_to):
            if old_lines[number].strip():
                counts["use" if number in old_uses else kind(old_lines[number])] += 1
        for number in range(new_from, new_to):
            if new_lines[number].strip():
                counts["use" if number in new_uses else kind(new_lines[number])] += 1
    return counts


def kind(line: str) -> str:
    if "cfg(test)" in line or TEST_GATE in line:
        return "test gate"
    if ANY_ROOT.search(line):
        return "module path"
    if VISIBILITY.search(line):
        return "visibility"
    return "line wrap"


def compare(verbose: bool) -> int:
    failures = 0
    totals: collections.Counter[str] = collections.Counter()
    public: collections.Counter[str] = collections.Counter()
    identical = changed = 0
    for layer, old, new in read_moves():
        if not (CRATES / new).exists():
            continue
        before = original(old, new)
        after = (CRATES / new).read_text(encoding="utf-8")
        if before == after:
            identical += 1
            continue
        changed += 1
        if not new.endswith(".rs"):
            print(f"document edited: {new}")
            continue
        old_shape, new_shape = Shape(before, "iceberg"), Shape(after, layer)
        problems = [
            name
            for name in ("comments", "literals", "tokens", "uses")
            if getattr(old_shape, name) != getattr(new_shape, name)
        ]
        counts = kinds(before, after)
        totals.update(counts)
        if verbose:
            print(f"{new}: {dict(sorted(counts.items()))}")
        for label, before_modules, after_modules in (
            ("gone", old_shape.modules, new_shape.modules),
            ("new", new_shape.modules, old_shape.modules),
        ):
            for attributes, name in (before_modules - after_modules).elements():
                print(f"module declaration {label}: {new}: {attributes} mod {name}")
        if problems:
            failures += 1
            print(f"DIFFERS {new}: {', '.join(problems)}")
            explain(old_shape, new_shape)
        else:
            public[layer] += len(widened(old_shape, new_shape))
    print(f"{identical} moved files identical, {changed} changed, {failures} with other changes")
    for name, count in sorted(totals.items()):
        print(f"  {name}: {count} changed lines")
    print(f"  items now public: {sum(public.values())} {dict(public)}")
    return 1 if failures else 0


def list_widened() -> int:
    print("| File | Items now public |")
    print("|---|---|")
    for layer, old, new in read_moves():
        if not new.endswith(".rs") or not (CRATES / new).exists():
            continue
        after = (CRATES / new).read_text(encoding="utf-8")
        items = widened(Shape(original(old, new), "iceberg"), Shape(after, layer))
        if items:
            grouped: dict[str, list[str]] = {}
            for name, label in items:
                grouped.setdefault(name, []).append(f"`{label}`")
            text = "; ".join(f"{name}: {', '.join(labels)}" for name, labels in grouped.items())
            print(f"| `crates/{new}` | {text} |")
    return 0


def explain(old: Shape, new: Shape) -> None:
    for name in ("comments", "literals", "tokens"):
        before, after = getattr(old, name), getattr(new, name)
        if before == after:
            continue
        matcher = difflib.SequenceMatcher(None, before, after, autojunk=False)
        for tag, a, b, c, d in matcher.get_opcodes():
            if tag != "equal":
                print(f"    {name}: {before[a:b][:30]} -> {after[c:d][:30]}")
    for leaf in (old.uses - new.uses).elements():
        print(f"    import gone: {leaf}")
    for leaf in (new.uses - old.uses).elements():
        print(f"    import new: {leaf}")


def layer_of(name: str) -> str:
    crate = name.removeprefix(f"{CRATES_IN_REPO}/").split("/")[0]
    return crate if crate in IDENT else "iceberg"


def gather(revision: str) -> dict[str, collections.Counter[str]]:
    listing = git("ls-tree", "-r", "--name-only", revision, "--", CRATES_IN_REPO).decode()
    totals: dict[str, collections.Counter[str]] = {
        name: collections.Counter() for name in ("comments", "literals", "code")
    }
    for name in listing.splitlines():
        if not name.endswith(".rs"):
            continue
        shape = Shape(git("show", f"{revision}:{name}").decode("utf-8"), layer_of(name))
        totals["comments"].update(shape.comments)
        totals["literals"].update(re.sub(r"\\\n\s*", "", text) for text in shape.literals)
        piece: list[str] = []
        for token in [*shape.tokens, ";"]:
            if token not in {";", "{", "}", ","}:
                piece.append(token)
            elif piece:
                totals["code"][" ".join(piece)] += 1
                piece = []
    return totals


def balance(base: str) -> int:
    before, after = gather(base), gather("HEAD")
    for name, old in before.items():
        new = after[name]
        print(f"{name}: {sum(old.values())} before, {sum(new.values())} after")
        for label, difference in (("gone", old - new), ("new", new - old)):
            for text, count in difference.items():
                print(f"  {label} {count}: {text}")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(prog="split_crates.py")
    commands = parser.add_subparsers(dest="command", required=True)
    mover = commands.add_parser("move")
    mover.add_argument("layer", choices=[name for name in IDENT if name != "iceberg"])
    checker = commands.add_parser("check")
    checker.add_argument("--verbose", action="store_true")
    commands.add_parser("widened")
    totals = commands.add_parser("balance")
    totals.add_argument("base")
    arguments = parser.parse_args()
    if arguments.command == "move":
        return move(arguments.layer)
    if arguments.command == "balance":
        return balance(arguments.base)
    if arguments.command == "widened":
        return list_widened()
    return compare(arguments.verbose)


if __name__ == "__main__":
    sys.exit(main())
