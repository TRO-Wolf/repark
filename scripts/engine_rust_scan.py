#!/usr/bin/env python3
from __future__ import annotations

import re
from pathlib import Path
from typing import NamedTuple

import check_crate_dag

REPO_ROOT = Path(__file__).resolve().parent.parent

RAW_STRING = re.compile(r'(?<![A-Za-z0-9_])(?:b|c)?r(#*)"')
CHAR_LITERAL = re.compile(
    r"(?<![A-Za-z0-9_])b?'(?:[^'\\\n]|\\(?:[nrt\\0'\"]|x[0-9A-Fa-f]{2}|u\{[0-9A-Fa-f_]{1,8}\}))'"
)
CFG_TEST = re.compile(r"#\s*\[\s*cfg\s*\(\s*test\s*\)\s*\]")
INNER_CFG_TEST = re.compile(r"#\s*!\s*\[\s*cfg\s*\(\s*test\s*\)\s*\]")
ATTRIBUTE_START = re.compile(r"#\s*!?\s*\[")
TEST_MOD_DECLARATION = re.compile(
    r"#\s*\[\s*cfg\s*\(\s*test\s*\)\s*\](?:\s*#\s*\[[^\]]*\])*\s*"
    r"(?:pub(?:\s*\([^)]*\))?\s+)?mod\s+([A-Za-z_][A-Za-z0-9_]*)\s*;"
)
PATH_ATTRIBUTE = re.compile(r'#\s*\[\s*path\s*=\s*"([^"]+)"\s*\]')
OPENERS = "([{"
CLOSERS = ")]}"


class Finding(NamedTuple):
    """One rule broken at one place in an engine crate."""

    path: str
    line: int
    rule: str
    detail: str


def engine_crates(root: Path) -> dict[str, Path]:
    """Return each engine crate's directory, from the crate-graph gate's ring map."""
    return {name: root / "crates" / name for name in check_crate_dag.engine_packages()}


def _blank(characters: list[str], start: int, end: int) -> None:
    for index in range(start, end):
        if characters[index] != "\n":
            characters[index] = " "


def _block_comment_end(text: str, start: int) -> int:
    depth = 1
    index = start + 2
    while index < len(text) and depth:
        if text.startswith("/*", index):
            depth += 1
            index += 2
        elif text.startswith("*/", index):
            depth -= 1
            index += 2
        else:
            index += 1
    return index


def _string_end(text: str, quote: int) -> int:
    index = quote + 1
    while index < len(text):
        if text[index] == "\\":
            index += 2
        elif text[index] == '"':
            return index + 1
        else:
            index += 1
    return len(text)


def blank_literals_and_comments(text: str) -> str:
    """Return the text with every comment and literal blanked; offsets and newlines are kept."""
    characters = list(text)
    index = 0
    while index < len(text):
        raw = RAW_STRING.match(text, index)
        char = CHAR_LITERAL.match(text, index)
        if text.startswith("//", index):
            end = text.find("\n", index)
            end = len(text) if end < 0 else end
        elif text.startswith("/*", index):
            end = _block_comment_end(text, index)
        elif raw is not None:
            closing = text.find('"' + raw.group(1), raw.end())
            end = len(text) if closing < 0 else closing + 1 + len(raw.group(1))
        elif text[index] == '"':
            end = _string_end(text, index)
        elif char is not None:
            end = char.end()
        else:
            index += 1
            continue
        _blank(characters, index, end)
        index = end
    return "".join(characters)


def bracket_end(text: str, start: int) -> int:
    """Return the offset just past the bracket that closes the one at `start`."""
    depth = 0
    for index in range(start, len(text)):
        if text[index] in OPENERS:
            depth += 1
        elif text[index] in CLOSERS:
            depth -= 1
            if depth == 0:
                return index + 1
    return len(text)


def item_end(code: str, start: int) -> int:
    """Return where the item that starts at `start` ends: its `;` or its closing brace."""
    index = start
    while True:
        while index < len(code) and code[index].isspace():
            index += 1
        attribute = ATTRIBUTE_START.match(code, index)
        if attribute is None:
            break
        index = bracket_end(code, attribute.end() - 1)
    depth = 0
    while index < len(code):
        character = code[index]
        if character in OPENERS:
            depth += 1
        elif character in CLOSERS:
            depth -= 1
            if depth == 0 and character == "}":
                return index + 1
        elif character == ";" and depth == 0:
            return index + 1
        index += 1
    return len(code)


def _at_file_level(code: str, offset: int) -> bool:
    depth = 0
    for character in code[:offset]:
        if character in OPENERS:
            depth += 1
        elif character in CLOSERS:
            depth -= 1
    return depth == 0


def test_spans(code: str) -> list[tuple[int, int]]:
    """Return the spans of every `#[cfg(test)]` item in blanked code; `#![cfg(test)]` spans all."""
    if any(_at_file_level(code, match.start()) for match in INNER_CFG_TEST.finditer(code)):
        return [(0, len(code))]
    return [(match.start(), item_end(code, match.end())) for match in CFG_TEST.finditer(code)]


def _module_directory(source: Path) -> Path:
    if source.name in ("lib.rs", "main.rs", "mod.rs"):
        return source.parent
    return source.parent / source.stem


def _declared_test_modules(source: Path, text: str, code: str) -> list[Path]:
    found: list[Path] = []
    for start, end in test_spans(code):
        declaration = TEST_MOD_DECLARATION.match(code, start, end)
        if declaration is None:
            continue
        path = PATH_ATTRIBUTE.search(text, start, end)
        if path is not None:
            found.append(source.parent / path.group(1))
            continue
        directory = _module_directory(source) / declaration.group(1)
        found.extend([directory.with_suffix(".rs"), directory / "mod.rs"])
    return found


def test_files(sources: list[Path]) -> set[Path]:
    """Return the files that are test modules: declared under `#[cfg(test)]`, and their children."""
    roots: set[Path] = set()
    for source in sources:
        text = source.read_text(encoding="utf-8")
        for module in _declared_test_modules(source, text, blank_literals_and_comments(text)):
            if module.is_file():
                roots.add(module.resolve())
    directories = {_module_directory(path) for path in roots}
    return roots | {
        source.resolve()
        for source in sources
        if any(source.resolve().is_relative_to(directory.resolve()) for directory in directories)
    }


def rust_files(directory: Path) -> list[Path]:
    """Return every `.rs` file under a directory, sorted; none when it does not exist."""
    return sorted(directory.rglob("*.rs")) if directory.is_dir() else []


def without_test_items(text: str) -> str:
    """Return the original text with every `#[cfg(test)]` item blanked; literals are kept."""
    kept = list(text)
    for start, end in test_spans(blank_literals_and_comments(text)):
        _blank(kept, start, end)
    return "".join(kept)


def product_code(text: str) -> str:
    """Return blanked code with every `#[cfg(test)]` item blanked as well."""
    code = list(blank_literals_and_comments(text))
    for start, end in test_spans("".join(code)):
        _blank(code, start, end)
    return "".join(code)


def product_sources(crate: Path) -> list[tuple[Path, str, str]]:
    """Return (path, text, product code) for every product source under the crate's `src/`."""
    sources = rust_files(crate / "src")
    tests = test_files(sources)
    result: list[tuple[Path, str, str]] = []
    for source in sources:
        if source.resolve() in tests:
            continue
        text = source.read_text(encoding="utf-8")
        result.append((source, text, product_code(text)))
    return result


def line_of(text: str, offset: int) -> int:
    """Return the one-based line number of an offset."""
    return text.count("\n", 0, offset) + 1


def relative(root: Path, path: Path) -> str:
    """Return a path relative to the repository root, in posix form."""
    return path.resolve().relative_to(root.resolve()).as_posix()
