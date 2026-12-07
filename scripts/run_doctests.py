#!/usr/bin/env python3
from __future__ import annotations

import re
import subprocess
import sys
from collections.abc import Iterator, Sequence
from pathlib import Path
from typing import NamedTuple

import check_crate_dag

REPO_ROOT = Path(__file__).resolve().parent.parent
DOCTEST_COMMAND: tuple[str, ...] = (
    "cargo",
    "test",
    "--locked",
    "--workspace",
    *check_crate_dag.engine_exclude_arguments(),
    "--doc",
)

DOC_LINE = re.compile(r"^\s*//([/!])(?!/)(.*)$")
DOC_ATTRIBUTE = re.compile(r"#!?\[[^\]]*\bdoc\s*=")
BLOCK_DOC = re.compile(r"/\*[*!](?![*/])")
FENCE_OPEN = re.compile(r"^ {0,3}(`{3,}|~{3,})(.*)$")
RUST_TAGS = frozenset(
    {"", "rust", "ignore", "should_panic", "no_run", "compile_fail", "test_harness"}
)
RUST_TAG_FORMS = re.compile(r"edition\d{4}|ignore-\S+|E\d{4}|standalone(_crate)?")


class _DocTest(NamedTuple):
    path: str
    line: int
    reason: str


def _is_rust_fence(info: str) -> bool:
    tokens = [token for token in re.split(r"[\s,]+", info.strip().strip("{}")) if token]
    if not tokens or "rust" in tokens:
        return True
    return all(token in RUST_TAGS or RUST_TAG_FORMS.fullmatch(token) for token in tokens)


def _indent(text: str) -> int:
    return len(text) - len(text.lstrip(" "))


def _doc_blocks(lines: Sequence[str]) -> Iterator[tuple[int, list[str]]]:
    start = 0
    kind = ""
    block: list[str] = []
    for number, line in enumerate(lines, start=1):
        match = DOC_LINE.match(line)
        if match and match.group(1) == kind and block:
            block.append(match.group(2).expandtabs(4))
            continue
        if block:
            yield start, block
        block = [match.group(2).expandtabs(4)] if match else []
        kind = match.group(1) if match else ""
        start = number
    if block:
        yield start, block


def _block_doctest(block: Sequence[str]) -> tuple[int, str] | None:
    margin = min((_indent(text) for text in block if text.strip()), default=0)
    fence = ""
    blank_before = True
    for offset, raw in enumerate(block):
        text = raw[margin:]
        opener = FENCE_OPEN.match(text)
        if fence:
            if opener and opener.group(1)[0] == fence[0] and len(opener.group(1)) >= len(fence):
                fence = ""
                blank_before = True
            continue
        if opener:
            if _is_rust_fence(opener.group(2)):
                return offset, f"a Rust code fence {text.strip()!r}"
            fence = opener.group(1)
            continue
        if text.strip() and blank_before and _indent(text) >= 4:
            return offset, "an indented code block"
        blank_before = not text.strip()
    return None


def _in_code(pattern: re.Pattern[str], line: str) -> bool:
    for match in pattern.finditer(line):
        before = re.sub(r"\\.", "", line[: match.start()])
        if before.count('"') % 2 == 0:
            return True
    return False


def _file_doctest(root: Path, path: Path) -> _DocTest | None:
    relative = path.relative_to(root).as_posix()
    text = path.read_text(encoding="utf-8", errors="surrogateescape")
    lines = text.splitlines()
    if DOC_ATTRIBUTE.search(text) or BLOCK_DOC.search(text):
        for number, line in enumerate(lines, start=1):
            if _in_code(DOC_ATTRIBUTE, line):
                return _DocTest(relative, number, "a #[doc = ...] attribute")
            if _in_code(BLOCK_DOC, line):
                return _DocTest(relative, number, "a /** or /*! block doc comment")
    if "///" not in text and "//!" not in text:
        return None
    for start, block in _doc_blocks(lines):
        found = _block_doctest(block)
        if found is not None:
            offset, reason = found
            return _DocTest(relative, start + offset, reason)
    return None


def _find_doctest(root: Path) -> tuple[_DocTest | None, int]:
    engine = [root / "crates" / name for name in check_crate_dag.engine_packages()]
    sources = [
        path
        for path in sorted((root / "crates").rglob("*.rs"))
        if not any(path.is_relative_to(directory) for directory in engine)
    ]
    for path in sources:
        found = _file_doctest(root, path)
        if found is not None:
            return found, len(sources)
    return None, len(sources)


def _main(root: Path) -> int:
    found, scanned = _find_doctest(root)
    if found is None:
        print(
            f"doctests: no doctest in {scanned} Rust files under crates/; cargo test --doc skipped"
        )
        return 0
    command = " ".join(DOCTEST_COMMAND)
    print(
        f"doctests: {found.path}:{found.line} holds {found.reason}; running {command}", flush=True
    )
    return subprocess.run(DOCTEST_COMMAND, cwd=root, check=False).returncode


if __name__ == "__main__":
    sys.exit(_main(REPO_ROOT))
