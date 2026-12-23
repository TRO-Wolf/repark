#!/usr/bin/env python3
from __future__ import annotations

import argparse
import collections
import os
import re
import subprocess
import sys
from pathlib import Path
from typing import NamedTuple

REGISTER = "UNSAFE.md"
ROOTS = ("crates", "vendor/iceberg-rust/crates")
HEADER = ("File", "Function", "Condition")
TOKEN = re.compile(
    r"""\s*(?:(?P<line>//[^\n]*)
    |(?P<block>/\*)
    |(?P<raw>(?:br|cr|r)(?P<hashes>\#*)")
    |(?P<string>[bc]?"(?:\\.|[^"\\])*")
    |(?P<quote>b?'(?:\\u\{[0-9A-Fa-f]*\}|\\.|[^'\\\n])'|'(?:r\#)?[A-Za-z_][A-Za-z0-9_]*)
    |(?P<ident>(?:r\#)?[A-Za-z_][A-Za-z0-9_]*)
    |(?P<punct>.))""",
    re.VERBOSE | re.DOTALL,
)
MODULE_DECLARATION = re.compile(r"\bmod\s+(?:r#)?\w+\s*;")
OPENING = {"(": ")", "[": "]", "{": "}"}
MODULE_ROOTS = frozenset({"lib.rs", "main.rs", "mod.rs", "build.rs"})
CfgTree = tuple[str, list["CfgTree"]]


class _Token(NamedTuple):
    kind: str
    text: str
    position: int


class _Use(NamedTuple):
    file: str
    function: str
    line: int


class _Row(NamedTuple):
    file: str
    function: str
    condition: str
    line: int


class _Scan(NamedTuple):
    uses: list[_Use]
    test_modules: list[tuple[str, str | None]]
    modules: list[tuple[str, str | None]]
    whole_file_is_test: bool


def _block_comment_end(source: str, start: int) -> int:
    depth = 1
    index = start + 2
    while depth and index < len(source):
        opening = source.find("/*", index)
        closing = source.find("*/", index)
        if closing < 0:
            return len(source)
        if 0 <= opening < closing:
            depth += 1
            index = opening + 2
        else:
            depth -= 1
            index = closing + 2
    return index


def _tokenize(source: str) -> list[_Token]:
    tokens: list[_Token] = []
    index = 0
    while index < len(source):
        match = TOKEN.match(source, index)
        kind = match.lastgroup if match else None
        if match is None or kind is None:
            break
        start, end = match.start(kind), match.end()
        if kind == "block":
            end = _block_comment_end(source, start)
        elif kind == "raw":
            closing = source.find('"' + match.group("hashes"), end)
            end = len(source) if closing < 0 else closing + 1 + len(match.group("hashes"))
        if kind != "line" and kind != "block":
            tokens.append(_Token("string" if kind == "raw" else kind, source[start:end], start))
        index = end
    return tokens


def _punct(token: _Token) -> str:
    return token.text if token.kind == "punct" else ""


def _group_end(tokens: list[_Token], start: int) -> int:
    stack = [OPENING[tokens[start].text]]
    index = start + 1
    while index < len(tokens) and stack:
        text = _punct(tokens[index])
        if text in OPENING:
            stack.append(OPENING[text])
        elif stack and text == stack[-1]:
            stack.pop()
        index += 1
    return index


def _cfg_tree(tokens: list[_Token]) -> CfgTree:
    name = tokens[0].text if tokens else ""
    if len(tokens) < 2 or tokens[1].text != "(":
        return name, []
    branches: list[CfgTree] = []
    index = 2
    while index < len(tokens) - 1:
        start = index
        while index < len(tokens) - 1 and _punct(tokens[index]) != ",":
            index = _group_end(tokens, index) if _punct(tokens[index]) in OPENING else index + 1
        branches.append(_cfg_tree(tokens[start:index]))
        index += 1
    return name, branches


def _requires_test(tree: CfgTree) -> bool:
    name, branches = tree
    if name == "test":
        return not branches
    if name == "all":
        return any(_requires_test(branch) for branch in branches)
    if name == "any":
        return bool(branches) and all(_requires_test(branch) for branch in branches)
    return False


def _attribute(tokens: list[_Token]) -> tuple[bool, str | None]:
    texts = [token.text for token in tokens]
    if texts[:2] == ["cfg", "("]:
        _, predicates = _cfg_tree(tokens)
        return len(predicates) == 1 and _requires_test(predicates[0]), None
    if len(tokens) == 3 and texts[:2] == ["path", "="] and tokens[2].kind == "string":
        return False, texts[2].strip('"')
    return False, None


def _item_end(tokens: list[_Token], start: int) -> int:
    index = start
    while index < len(tokens):
        text = _punct(tokens[index])
        if text in {";", ","}:
            return index + 1
        if text in {"}", ")", "]"}:
            return index
        if text == "{":
            return _group_end(tokens, index)
        index = _group_end(tokens, index) if text in OPENING else index + 1
    return index


def _impl_label(tokens: list[_Token], index: int) -> str:
    words: list[str] = []
    angle = 0
    for token in tokens[index + 1 :]:
        if token.text in {"{", ";", "where"} and angle == 0:
            break
        angle += (token.text == "<") - (token.text == ">")
        if angle == 0 and token.text not in {"<", ">"}:
            words.append(token.text)
    return " ".join(words)


def _unsafe_label(tokens: list[_Token], index: int, functions: list[tuple[str, int]]) -> str:
    following = [token.text for token in tokens[index + 1 : index + 5]]
    if "fn" in following[:3] and following.index("fn") + 1 < len(following):
        return following[following.index("fn") + 1]
    if functions:
        return functions[-1][0]
    return _impl_label(tokens, index)


class _State:
    def __init__(self, file: str, source: str) -> None:
        self.file = file
        self.source = source
        self.uses: list[_Use] = []
        self.test_modules: list[tuple[str, str | None]] = []
        self.modules: list[tuple[str, str | None]] = []
        self.functions: list[tuple[str, int]] = []
        self.pending: str | None = None
        self.depth = 0
        self.nesting = 0
        self.test_next = False
        self.path_next: str | None = None
        self.whole = False


def _line(state: _State, token: _Token) -> int:
    return state.source.count("\n", 0, token.position) + 1


def _module_at(tokens: list[_Token], index: int) -> str | None:
    if tokens[index].text != "mod" or index + 2 >= len(tokens):
        return None
    return tokens[index + 1].text if _punct(tokens[index + 2]) == ";" else None


def _on_attribute(state: _State, tokens: list[_Token], index: int) -> int:
    inner = _punct(tokens[index + 1]) == "!"
    opening = index + 2 if inner else index + 1
    if opening >= len(tokens) or _punct(tokens[opening]) != "[":
        return index + 1
    end = _group_end(tokens, opening)
    body = tokens[opening + 1 : end - 1]
    if body and body[0].text == "unsafe":
        name = body[2].text if len(body) > 2 else ""
        state.uses.append(_Use(state.file, f"#[unsafe({name})]", _line(state, body[0])))
    test, path = _attribute(body)
    if inner and test and state.depth == 0:
        state.whole = True
    elif not inner:
        state.test_next = state.test_next or test
        state.path_next = path or state.path_next
    return end


def _on_token(state: _State, tokens: list[_Token], index: int) -> None:
    token = tokens[index]
    text = _punct(token)
    if token.kind == "ident":
        module = _module_at(tokens, index)
        if module is not None:
            state.modules.append((module, state.path_next))
        if token.text == "fn" and index + 1 < len(tokens) and tokens[index + 1].kind == "ident":
            state.pending = tokens[index + 1].text
        if token.text == "unsafe":
            label = _unsafe_label(tokens, index, state.functions)
            state.uses.append(_Use(state.file, label, _line(state, token)))
        state.path_next = None
    elif text in {"(", "["}:
        state.nesting += 1
    elif text in {")", "]"}:
        state.nesting -= 1
    elif text == "{":
        state.depth += 1
        if state.pending is not None:
            state.functions.append((state.pending, state.depth))
            state.pending = None
    elif text == "}":
        if state.functions and state.functions[-1][1] == state.depth:
            state.functions.pop()
        state.depth -= 1
    elif text == ";" and state.nesting == 0:
        state.pending = None


def _scan(source: str, file: str) -> _Scan:
    tokens = _tokenize(source)
    state = _State(file, source)
    index = 0
    while index < len(tokens):
        if _punct(tokens[index]) == "#" and index + 1 < len(tokens):
            index = _on_attribute(state, tokens, index)
            continue
        if state.test_next:
            module = _module_at(tokens, index)
            if module is not None and state.depth == 0:
                state.test_modules.append((module, state.path_next))
            index = _item_end(tokens, index)
            state.test_next = False
            state.path_next = None
            continue
        _on_token(state, tokens, index)
        index += 1
    return _Scan(state.uses, state.test_modules, state.modules, state.whole)


def _module_file(declaring: Path, name: str, path: str | None) -> Path:
    if path is not None:
        return Path(os.path.normpath(declaring.parent / path))
    owner = declaring.parent
    if declaring.name not in MODULE_ROOTS:
        owner = owner / declaring.stem
    candidate = owner / f"{name}.rs"
    return candidate if candidate.exists() else owner / name / "mod.rs"


def _tracked(repo: Path) -> list[str]:
    listing = subprocess.run(
        ["git", "ls-files", "-z", "--cached", "--others", "--exclude-standard", "--", *ROOTS],
        cwd=repo,
        capture_output=True,
        check=True,
    ).stdout.decode("utf-8")
    return sorted(name for name in listing.split("\0") if name and (repo / name).exists())


def _crate_uses(crate: Path, sources: list[Path]) -> list[_Use]:
    texts = {path: path.read_text(encoding="utf-8") for path in sources}
    if not any("unsafe" in text for text in texts.values()):
        return []
    scans = {
        path: _scan(text, path.as_posix())
        for path, text in texts.items()
        if "unsafe" in text or MODULE_DECLARATION.search(text)
    }
    test_files = {path for path, found in scans.items() if found.whole_file_is_test}
    children: dict[Path, list[Path]] = collections.defaultdict(list)
    for path, found in scans.items():
        for name, module_path in found.test_modules:
            test_files.add(_module_file(path, name, module_path))
        for name, module_path in found.modules:
            children[path].append(_module_file(path, name, module_path))
    queue = list(test_files)
    while queue:
        for child in children.get(queue.pop(), []):
            if child not in test_files:
                test_files.add(child)
                queue.append(child)
    uses: list[_Use] = []
    for path, found in sorted(scans.items()):
        if path not in test_files:
            relative = path.relative_to(crate).as_posix()
            uses.extend(_Use(relative, use.function, use.line) for use in found.uses)
    return uses


def _cell(text: str) -> str:
    return text.strip().removeprefix("`").removesuffix("`").strip()


def _read_register(path: Path) -> tuple[list[_Row], list[str]]:
    rows: list[_Row] = []
    problems: list[str] = []
    header_seen = False
    for number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), start=1):
        if not line.startswith("|"):
            continue
        cells = [cell.strip() for cell in line.strip().strip("|").split("|")]
        if not header_seen:
            if tuple(cells) != HEADER:
                problems.append(
                    f"{REGISTER}:{number}: the table header must be | File | Function | Condition |"
                )
                return rows, problems
            header_seen = True
        elif all(cell and set(cell) <= {"-", ":"} for cell in cells):
            continue
        elif len(cells) != len(HEADER) or not all(cells):
            problems.append(f"{REGISTER}:{number}: a row needs a file, a function and a condition")
        else:
            rows.append(_Row(_cell(cells[0]), _cell(cells[1]), cells[2], number))
    if not header_seen:
        problems.append(f"{REGISTER}: no register table")
    elif not rows and not problems:
        problems.append(f"{REGISTER}: a register without rows; delete it")
    return rows, problems


def _compare(crate: str, uses: list[_Use], rows: list[_Row]) -> list[str]:
    found = collections.Counter((use.file, use.function) for use in uses)
    registered = collections.Counter((row.file, row.function) for row in rows)
    problems: list[str] = []
    for key in sorted(found.keys() | registered.keys()):
        file, function = key
        if found[key] > registered[key]:
            lines = ", ".join(str(use.line) for use in uses if (use.file, use.function) == key)
            problems.append(
                f"{crate}/{file}: {found[key] - registered[key]} unsafe in `{function}` "
                f"(lines {lines}) not registered in {crate}/{REGISTER}"
            )
        elif registered[key] > found[key]:
            lines = ", ".join(str(row.line) for row in rows if (row.file, row.function) == key)
            problems.append(
                f"{crate}/{REGISTER}: {registered[key] - found[key]} row(s) for `{function}` in "
                f"{file} (lines {lines}) point at no unsafe code"
            )
    return problems


def _run(repo: Path) -> int:
    tracked = _tracked(repo)
    crates = sorted({(repo / name).parent for name in tracked if Path(name).name == "Cargo.toml"})
    problems: list[str] = []
    registered: dict[str, int] = {}
    for crate in crates:
        name = crate.relative_to(repo).as_posix()
        owned = [
            repo / path
            for path in tracked
            if path.endswith(".rs")
            and (path.startswith(f"{name}/src/") or path == f"{name}/build.rs")
        ]
        uses = _crate_uses(crate, owned)
        rows: list[_Row] = []
        if (crate / REGISTER).exists():
            rows, register_problems = _read_register(crate / REGISTER)
            problems.extend(f"{name}/{problem}" for problem in register_problems)
            registered[name] = len(rows)
        problems.extend(_compare(name, uses, rows))
    if problems:
        for problem in problems:
            print(f"ERROR: {problem}", file=sys.stderr)
        print(f"unsafe-register: FAIL, {len(problems)} finding(s)", file=sys.stderr)
        return 1
    held = ", ".join(f"{name} {count}" for name, count in sorted(registered.items()))
    print(f"unsafe-register: {len(crates)} crates, unsafe code only where registered: {held}")
    return 0


def _main() -> int:
    parser = argparse.ArgumentParser(prog="check_unsafe_register.py")
    parser.add_argument(
        "--repo", type=Path, default=Path(__file__).resolve().parent.parent, help=argparse.SUPPRESS
    )
    return _run(parser.parse_args().repo.resolve())


if __name__ == "__main__":
    sys.exit(_main())
