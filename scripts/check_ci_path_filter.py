#!/usr/bin/env python3
from __future__ import annotations

import ast
import posixpath
import re
import subprocess
import sys
import tomllib
from collections.abc import Iterable, Mapping, Sequence
from pathlib import Path
from typing import NamedTuple

import check_crate_dag
import ci_path_filter
import crate_metadata

OLD_ROWS: tuple[str, ...] = ("rust", "python_wheel")

REPO_ROOT = Path(__file__).resolve().parent.parent

LITERAL = re.compile(r'r(#*)"(.*?)"\1|"((?:[^"\\\n]|\\.)*)"', re.DOTALL)
TOKEN = re.compile(r"[A-Za-z0-9_.\-/]+")
CLIMB = re.compile(
    r"CARGO_MANIFEST_DIR[\s\S]*?(\.parent\(\)|\"/?\.\./)" r"|include_(str|bytes)!\(\"\.\./"
)
PROSE = re.compile(r"\s")
SPAWN = "Command::new"
BOUND = re.compile(r"(?:const|static)\s+([A-Z_][A-Z0-9_]*)\s*:\s*&(?:'static\s+)?str\s*=\s*\Z")
USES = re.compile(r"\buse\s[^;]*;")

WORKFLOWS: tuple[str, ...] = (".github/workflows/ci.yml", ".github/workflows/smoke.yml")
GATE = re.compile(r"needs\.changes\.outputs\.(\w+) == 'true'")
NEEDS = re.compile(r"[\w-]+")
LOCAL_USES = re.compile(r"uses:\s*\./([^\s'\"]+)")
INVOKED = re.compile(r"(?:^|[\s;&|(])(?:make|\$\(MAKE\))\s([^\n;&|]*)")
VARIABLE = re.compile(r"\$\(([A-Z_][A-Z0-9_]*)[):]")
EXPANDED = re.compile(r"\$\(?[A-Za-z_][A-Za-z0-9_]*\)?/")
ASSIGNED = re.compile(r"([A-Z_][A-Z0-9_]*)\s*(?::=|\?=|\+=|=)\s*(.*)")
RULE = re.compile(r"([A-Za-z0-9_.-]+(?:\s+[A-Za-z0-9_.-]+)*)\s*:(?!=)\s*(.*)")
UNFOLLOWED: frozenset[str] = frozenset(
    {"scripts/ci_path_filter.py", "scripts/check_ci_path_filter.py", "scripts/ci_rust_cache.py"}
)
COVERED_BY: Mapping[str, frozenset[str]] = {"rust_reads": frozenset({"rust"})}

NARROWED: Mapping[tuple[str, str], str] = {
    (
        "crates/repark-spark/tests/unit/v3_lineage.rs",
        "task/ledgers",
    ): "task/ledgers/**/*v3-4-serve-lineage-columns-ledger.md",
}


class RustRead(NamedTuple):
    """A path outside crates/ that a Rust source names, with the place that names it."""

    source: str
    line: int
    token: str
    target: str
    is_directory: bool
    mention: bool = False


def _tracked_files(root: Path) -> list[str]:
    listing = subprocess.run(
        ["git", "ls-files", "-z"], cwd=root, capture_output=True, check=True
    ).stdout.decode("utf-8", errors="surrogateescape")
    return [path for path in listing.split("\0") if path]


def _directories(files: Iterable[str]) -> set[str]:
    found: set[str] = set()
    for path in files:
        parent = posixpath.dirname(path)
        while parent and parent not in found:
            found.add(parent)
            parent = posixpath.dirname(parent)
    return found


def _resolve(token: str, source: str, files: set[str], directories: set[str]) -> str | None:
    crate = "/".join(source.split("/")[:2])
    for base in ("", posixpath.dirname(source), crate, "crates"):
        target = posixpath.normpath(posixpath.join(base, token.lstrip("/")))
        if target.startswith("..") or target == ".":
            continue
        if target in files or target in directories:
            return target
    return None


def _interpolated_only(name: str, root: Path, sources: Sequence[str]) -> bool:
    word = re.compile(rf"\b{re.escape(name)}\b")
    for source in sources:
        text = (root / source).read_text(encoding="utf-8")
        if not word.search(text):
            continue
        literals = [
            (match.start(), match.end(), match.group(0)) for match in LITERAL.finditer(text)
        ]
        imports = [(match.start(), match.end()) for match in USES.finditer(text)]
        definitions = {
            match.start(1)
            for match in re.finditer(rf"(?:const|static)\s+({re.escape(name)})\s*:", text)
        }
        for found in word.finditer(text):
            at = found.start()
            inside = next((body for start, end, body in literals if start <= at < end), None)
            if inside is not None:
                if not PROSE.search(inside) or not re.search(rf"\{{{name}[}}:]", inside):
                    return False
                continue
            if at in definitions or any(start <= at < end for start, end in imports):
                continue
            return False
    return True


def rust_reads(root: Path, files: Sequence[str]) -> tuple[list[RustRead], list[str]]:
    """Return every out-of-crate path a Rust file names, and the crate escapes naming none."""
    tracked = set(files)
    directories = _directories(files)
    sources = sorted(path for path in files if path.startswith("crates/") and path.endswith(".rs"))
    bound_names: dict[str, bool] = {}
    reads: list[RustRead] = []
    opaque: list[str] = []
    for source in sources:
        text = (root / source).read_text(encoding="utf-8")
        spawns = SPAWN in text
        resolved_any = False
        for match in LITERAL.finditer(text):
            body = match.group(2) if match.group(2) is not None else match.group(3)
            line = text.count("\n", 0, match.start()) + 1
            for token in TOKEN.findall(body):
                if "/" not in token:
                    continue
                target = _resolve(token, source, tracked, directories)
                if target is None:
                    continue
                resolved_any = True
                if target == "crates" or target.startswith("crates/"):
                    continue
                mention = not spawns and bool(PROSE.search(body))
                bound = BOUND.search(text[: match.start()])
                if not spawns and not mention and bound is not None and body == token:
                    name = bound.group(1)
                    if name not in bound_names:
                        bound_names[name] = _interpolated_only(name, root, sources)
                    mention = bound_names[name]
                reads.append(RustRead(source, line, token, target, target in directories, mention))
        if CLIMB.search(text) and not resolved_any:
            opaque.append(source)
    return reads, opaque


def _required_paths(read: RustRead, files: Sequence[str]) -> list[str]:
    narrowed = NARROWED.get((read.source, read.target))
    if narrowed is not None:
        return [path for path in files if ci_path_filter.matches_any(path, (narrowed,))]
    if not read.is_directory:
        return [read.target]
    return [path for path in files if path.startswith(f"{read.target}/")]


def _jobs_for(source: str) -> frozenset[str]:
    engine = {f"crates/{name}" for name in check_crate_dag.engine_packages()}
    if "/".join(source.split("/")[:2]) in engine:
        return frozenset({"engine"})
    return frozenset({"rust", "rust_reads"})


def findings(root: Path) -> tuple[list[str], int]:
    """Return one finding per Rust-read path the classifier would let its crate's job skip."""
    files = _tracked_files(root)
    reads, opaque = rust_reads(root, files)
    problems = [
        f"{source}: climbs out of its crate but names no path this guard can resolve"
        for source in opaque
    ]
    covered: set[str] = set()
    for read in reads:
        if read.mention:
            continue
        required = _required_paths(read, files)
        if not required:
            problems.append(f"{read.source}:{read.line}: {read.token!r} narrows to no file")
        jobs = _jobs_for(read.source)
        for path in required:
            if jobs & ci_path_filter.outputs_for_path(path):
                covered.add(path)
                continue
            job = "/".join(sorted(jobs))
            problems.append(
                f"{read.source}:{read.line}: names {read.token!r}; a change to {path} "
                f"would skip the {job} job (scripts/ci_path_filter.py JOBS)"
            )
    return problems, len(covered)


class Makefile(NamedTuple):
    """The rules and variables of the Makefile, as the workflow-read guard follows them."""

    rules: Mapping[str, tuple[tuple[str, ...], str]]
    variables: Mapping[str, str]


def _logical_lines(text: str) -> list[str]:
    return text.replace("\\\n", " ").split("\n")


def parse_makefile(text: str) -> Makefile:
    """Return each rule's prerequisites and recipe, and each variable's value."""
    rules: dict[str, tuple[tuple[str, ...], str]] = {}
    variables: dict[str, str] = {}
    lines = _logical_lines(text)
    for index, line in enumerate(lines):
        if not line or line[0] in "\t#.":
            continue
        assigned = ASSIGNED.fullmatch(line)
        if assigned:
            variables[assigned.group(1)] = assigned.group(2)
            continue
        rule = RULE.fullmatch(line)
        if not rule:
            continue
        recipe = []
        for body in lines[index + 1 :]:
            if not body.startswith("\t"):
                break
            if not body.lstrip().startswith("#"):
                recipe.append(body)
        prerequisites = tuple(rule.group(2).split("##")[0].replace("|", " ").split())
        for target in rule.group(1).split():
            rules[target] = (prerequisites, "\n".join(recipe))
    return Makefile(rules, variables)


def _code_lines(text: str) -> str:
    return "\n".join(line for line in text.split("\n") if not line.lstrip().startswith("#"))


def _job_blocks(text: str) -> dict[str, str]:
    blocks: dict[str, list[str]] = {}
    inside = False
    current = None
    for line in text.split("\n"):
        if not line.startswith(" ") and line.strip():
            inside = line.rstrip() == "jobs:"
            current = None
            continue
        if (
            inside
            and line.startswith("  ")
            and not line.startswith("   ")
            and line.rstrip()[-1:] == ":"
        ):
            current = line.strip()[:-1]
            blocks[current] = []
        elif inside and current is not None:
            blocks[current].append(line)
    return {name: _code_lines("\n".join(lines)) for name, lines in blocks.items()}


def _job_field(block: str, field: str) -> str:
    match = re.search(rf"^    {field}:(.*)$", block, re.MULTILINE)
    return match.group(1).strip() if match else ""


def _gate(
    name: str, blocks: Mapping[str, str], gates: dict[str, frozenset[str] | None]
) -> frozenset[str] | None:
    if name not in gates:
        gates[name] = None
        condition = _job_field(blocks.get(name, ""), "if")
        own = frozenset(GATE.findall(condition))
        if own:
            gates[name] = own
        elif name in blocks and "always()" not in condition:
            needs = NEEDS.findall(_job_field(blocks[name], "needs"))
            inherited = [_gate(need, blocks, gates) for need in needs if need in blocks]
            found = [outputs for outputs in inherited if outputs]
            gates[name] = frozenset().union(*found) if found else None
    return gates[name]


def _gated_jobs(text: str) -> dict[str, tuple[frozenset[str], str]]:
    blocks = _job_blocks(text)
    gates: dict[str, frozenset[str] | None] = {}
    jobs: dict[str, tuple[frozenset[str], str]] = {}
    for name, block in blocks.items():
        outputs = _gate(name, blocks, gates)
        if outputs:
            jobs[name] = (outputs, block)
    return jobs


def _installed(directory: str, root: Path, files: set[str]) -> set[str]:
    project = f"{directory}/pyproject.toml"
    under = {path for path in files if path.startswith(f"{directory}/")}
    if project not in files:
        return under
    with (root / project).open("rb") as handle:
        wheel = tomllib.load(handle).get("tool", {}).get("hatch", {}).get("build", {})
    packages = wheel.get("targets", {}).get("wheel", {}).get("packages")
    if not packages:
        return under
    prefixes = tuple(f"{directory}/{package.strip('/')}/" for package in packages)
    return {project} | {path for path in under if path.startswith(prefixes)}


def _named(text: str, root: Path, files: set[str], directories: set[str]) -> set[str]:
    found: set[str] = set()
    for token in TOKEN.findall(EXPANDED.sub("", text)):
        if "/" not in token and "." not in token:
            continue
        token = token.removeprefix("./").rstrip("/.")
        if token in files:
            found.add(token)
        elif token in directories:
            found |= _installed(token, root, files)
    return found


def _division(node: ast.BinOp) -> list[ast.expr]:
    operands: list[ast.expr] = []
    left: ast.expr = node
    while isinstance(left, ast.BinOp) and isinstance(left.op, ast.Div):
        operands.insert(0, left.right)
        left = left.left
    return [left, *operands]


def _text(node: ast.expr) -> str | None:
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    return None


def _python_names(source: str) -> tuple[list[str], list[str]]:
    tree = ast.parse(source)
    skipped = {id(node.value) for node in ast.walk(tree) if isinstance(node, ast.Expr)}
    literals: list[str] = []
    imports: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Div):
            operands = _division(node)
            skipped |= {id(operand) for operand in operands}
            parts = [_text(operand) for operand in operands[1:]]
            if isinstance(operands[0], ast.Name) and all(parts):
                literals.append("/".join(part for part in parts if part))
        elif isinstance(node, ast.Import):
            imports += [alias.name.split(".")[0] for alias in node.names]
        elif isinstance(node, ast.ImportFrom) and node.module and not node.level:
            imports.append(node.module.split(".")[0])
    for node in ast.walk(tree):
        value = _text(node) if isinstance(node, ast.expr) else None
        if value is not None and id(node) not in skipped and not PROSE.search(value):
            literals.append(value)
    return literals, imports


def workflow_reads(text: str, root: Path, files: Sequence[str], makefile: Makefile) -> set[str]:
    """Return the tracked files a workflow job's steps run or name, through make and scripts."""
    tracked = set(files)
    directories = _directories(files)
    reads: set[str] = set()
    texts = [text]
    targets: set[str] = set()
    variables: set[str] = set()
    while texts:
        current = texts.pop()
        named = _named(current, root, tracked, directories)
        for words in INVOKED.findall(current):
            named.add("Makefile")
            for word in words.split():
                if word in makefile.rules and word not in targets:
                    targets.add(word)
                    prerequisites, recipe = makefile.rules[word]
                    texts.append(recipe)
                    texts.append(" ".join(f"make {target}" for target in prerequisites))
        for name in VARIABLE.findall(current):
            if name in makefile.variables and name not in variables:
                variables.add(name)
                texts.append(makefile.variables[name])
        for used in LOCAL_USES.findall(current):
            used = used.rstrip("/")
            for candidate in (used, f"{used}/action.yml", f"{used}/action.yaml"):
                if candidate in tracked and candidate not in reads and candidate.endswith("ml"):
                    reads.add(candidate)
                    texts.append(_code_lines((root / candidate).read_text(encoding="utf-8")))
        for path in sorted(named - reads):
            reads.add(path)
            if path.endswith(".sh"):
                texts.append(_code_lines((root / path).read_text(encoding="utf-8")))
            elif path.endswith(".py") and posixpath.dirname(path) == "scripts":
                source = (root / path).read_text(encoding="utf-8")
                literals, imports = _python_names(source)
                texts.extend(f"scripts/{module}.py" for module in imports)
                if path not in UNFOLLOWED:
                    texts.extend(literals)
    return reads


def workflow_findings(root: Path) -> tuple[list[str], int]:
    """Return one finding per file a gated workflow job reads that would not turn its job on."""
    files = _tracked_files(root)
    makefile = parse_makefile((root / "Makefile").read_text(encoding="utf-8"))
    problems: list[str] = []
    checked: set[str] = set()
    for workflow in WORKFLOWS:
        jobs = _gated_jobs((root / workflow).read_text(encoding="utf-8"))
        for name, (outputs, block) in sorted(jobs.items()):
            allowed = outputs.union(*(COVERED_BY.get(output, frozenset()) for output in outputs))
            for path in sorted(workflow_reads(block, root, files, makefile) | {workflow}):
                checked.add(path)
                if allowed & ci_path_filter.outputs_for_path(path):
                    continue
                problems.append(
                    f"{workflow}: job {name} reads {path}, but a change to it turns on none of "
                    f"{', '.join(sorted(allowed))} (scripts/ci_path_filter.py JOBS)"
                )
    return problems, len(checked)


def _built_by_shipping_crates(metadata: dict) -> dict[str, str]:
    engine = set(check_crate_dag.engine_packages())
    edges: dict[str, set[str]] = {}
    for package in metadata.get("packages", []):
        targets = {dependency["name"] for dependency in package.get("dependencies", [])}
        edges[package["name"]] = targets
    reached: dict[str, str] = {}
    queue = [(name, name) for name in sorted(edges) if name not in engine]
    while queue:
        name, origin = queue.pop()
        for target in sorted(edges.get(name, set()) & engine):
            if target not in reached:
                reached[target] = origin
                queue.append((target, origin))
    return reached


def engine_boundary(root: Path, metadata: dict) -> list[str]:
    """Return a finding when an engine change could skip a job that builds the engine crate."""
    problems: list[str] = []
    built = _built_by_shipping_crates(metadata)
    for name in check_crate_dag.engine_packages():
        if not (root / "crates" / name / "Cargo.toml").is_file():
            problems.append(f"crates/{name}/Cargo.toml: no engine crate where the filter looks")
            continue
        outputs = ci_path_filter.outputs_for_path(f"crates/{name}/src/lib.rs")
        if "engine" not in outputs:
            problems.append(f"crates/{name}/: a change would skip the engine job")
        if name in built and not set(OLD_ROWS) <= outputs:
            problems.append(
                f"crates/{name}/: {built[name]} depends on {name}, so the old Rust and wheel jobs "
                f"build it; add {name} to BUILT_BY_SHIPPING_CRATES in scripts/ci_path_filter.py"
            )
    return problems


def main() -> int:
    """Fail when the classifier would skip the Rust jobs for a path a Rust test reads."""
    problems, covered = findings(REPO_ROOT)
    problems += engine_boundary(REPO_ROOT, crate_metadata._metadata(REPO_ROOT))
    steps, step_reads = workflow_findings(REPO_ROOT)
    problems += steps
    for problem in problems:
        print(f"ERROR: {problem}", file=sys.stderr)
    if problems:
        print(f"ci-path-filter guard: {len(problems)} finding(s)", file=sys.stderr)
        return 1
    print(
        f"ci-path-filter guard: {covered} out-of-crate paths Rust names all run their crate's "
        f"job; {len(check_crate_dag.engine_packages())} engine crates run the engine job and no "
        f"shipping crate builds one the old jobs skip; {step_reads} files the gated workflow "
        f"jobs run or name all turn their job on"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
