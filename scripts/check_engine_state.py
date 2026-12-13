#!/usr/bin/env python3
from __future__ import annotations

import re
import sys
from pathlib import Path

import engine_rust_scan

ALLOW_LIST = Path("scripts") / "engine_state_allow.tsv"
INTERIOR = (
    "Mutex",
    "RwLock",
    "OnceLock",
    "OnceCell",
    "LazyLock",
    "LazyCell",
    "Lazy",
    "Cell",
    "RefCell",
    "UnsafeCell",
)
INTERIOR_TYPE = re.compile(r"\b(?:Atomic[A-Za-z0-9]*|" + "|".join(INTERIOR) + r")\b")
RULES: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("thread-local", re.compile(r"\bthread_local\s*!")),
    ("lazy-static", re.compile(r"\blazy_static\s*!")),
    ("static-mut", re.compile(r"(?<!')\bstatic\s+mut\b")),
    ("env-read", re.compile(r"\benv\s*::\s*(?:var|var_os|vars|vars_os)\b")),
    ("env-read", re.compile(r"\benv\s*::\s*\{[^}]*\b(?:var|var_os|vars|vars_os)\b")),
    ("env-read", re.compile(r"\b(?:var_os|vars_os)\b")),
)
STATIC_ITEM = re.compile(r"(?<!')\bstatic\s+(?!mut\b)([A-Za-z_][A-Za-z0-9_]*)\s*:")


def _static_findings(code: str) -> list[tuple[int, str, str]]:
    found: list[tuple[int, str, str]] = []
    for match in STATIC_ITEM.finditer(code):
        end = engine_rust_scan.item_end(code, match.start())
        declared = code[match.end() : end].split("=", 1)[0]
        interior = INTERIOR_TYPE.search(declared)
        if interior is not None:
            found.append(
                (
                    match.start(),
                    "static-interior",
                    f"static {match.group(1)} holds {interior.group(0)}",
                )
            )
    return found


def source_findings(root: Path, crate: Path) -> list[engine_rust_scan.Finding]:
    """Return a finding for each ambient-state construct in the crate's product sources."""
    found: list[engine_rust_scan.Finding] = []
    for path, text, code in engine_rust_scan.product_sources(crate):
        hits = [
            (match.start(), rule, match.group(0))
            for rule, regex in RULES
            for match in regex.finditer(code)
        ]
        hits.extend(_static_findings(code))
        seen: set[tuple[int, str]] = set()
        for offset, rule, detail in sorted(hits):
            line = engine_rust_scan.line_of(text, offset)
            if (line, rule) in seen:
                continue
            seen.add((line, rule))
            found.append(
                engine_rust_scan.Finding(
                    engine_rust_scan.relative(root, path), line, rule, " ".join(detail.split())
                )
            )
    return found


def read_allow_list(text: str) -> tuple[list[tuple[str, str, str]], list[str]]:
    """Parse the allow-list: one `path<TAB>rule<TAB>reason` row per exception."""
    rows: list[tuple[str, str, str]] = []
    errors: list[str] = []
    for number, line in enumerate(text.splitlines(), start=1):
        fields = line.split("\t")
        if len(fields) != 3 or not all(field.strip() for field in fields):
            errors.append(f"{ALLOW_LIST}:{number}: a row is `path<TAB>rule<TAB>reason`")
            continue
        rows.append((fields[0], fields[1], fields[2]))
    return rows, errors


def findings(root: Path, allow_text: str) -> tuple[list[str], int]:
    """Return every unexcused finding and every allow-list row that matches nothing."""
    rows, errors = read_allow_list(allow_text)
    crates = engine_rust_scan.engine_crates(root)
    found = [finding for crate in crates.values() for finding in source_findings(root, crate)]
    used: set[tuple[str, str]] = set()
    for finding in found:
        if any(row[0] == finding.path and row[1] == finding.rule for row in rows):
            used.add((finding.path, finding.rule))
            continue
        errors.append(f"{finding.path}:{finding.line}: {finding.rule}: {finding.detail}")
    for path, rule, _reason in rows:
        if (path, rule) not in used:
            errors.append(f"{ALLOW_LIST}: the row for {path} {rule} matches nothing; delete it")
    return errors, len(crates)


def main() -> int:
    """Fail when an engine crate holds ambient state or reads the environment (rule 7)."""
    root = engine_rust_scan.REPO_ROOT
    errors, checked = findings(root, (root / ALLOW_LIST).read_text(encoding="utf-8"))
    for error in errors:
        print(f"ERROR: {error}", file=sys.stderr)
    if errors:
        print(
            f"engine-state: FAIL — {len(errors)} finding(s); state is passed, never ambient "
            f"(rule 7, scripts/map.md)",
            file=sys.stderr,
        )
        return 1
    if checked == 0:
        print("ERROR: engine-state checked no engine crate", file=sys.stderr)
        return 1
    print(
        f"engine-state: {checked} engine crates hold no thread-local, static mut, lazy or "
        f"interior-mutable static, and read no environment variable"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
