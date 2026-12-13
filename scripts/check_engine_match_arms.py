#!/usr/bin/env python3
from __future__ import annotations

import re
import sys
from pathlib import Path

import engine_rust_scan

LINT = "wildcard_enum_match_arm"
PLAN_CRATES: frozenset[str] = frozenset({"repark-plan-spec", "repark-plan-logical"})
CRATE_ATTRIBUTE = re.compile(
    r"#\s*!\s*\[\s*(?:deny|forbid)\s*\(\s*[^\]]*\bclippy\s*::\s*" + LINT + r"\b[^\]]*\)\s*\]"
)
ATTRIBUTE = re.compile(r"#\s*!?\s*\[")
LOWERS = re.compile(r"\b(?:allow|expect|warn)\s*\(")
NAMES_LINT = re.compile(r"\b" + LINT + r"\b|\bclippy\s*::\s*restriction\b")
NON_EXHAUSTIVE = re.compile(r"#\s*\[\s*non_exhaustive\s*\]")
ITEM_KEYWORD = re.compile(
    r"(?:\s|#\s*\[[^\]]*\]|pub(?:\s*\([^)]*\))?)*\b(enum|struct|union|fn|mod|trait|impl|type)\b"
)


def _depth_zero(code: str, offset: int) -> bool:
    depth = 0
    for character in code[:offset]:
        if character in "([{":
            depth += 1
        elif character in ")]}":
            depth -= 1
    return depth == 0


def crate_attribute_findings(root: Path, crate: Path) -> list[engine_rust_scan.Finding]:
    """Return a finding when lib.rs does not deny the lint at crate level."""
    lib = crate / "src" / "lib.rs"
    if not lib.is_file():
        return [
            engine_rust_scan.Finding(f"crates/{crate.name}/src/lib.rs", 0, "attribute", "no lib.rs")
        ]
    code = engine_rust_scan.product_code(lib.read_text(encoding="utf-8"))
    if any(_depth_zero(code, match.start()) for match in CRATE_ATTRIBUTE.finditer(code)):
        return []
    return [
        engine_rust_scan.Finding(
            engine_rust_scan.relative(root, lib),
            1,
            "attribute",
            f"lib.rs does not carry #![deny(clippy::{LINT})] at crate level",
        )
    ]


def lowered_findings(root: Path, crate: Path) -> list[engine_rust_scan.Finding]:
    """Return a finding for each attribute anywhere in the crate that allows or lowers the lint."""
    found: list[engine_rust_scan.Finding] = []
    for path in engine_rust_scan.rust_files(crate):
        text = path.read_text(encoding="utf-8")
        code = engine_rust_scan.blank_literals_and_comments(text)
        for match in ATTRIBUTE.finditer(code):
            body = code[match.start() : engine_rust_scan.bracket_end(code, match.end() - 1)]
            if LOWERS.search(body) and NAMES_LINT.search(body):
                found.append(
                    engine_rust_scan.Finding(
                        engine_rust_scan.relative(root, path),
                        engine_rust_scan.line_of(text, match.start()),
                        "lowered",
                        f"an attribute lowers clippy::{LINT}: {' '.join(body.split())}",
                    )
                )
    return found


def non_exhaustive_findings(root: Path, crate: Path) -> list[engine_rust_scan.Finding]:
    """Return a finding for each `#[non_exhaustive]` enum in a plan crate's sources."""
    found: list[engine_rust_scan.Finding] = []
    for path in engine_rust_scan.rust_files(crate):
        text = path.read_text(encoding="utf-8")
        code = engine_rust_scan.blank_literals_and_comments(text)
        for match in NON_EXHAUSTIVE.finditer(code):
            item = ITEM_KEYWORD.match(code, match.end())
            if item is not None and item.group(1) == "enum":
                found.append(
                    engine_rust_scan.Finding(
                        engine_rust_scan.relative(root, path),
                        engine_rust_scan.line_of(text, match.start()),
                        "non-exhaustive",
                        f"a plan enum in {crate.name} is #[non_exhaustive] (rule 9)",
                    )
                )
    return found


def findings(root: Path) -> tuple[list[engine_rust_scan.Finding], int]:
    """Return every finding over the engine crates, and how many crates were checked."""
    found: list[engine_rust_scan.Finding] = []
    crates = engine_rust_scan.engine_crates(root)
    for name, crate in crates.items():
        found.extend(crate_attribute_findings(root, crate))
        found.extend(lowered_findings(root, crate))
        if name in PLAN_CRATES:
            found.extend(non_exhaustive_findings(root, crate))
    return found, len(crates)


def main() -> int:
    """Fail when an engine crate can match a plan enum with a catch-all arm (rule 9)."""
    found, checked = findings(engine_rust_scan.REPO_ROOT)
    for finding in found:
        print(f"ERROR: {finding.path}:{finding.line}: {finding.detail}", file=sys.stderr)
    if found:
        print(f"engine-match-arms: FAIL — {len(found)} finding(s) (rule 9)", file=sys.stderr)
        return 1
    if checked == 0:
        print("ERROR: engine-match-arms checked no engine crate", file=sys.stderr)
        return 1
    print(
        f"engine-match-arms: {checked} engine crates deny clippy::{LINT}, none lowers it, and no "
        f"plan enum is #[non_exhaustive]"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
