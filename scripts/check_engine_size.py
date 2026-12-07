#!/usr/bin/env python3
from __future__ import annotations

import re
import sys
from pathlib import Path
from typing import NamedTuple

import check_crate_dag
import engine_rust_scan

CRATE_LINE_LIMIT = 40_000
RING_LINE_LIMITS: dict[int | str, int] = {1: 12_000}
TRAIT_METHOD_LIMITS: dict[int | str, int] = {1: 10}
TRAIT = re.compile(r"\btrait\s+([A-Za-z_][A-Za-z0-9_]*)")
METHOD = re.compile(r"\bfn\s+[A-Za-z_]")


class CrateSize(NamedTuple):
    """One engine crate's measured size against its limits."""

    crate: str
    ring: int | str
    lines: int
    line_limit: int
    largest_trait: str
    methods: int
    method_limit: int | None


def product_lines(text: str) -> int:
    """Count the non-blank lines outside `#[cfg(test)]` items; lines inside a string count."""
    kept = engine_rust_scan.without_test_items(text)
    return sum(1 for line in kept.splitlines() if line.strip())


def trait_methods(code: str) -> list[tuple[str, int, int]]:
    """Return (trait, method count, offset) for every trait in blanked product code."""
    traits: list[tuple[str, int, int]] = []
    for match in TRAIT.finditer(code):
        brace = code.find("{", match.end())
        semicolon = code.find(";", match.end())
        if brace < 0 or (0 <= semicolon < brace):
            continue
        end = engine_rust_scan.bracket_end(code, brace)
        depth = 0
        count = 0
        for index in range(brace, end):
            character = code[index]
            if character in "([{":
                depth += 1
            elif character in ")]}":
                depth -= 1
            elif depth == 1 and METHOD.match(code, index):
                count += 1
        traits.append((match.group(1), count, match.start()))
    return traits


def measure(root: Path) -> tuple[list[CrateSize], list[str]]:
    """Measure every engine crate and return the sizes and every limit that is broken."""
    sizes: list[CrateSize] = []
    errors: list[str] = []
    for crate, directory in engine_rust_scan.engine_crates(root).items():
        ring = check_crate_dag.ENGINE_RINGS[crate]
        line_limit = min(CRATE_LINE_LIMIT, RING_LINE_LIMITS.get(ring, CRATE_LINE_LIMIT))
        method_limit = TRAIT_METHOD_LIMITS.get(ring)
        lines = 0
        largest = ("-", 0)
        for path, text, code in engine_rust_scan.product_sources(directory):
            lines += product_lines(text)
            for name, count, offset in trait_methods(code):
                largest = max(largest, (name, count), key=lambda pair: pair[1])
                if method_limit is not None and count > method_limit:
                    errors.append(
                        f"{engine_rust_scan.relative(root, path)}:"
                        f"{engine_rust_scan.line_of(text, offset)}: trait {name} has {count} "
                        f"methods (limit {method_limit} in ring {ring}, rule 4)"
                    )
        if lines > line_limit:
            errors.append(
                f"crates/{crate}: {lines} lines of Rust under src/ (limit {line_limit}, "
                f"rules 4 and 12)"
            )
        sizes.append(
            CrateSize(crate, ring, lines, line_limit, largest[0], largest[1], method_limit)
        )
    return sizes, errors


def main() -> int:
    """Print each engine crate's size against its limits and fail when one is over."""
    sizes, errors = measure(engine_rust_scan.REPO_ROOT)
    for size in sizes:
        methods = "-" if size.method_limit is None else str(size.method_limit)
        print(
            f"engine-size: {size.crate} (ring {size.ring}): {size.lines} lines, limit "
            f"{size.line_limit}; largest trait {size.largest_trait} {size.methods} methods, "
            f"limit {methods}"
        )
    for error in errors:
        print(f"ERROR: {error}", file=sys.stderr)
    if errors:
        print(f"engine-size: FAIL — {len(errors)} finding(s)", file=sys.stderr)
        return 1
    if not sizes:
        print("ERROR: engine-size measured no engine crate", file=sys.stderr)
        return 1
    print(f"engine-size: {len(sizes)} engine crates within their limits")
    return 0


if __name__ == "__main__":
    sys.exit(main())
