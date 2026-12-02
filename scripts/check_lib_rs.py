#!/usr/bin/env python3
"""Enforce crate-root thinness: no inline #[cfg(test)] test modules; non-test line ceilings.

SSOT for lib.rs hygiene. Prose points here and never restates the ceilings. Mirrors the
dual-wire shape (py = logic + SSOT, sh = wrapper).

Rules over every crates/*/src/lib.rs:
1. No inline test block: an inline `#[cfg(test)] mod NAME {` fails — both the multi-line form
   and the same-line form. File-backed `#[cfg(test)] mod NAME;` is the only sanctioned form
   (any test module name).
2. Non-test line ceiling: default 150 lines on the whole root file (docs count — what a
   reader scrolls past). EXCEPTIONS table overrides with reason + ratchet note.

Exit 0 on clean; non-zero with named crate, measured count, ceiling, and sanctioned outs.
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

DEFAULT_CEILING = 150

# crate directory name -> (ceiling, reason). Ceilings only go DOWN as follow-ups land;
# never up without a stated reason in the commit that raises them.
EXCEPTIONS: dict[str, tuple[int, str]] = {
    # Measured line counts are noted with each number; ceilings include slack. Keys sorted
    # alphabetically; ceilings ratchet DOWN only. Entries are added with a measured count and
    # reason in the same change that makes a crate root exceed the default.
    "repark-core": (
        156,
        "the metadata-columns module decl + three-line re-export (ice-metadata-cols-1, "
        "IPI-20, measured 154) plus `mod catalog_kind;` (ICE-CATALOG-SESSION-1 S7, "
        "kind_from_type / kind_from_catalog_impl moved out of catalog_config.rs) plus "
        "`pub use idents::spark_numeric_literal;` (SPARK-DOOR-TEMP-VIEW-DDL-1 round 4, "
        "measured 156: the facade's DDL target scanner reads the literal classifier from "
        "the core); RATCHET: if re-exports consolidate or kind resolution moves again",
    ),
    "repark-functions": (
        186,
        "register_all / analyzer_rules registration glue is root-legitimate; "
        "U5 added the ANSI ConfigExtension module decl; "
        "FN-GT2 X8 added `pub mod url;` + a four-line register_all loop and paid for them "
        "net-negative via sanctioned out (1) — the `shim_udf_boilerplate!` body moved to "
        "src/shim_macros.rs and is re-exported at the root, so the ceiling did NOT rise; "
        "FNP-WIN-1 added `pub mod spark_time_window;` + a three-line register_all loop + "
        "the analyzer_rules push (measured 180) with no further out available; "
        "FNP-WIN-1 step 3 adds `pub mod spark_window_time;` + the grouping-refusal rule "
        "push (measured 182 at commit time), same sanctioned out (2) with this stated reason; "
        "M8-STARTSWITH-1 adds `pub mod spark_startswith;` + one register_all chain link "
        "(measured 181, fits under the existing 182 with no raise); "
        "FNP-MATH-1 adds `pub mod spark_hash;` + the register_all chain line "
        "(measured 184 at commit time), same sanctioned out (2) with this stated reason; "
        "FNP-AGG-1 slice (d) adds `mod grouping;` + the grouping re-export (measured 183), "
        "same sanctioned out (2) with this stated reason; "
        "RATCHET: if registration moves",
    ),
    "repark-python": (
        190,  # measured 180 (ratcheted when the taxonomy moved out)
        "the PyO3 crate root is a MANIFEST, not logic: doc lines, six `mod` decls, the "
        "`pub use` re-exports (incl. the exception taxonomy re-export), the two `to_py_err` "
        "folds, the env-gated tracing init, and the `#[pymodule]` registration. The "
        "`create_exception!` taxonomy lives file-backed in src/exceptions.rs (the recorded "
        "RATCHET fired at PR-3: the module-scoped disallowed_methods expectation needed a "
        "module, so it became a file and the ceiling ratcheted 230 -> 190). Already uses the "
        "sanctioned file-backed test module (`#[cfg(test)] mod tests;` -> src/tests.rs)",
    ),
    "repark-spark": (
        157,
        "`mod insert_arity;` (IPI-51 PR9, the short-VALUES arity router intercept) and "
        "`mod update_cast;` (IPI-51 PR10 W-UPDATE-TYPE-ERR) take the root one line past "
        "the default (measured 151); `mod show_create;` and `mod table_props_view;` "
        "(C1 SHOW CREATE TABLE and the shared Spark-visible table properties) add two "
        "(measured 154); "
        "`mod show_table_extended;` (SHOW TABLE EXTENDED parser and executor) adds one "
        "(measured 155); "
        "`mod spark_tree_string;` (SHOW TABLE EXTENDED schema tree renderer) adds one "
        "(measured 156); "
        "`mod insert_values_source;` (STORE-STRING-ASSIGN-1, the INSERT VALUES seat) adds one "
        "(measured 157); "
        "RATCHET: if module decls consolidate",
    ),
    "repark-ta": (
        260,  # measured 249 (49 doc lines + `TaError` enum + kernel re-export block)
        "verbatim port of the v1 kernel crate root: the crate-wide `TaError` enum (the kernel "
        "contract every module returns) plus the flat `pub use` re-export surface — splitting "
        "either would break the port's identity diff against the pin; "
        "RATCHET: if `TaError` moves to its own module",
    ),
}

# Matches both:
#   #[cfg(test)]
#   mod tests { … }
# and the single-line form:
#   #[cfg(test)] mod tests { … }
INLINE_MOD_RE = re.compile(
    r"(?m)^#\[cfg\(test\)\](?:\s*\n(?:[ \t]*\n)*|\s+)mod[ \t]+([A-Za-z_][A-Za-z0-9_]*)[ \t]*\{"
)


def check_lib(path: Path) -> list[str]:
    errors: list[str] = []
    text = path.read_text(encoding="utf-8")
    crate = path.parent.parent.name  # crates/<crate>/src/lib.rs
    # Docs count toward the ceiling.
    line_count = len(text.splitlines())

    for match in INLINE_MOD_RE.finditer(text):
        name = match.group(1)
        line_no = text[: match.start()].count("\n") + 1
        errors.append(
            f"ERROR: {crate} src/lib.rs:{line_no}: inline #[cfg(test)] mod {name} {{ … }} "
            f"is forbidden — move the body to src/{name}.rs and leave "
            f"`#[cfg(test)] mod {name};` (file-backed only)."
        )

    ceiling, reason = EXCEPTIONS.get(crate, (DEFAULT_CEILING, "default ceiling"))
    if line_count > ceiling:
        errors.append(
            f"ERROR: {crate} src/lib.rs is {line_count} lines (ceiling {ceiling}). "
            f"Reason on file: {reason}. "
            f"Sanctioned outs: (1) move production code into a named module with pub use "
            f"re-exports, or (2) edit EXCEPTIONS in scripts/check_lib_rs.py with a reason "
            f"(ceilings ratchet down only)."
        )
    return errors


def main() -> int:
    repo = Path(__file__).resolve().parent.parent
    crates_root = repo / "crates"
    if not crates_root.is_dir():
        print("ERROR: crates/ not found", file=sys.stderr)
        return 2

    # Stale rows fail closed: an EXCEPTIONS key with no crate root on disk is an error, never
    # silently grandfathered. Keys here are crate directory names, not repo-relative paths.
    all_errors: list[str] = []
    for crate in sorted(EXCEPTIONS):
        lib = crates_root / crate / "src" / "lib.rs"
        if not lib.is_file():
            all_errors.append(
                f"ERROR: EXCEPTIONS key has no crate root on disk: {crate} "
                f"(remove the row or restore crates/{crate}/src/lib.rs)"
            )

    checked = 0
    for lib in sorted(crates_root.glob("*/src/lib.rs")):
        checked += 1
        all_errors.extend(check_lib(lib))

    if all_errors:
        for err in all_errors:
            print(err, file=sys.stderr)
        print(
            f"lib-rs: FAIL — {len(all_errors)} violation(s) across {checked} crate roots",
            file=sys.stderr,
        )
        return 1

    print(f"lib-rs: {checked} crate roots clean (no inline test modules; ceilings held)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
