# Card FEXPR-LITERAL-ANSI-CONTEXT-1: `F.expr` plans a literal-only expression without the session's ANSI setting

**Date:** 2026-12-01. **Filed by:** the records clerk (`claude-haiku-5-5`), on the owner's answers of 2026-12-01, item A3.

**Status:** filed 2026-12-01, not dispatched. **Rating:** not yet given by the owner.

## Divergence

`F.expr` plans an expression that holds only literals in one process-wide planning context, built once
(`crates/repark-python/src/column/expr_build.rs`, `EXPR_CONTEXT`). That context carries no
`spark.sql.ansi.enabled` setting, so the expression is planned as if ANSI were on, whatever the session says. With
ANSI off, `F.expr("1/0")` raises `DIVIDE_BY_ZERO` on main, where Spark and RePark's SQL door return `NULL`. Main
already differs from Spark here.

## Measured

NVL-TYPE-COERCION-2's delta 1 (head `ecc56f9ff`, not pushed) met the same cause on 2026-12-01, against Spark 4.1.2
with main `2e9623e30`: `nvl` and `ifnull` of a timestamp beside timestamp text, through `F.expr` with only
literals and ANSI off, took the ANSI-on path. That was 8 of its 33,080 cells, and 54 of its 3,760 texts not in
timestamp form, in sessions built with `TIMESTAMP_LTZ` and with `TIMESTAMP_NTZ`.

## Related

- [NVL-TYPE-COERCION-2](../nvl-type-coercion-2-card-2026-10-02.md), section "Delta 1, variant C (2026-12-01)".
- The owner's item E (2026-12-01): a design sketch for Spark typing after the label names "the F.expr session
  context".

Up: [map.md](map.md).
