# Card HELD-FRAME-TEST-ADDR-REUSE-1: a held-frame cache test compared the address of a fill it had dropped

**Date:** 2026-12-03. **Filed and built by:** `claude-opus-5-5`, on the owner's words below.

**Status:** built on `test/held-frame-addr-reuse-1`, cut from main `602eb6f71` (the v1.5.8 release commit). Merge
terms (the owner's item 4): a fresh Opus 5.5 high verifier's PASS and green CI.

**Rating:** test-only, no product change, not rated.

The owner's words, verbatim (2026-12-03, about 16:02Z), on the orchestrator's items 1 to 5: "Yes to 1 through 4, go
ahead". Item 4 was "Merge word on PASS and green CI for the flaky-test fix (item 5). It is test-only." Item 5 was
"Fix the flaky release-gate test in `held_iceberg/tests.rs`. It compares buffer addresses, which can be reused once a
buffer is freed. The fix checks that the refill happened by the fill count instead. It changes no product code. It
needs one Opus 5.5 xhigh builder and one Opus 5.5 high verifier."

## The test

`crates/repark-spark/src/view_ddl/frame_settings/held_iceberg/tests.rs`,
`a_cached_frame_refills_after_a_same_session_commit_and_keeps_its_fill_otherwise` (ICE-HELD-FRAME-SNAPSHOT-1 unit 2,
#1394): a lazy cache over a held Iceberg frame, at both `CacheLevel`s, keeps its fill (rows `[1, 2]`, the same
buffer) across an insert into another table, a property change and an added column, refills (rows `[1, 2, 9]`, a
new buffer) after a same-session insert into its table, and keeps the refill on the next read.

## The failure

The v1.5.8 release branch's final gate (2026-12-03), under the full parallel `cargo test -p repark-spark`, failed
once at `assert_ne!(refilled, first, "{level:?}")`. The row assertion just before it passed (`[1, 2, 9]`: the refill
happened). The test passed 8 of 8 re-runs alone.

## The cause

The test's helper `served()` collected the cached frame, took the address of the first column's value buffer, and
dropped the batches before it returned. The cache was then the only holder of its fill. When a same-session commit
makes the fill stale, `LazyCacheTable`'s `step` re-arms its cell and the old fill is freed before the refill is
collected (`repark-core/src/session/temp_views/lazy_cache.rs`), so the allocator may hand the freed address to the
refill: `refilled == first` by chance. The same drop let the "same fill" assertions pass by chance if a wrong refill
landed on the freed address. The file's other cells and `tests/levels.rs` read through `read_cache()`, whose
`CacheRead { _kept, .. }` keeps the batches alive while the address is compared; they do not have the defect.

## The fix

The test reads through `read_cache()`: the first fill stays alive for the whole level and the refill stays alive
while the next read is compared, so a refill can never land on an address the test compares against. `served()` had
no other user and is removed. Every assertion keeps its meaning. The test seam exposes no fill count without a
product change (`lazy_cache_filled` answers only whether a fill exists), so the address check stays, now on live
buffers. No product file changes.

## The proof

Two product mutants of `lazy_cache.rs` (`Shared::step`, the line `let fresh = fill.filter(|fill|
self.fresh(fill));`), each reverted after its run, against the fixed test alone:

| mutant | the line becomes | the fixed test |
|---|---|---|
| (a) refill on every read | `let fresh = fill.filter(\|_\| false);` | fails at the "same fill" assertion in the loop (`tests.rs:521`): rows `[1, 2]`, a new buffer |
| (b) never refill | `let fresh = fill;` | fails at the `[1, 2, 9]` row assertion (`tests.rs:529`): rows `[1, 2]` |

The fixed test passed 30 runs in a row alone, and the whole `held_iceberg` filter (21 tests) passed 5 runs in a row.

The rows the test pins were measured against Spark 4.1.2 for the edited assertions (both cache levels, with and
without the added column): a fresh read answers `[1, 2]` across the three statements and `[1, 2, 9]` after the
same-session insert and on the next read; Spark keeps its cached RDD across the three statements, makes a new one at
the insert and keeps that on the next read (the query-level cell with the added column drops its entry at the insert
instead, as its cached two-column plan no longer matches). Main's package answers the same rows in every step.

## Card lines (the search for the same pattern in `crates/` test code)

Address comparisons in `crates/` test code, read one by one:

- `held_iceberg/tests.rs` `served()`: the defect, fixed here. Its other cells and `held_iceberg/tests/levels.rs`
  compare through `CacheRead`, whose batches stay alive: clean.
- `repark-core/src/session/temp_views/lazy_cache/tests.rs` `two_concurrent_first_uses_fill_once`: the three
  collected batch sets it compares stay alive in locals: clean.
- `repark-core/src/parallel_window/tests.rs` `ProbeEvaluator` (`Mode::Band`): a related pattern, not the same one. A
  test evaluator keys a thread-local band cache by its input buffer's address, and an entry outlives that input, so a
  later input that lands on a freed address on the same thread would be served the old bands. The keyed input is
  alive while it is looked up, the cell reads one source, and no failure has been seen. **Card line:** key that
  cache by something that cannot be reused (keep the input `ArrayRef` beside the key), if it ever flakes.
- `repark-ta/src/udf/glue.rs` `ta_glue_zero_copy_and_borrow_bit_identical`: the address is taken from a `Vec` that
  is moved, not dropped, into the array under test (a zero-copy check): clean.
- Every `Arc::ptr_eq` and `std::ptr::eq` in test code holds both sides while it compares: clean.

Address use in product code (`cache_budget.rs`, `repark-ta/src/udf/mod.rs`, `encryption_guard.rs`,
`session_tables/mod.rs`, `void_type/`) is outside this card.

## PR

From `test/held-frame-addr-reuse-1`; the orchestrator opens it and records the number here at merge.

Up: [map.md](map.md).
