# COMMIT-RESULT-AFTER-OWN-DROP-1 — a commit result that arrives after the session's own DROP of that table records the dropped table again

**Rating: proposed S3 by reading (the review rated it S2; the orchestrator proposes S3 because no error and no effect
was measured; not yet rated by the owner).**
Two threads of one session, one committing and one dropping the same table: the late commit result is recorded over
the drop. What a later read, write or `tableExists` then answers is not measured.

**Date:** 2026-12-31. **Filed by:** the records agent (`claude-opus-5-5`), from the draft of the records clerk
(`claude-sonnet-5-5`) of 2026-12-30. **Found by:** the second review of #1738, finding G5 (`review/1738-0da644647.md`
in the orchestrator's plan folder, section 2). The final review of #1738 (`review/1738-30daa1554.md`, "Known open
points", item (i)) keeps it open: "By reading the rule here cannot close it". **Measured:** not measured; by reading
only. Read again on 2026-12-31 by the records agent in `staging` `b305724ef` (#1738 merged on 2026-12-30).

**Status:** open, not dispatched.

## Finding, by reading

`crates/repark-iceberg/src/catalog/session_tables/mod.rs:127-132` on `staging` `b305724ef`:

```rust
fn supersedes(&self, table: &Table) -> bool {
    match self {
        Self::Live(seen) => supersedes(seen.table(), table),
        Self::Dropped => false,
    }
}
```

A recorded `Dropped` state never supersedes, so a commit result that arrives after the session's own DROP is taken
as the newer state, and the session records the dropped table again. The review gives the window as "two threads of
one session, one committing and one dropping". Whether register, create and publish results take the same branch
(the review's G4 says they do) is not measured either.

## Repair

First a Rust test with gates: the session commits and the result is held, the same session drops the table, the
result arrives; the record must keep the dropped state. A repair makes it pass and changes no other recorded state.
The test needs a build.

Up: [map.md](map.md).
