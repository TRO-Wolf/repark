# COLLECT-LIST-WINDOW-TAKE-PANIC-1 — `collect_list(id) OVER ()` over 80,000 rows panics in Arrow's `take`

**Rating: proposed S3 (the records agent's proposal for the orchestrator; neither source rates it; not rated by the
owner).** A caught panic on one large statement, with no wrong answer recorded. The answer would hold 6.4e9 elements.

**Date:** 2026-12-31. **Filed by:** the records agent (`claude-opus-5-5`), from the draft of the records clerk
(`claude-sonnet-5-5`) of 2026-12-30. **Found by:** unit RO4 (`handback/ro4.md` in the orchestrator's plan folder,
"Step 0" and "What is left"); the review of #1741 (`review/1741-9aa4933c3.md`, section 11) did not run it.
**Measured:** by RO4 on the CI wheel of `staging` `dfeda8855`. **Not measured again** on `staging` `b305724ef`: the
statement needs tens of gigabytes, and the records seat does not run it on a shared machine, as the review did not.

**Status:** open, not dispatched.

## Finding

On an Iceberg table of 4 data files of 20,000 shuffled ids (`id BIGINT, x DOUBLE, g BIGINT`), RO4 found that
`collect_list(id) OVER ()` over all 80,000 rows panics in Arrow's `take` ("called `Option::unwrap()` on a `None`
value", caught at the Python boundary). Over the 2,000 rows with `id % 40 = 0` the same statement answers.

Not known from either source: Spark's answer at its default settings, which wheels, partition counts and roads
showed the panic, how often, the row count where it starts, and whether the session stays usable after it.

## Cause

Not traced. RO4 names the place only (Arrow's `take`).

## Repair

First a smaller reproduction: the row count between 2,000 and 80,000 where the panic starts, and Spark's answer
there. A repair answers as Spark does or refuses with a class; which is not decided.

## Related records

- UNORDERED-READ-VARIES-ACROSS-PROCESSES-1 (this folder): the same statement at 2,000 rows varies between processes.

Up: [map.md](map.md).
