# DATAFRAME-GROUPINGSETS-SIGNATURE-1 — DataFrame `groupingSets` takes another call form than Spark's

**Rating: S2 (owner, 2026-12-18).**

**Date:** 2026-12-18. **Filed by:** the orchestrator (`claude-fable-5-2`). **Measured:** 2026-12-17, by the builder
and the reviewer of unit WR2 (`claude-opus-5-5`) on Spark 4.1.2. Unchanged by #1620.

**Status:** filed, not dispatched.

## Finding

- Spark's call form is `df.groupingSets([[...], [...]], *cols)`: the list of sets first, then the grouping
  columns. RePark takes only its own form, `df.groupingSets(*cols)`, and refuses Spark's. A job written for Spark
  fails loudly.
- With an aliased key in RePark's form, RePark answers the key's values where Spark answers the key NULL in every
  row. This part is a different answer with no error.

Up: [map.md](map.md).
