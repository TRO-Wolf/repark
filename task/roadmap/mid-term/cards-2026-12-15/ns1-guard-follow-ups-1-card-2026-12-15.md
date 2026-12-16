# NS1-GUARD-FOLLOW-UPS-1 — what the nanosecond rules hold back, and what could be proven next

**Rating: not rated.** Shadow only: no user's answer depends on these. Each is a later engine unit's input.

**Date:** 2026-12-15. **Filed by:** the orchestrator (`claude-opus-5-5`).
**Source:** NS1's builder and its four independent checks (#1611).

## Items

1. **NS1-GUARD-SCOPE-1.** The shadow's output rule counts every scanned column as "over a nanosecond value", referenced
   or not, so 57 `SELECT count(*) FROM <nanosecond table>` statements are held as not yet by their name alone (type and
   nullability equal). Narrowing detection to referenced columns would bind them; see
   [UNALIASED-CAST-NAME-1](unaliased-cast-name-1-card-2026-12-15.md).
2. **NS1-GUARD-NESTED-NULL-1.** The output rule compares each column's type string and top-level nullability, not
   nested flags (array `containsNull`, struct field nullability, map `valueContainsNull`). No nanosecond statement was
   seen differing only there; most nested nanosecond shapes are fenced as not yet.
3. **NS1-GUARD-COVERAGE-1.** A planted nanosecond row in the bridge's widening table is caught only by the bridge's
   unit tests, and removing the inline-table fence only by `repark-spark`'s `nanos_steps`. One test each.
4. **NS1-EXACT-SEED-1.** Letting `exact` answer yes for nanosecond-to-nanosecond pairs is caught by no test; it is
   unreachable while the widening table holds no nanosecond row.
5. **NS-ORDERBY-NAME-1.** Under `ORDER BY`, today's route names a single unaliased nanosecond cast by the bare column
   (66 of 72 shapes), which the engine could match.

Up: [map.md](map.md).
