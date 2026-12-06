# Write for the eventual reader — comments, docstrings, and prose

**Class:** contract, beside [testing.md](testing.md); amended deliberately. Moved from `AGENTS.md` on
2026-12-06; the [builder card](../.agents/roles/builder.md) carries its one-line summary.

Owner-stated 2026-08-23. Write every paragraph, comment, doc, PR description, and issue for
its **eventual reader**, not the current agent conversation. Work out the reader's needs
privately; do not add an audience-analysis section to the artifact itself.

**Do not over-comment.** Three rules, applied to every comment and docstring:

1. **Comment the WHY, never the WHAT.** A clear name plus type hints documents the WHAT. What
   earns a comment: a race you prevent, an ordering invariant, a cross-cutting contract, a
   deliberate loud failure, defensive code that looks dead but is not, and the reason you did
   not do the obvious thing.
2. **Use the shortest form that carries the reason.** Keep the constraint and the failure mode.
   Safety, lock-ordering, durability, and compatibility contracts may need a short condition
   list. A comment never narrates the next line, restates a signature, or records history.
   Durable rationale goes to [ARCHITECTURE.md](../ARCHITECTURE.md), a `map.md`, or
   [docs/adr/](adr/map.md) — not inline.
3. **Write comments and docstrings in ASD-STE100 Simplified Technical English.**

   | Do | Not |
   |---|---|
   | One idea per sentence. Max ~20 words. | Multi-clause sentences. |
   | Active voice: "the writer commits the batch". | Passive: "the batch is committed". |
   | Present tense: "the retry fails". | "the retry would have failed". |
   | One word, one meaning. | Rotating synonyms for one thing. |
   | Plain verbs: "use", "read", "fail", "retry". | "leverage", "utilize", "surface", "orchestrate". |
   | Say the thing. | Hedging, apology, or self-narration. |

   Good: "Two writers can interleave here. The write is idempotent, so a retry is safe."

When in doubt: delete what a competent reader derives from the code; keep what they cannot;
then cut the keeper by half and check it still says the same thing.

**Docstrings.** Every function has one: what it does, its inputs, its outputs. Non-trivial
functions use Google-style sections (`Args:` / `Returns:` / `Raises:` / `Notes:` — `Notes:` is
for caller-needed invariants that fit none of the other three). Exception: facade docstrings
mirror PySpark's where PySpark has one.

**The 91-`=` banner keeps its form; its body obeys rules 1–2.** Consolidating existing long
comments is chartered sweep work, never a passenger on a fix.

**Held by:** review — except docstring **presence**, which
`scripts/check_docstring_presence.py` holds. Style `D` declined (facade mirrors PySpark).
