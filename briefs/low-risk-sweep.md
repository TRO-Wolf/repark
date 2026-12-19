# Slate — the low-risk sweep (LRS)

**Design:** [../docs/design/low-risk-sweep.md](../docs/design/low-risk-sweep.md) ·
**Charter:** [../task/lrs-0-charter-ledger.md](../task/ledgers/archive/2026-08/2026-08-21-lrs-0-charter-ledger.md) ·
**Branch:** `fix/low-risk-sweep` off `feat/spark-function-parity` @ `8a28057`

**Rebased 2026-08-21:** `feat/spark-function-parity` squash-merged as [#190](https://github.com/TRO-Wolf/repark/pull/190) / `65bacdf`, whose tree is byte-identical to `8a28057`, so this branch was replayed onto `main` with zero conflicts and a byte-identical result tree. The base commit named above is the one the work was actually done on; it is unreachable from `main` post-squash, which is this repo's normal squash-merge outcome.

## The one invariant

**No query that works today returns a different value tomorrow.** Every unit here changes a failure
into a better failure, an argument contract, a registry entry, or a file's location. If a unit finds
itself about to change a computed answer, it stops and the item moves to the excluded table in the
design with its reason — that is a scope decision, not a judgement call to make mid-edit.

## The testing contract, restated because it is a hard block

From [../docs/testing.md](../docs/testing.md), and it applies here without exception:

- A test asserts a **measured** value, never one read back out of the code under test.
- An oracle is **independent** — PySpark's own source, Python's `re`, a closed form, the other door.
  Repark agreeing with repark is not evidence.
- A test that cannot check a row **fails on that row**. It does not `continue`, skip, or narrow its
  own domain to stay green. The C-012 ratchet failed exactly this way and reported green over half
  its table.
- A ratchet **ratchets down**. Adding a row to a sanctioned-out list to make a test pass is a
  decision that gets made in the ledger, in the same commit, with a reason — not a convenience.

## Sequencing

LRS-5 → LRS-1 → LRS-2 → LRS-3 → LRS-4. The reason is in design §4: LRS-5 is pure motion, so doing it
first means no later unit edits a file that is about to move. LRS-4 is last because it is the only
unit whose scope is not fully known until it runs.

## Unit notes that are easy to get wrong

- **LRS-1, the value-argument guard.** Putting the walk on the assembled `HigherOrderFunction`
  covers both positions by construction; putting it on `value_args` covers only the position that
  was measured. Prefer the former, and pin **both** shapes either way.
- **LRS-1, the SQL-text paths.** `cube` / `rollup` / join conditions fail because a `Column` is
  lowered to SQL text the Spark dialect cannot read back. The refusal belongs at the facade, before
  the text is built — refusing after the parser has already failed just reformats the same error.
- **LRS-2, `xxhash64()`.** Check what PySpark actually returns for the zero-argument form before
  choosing between accepting it and refusing by name. Do not infer it from the signature.
- **LRS-3, the alias.** `with_aliases` overwrites by name in DataFusion's registry, and
  `register_all` is order-sensitive — the comment at the top of that function says why. Add the
  alias where `percentile_approx` is added, not somewhere new.
- **LRS-4.** Widening the domain will surface divergences nobody has adjudicated. Each is closed or
  registered **with a reason**. If the count is large, ship the measurement and the widened guard
  behind justified rows, and hand the rest forward — do not stuff the sanctioned-out table.
- **LRS-5.** `foo.rs` may sit beside `foo/` in Rust 2018; nothing needs renaming to `mod.rs`, and
  the crate-root ceilings must come out unchanged. If a move would push a file over its ceiling,
  that is a signal to stop, not to edit the ceiling.
