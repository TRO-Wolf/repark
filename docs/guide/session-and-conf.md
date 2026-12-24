# Session and configuration

The `ReparkSession` builder, the conf keys you will actually set, and the one rule that explains
most surprises: **engine knobs are resolved once, at session build.**

If you have not built a session yet, start with [getting-started.md](getting-started.md).
To keep the same configuration in a file instead of a builder chain, see
[repark-toml.md](repark-toml.md).

## The builder

```python
from repark import ReparkSession

spark = (
    ReparkSession.builder.appName("etl")
    .config("spark.sql.session.timeZone", "America/New_York")
    .config("spark.sql.shuffle.partitions", "8")
    .config("repark.memory.limit.gb", "4")
    .getOrCreate()
)
```

`appName` / `config` / `getOrCreate` behave as in PySpark. `config` also takes `map=` and `conf=`
forms. Unknown keys are stored and ignored rather than refused, so an existing script's
`.config(...)` chain does not have to be pruned before it runs.

`.master(url)` is accepted for source compatibility and **has no effect** — repark is single-node.
The first call per process warns so a cluster URL is never silently downgraded:

```python
ReparkSession.builder.master("local[4]").appName("etl").getOrCreate()
```

```text
UserWarning: Spark master URL is accepted for source compatibility but ignored; repark runs
single-node (distribution is deferred, OTH-010).
```

A second call is silent, on purpose: a script that sets it in a loop should not drown its own logs.
That row, and the rest of the accepted-but-not-reproduced surface, is the divergence registry's
[drop-in disclosure table](../spark-sql-iceberg-parity.md#8-drop-in-disclosure-rationale).

**`getOrCreate` returns the live session if there is one.** Builder options that name engine knobs
are *not* re-applied to it — they are warned about instead:

```python
first = ReparkSession.builder.config("spark.sql.shuffle.partitions", "4").getOrCreate()
second = ReparkSession.builder.config("spark.sql.shuffle.partitions", "9").getOrCreate()
```

```text
UserWarning: Using an existing ReparkSession; some configuration may not apply (engine knobs are
fixed at session build; unapplied keys: ['spark.sql.shuffle.partitions']).
```

`second is first`, and the value stays `4`. PySpark *does* apply the option to the live session
here, so a notebook that rebuilds the builder cell expecting a new partition count gets a different
answer than it would under Spark. Call `spark.stop()` first if you want a fresh engine.

## How `conf.get` / `conf.set` behave

`conf` is a string-keyed map on the live session.

```python
spark.conf.get("spark.app.name")            # 'etl'
spark.conf.get("nope.nope", "fallback")     # 'fallback'
spark.conf.get("nope.nope")                 # raises
```

```text
Exception: Configuration property nope.nope is not set.
```

That last line matters more than it looks: **a key you never set is not readable back, even when
the engine has a default for it.** Only the keys in the session's defaults table (below) answer
`conf.get` without a prior `set` — `spark.sql.session.timeZone` and `spark.sql.ansi.enabled`
are both in that table, so they always read back.

`conf.isModifiable(key)` reports Spark's static/dynamic split (`spark.sql.warehouse.dir` is
`False`; `spark.sql.shuffle.partitions` is `True`). `conf.unset(key)` removes a stored value.

Three tiers of key, and knowing which tier a key is in explains every "why did my `set` do
nothing":

| Tier | Where it takes effect | Examples |
|---|---|---|
| **Build-time engine knob** | resolved inside `getOrCreate()`; a later `conf.set` does not move it | `spark.sql.shuffle.partitions`, `repark.memory.limit.gb`, `spark.sql.timestampType` |
| **Runtime-applied session knob** | validated in Rust and written to the live session; fresh queries answer it | `spark.sql.session.timeZone`, `spark.sql.ansi.enabled` |
| **Live DataFusion config** | forwarded to the running engine as `SET <key> = <value>` | anything under the `datafusion.` prefix |
| **Facade-local** | stored on the session, read by the facade | `spark.app.name`, `repark.display.style`, and any key repark does not claim |

The `datafusion.` tier refuses loud on a key or value the engine rejects, so a typo is never a
silent store-only twin:

```python
spark.conf.set("datafusion.execution.batch_size", "4096")   # forwarded, readable back
spark.conf.set("datafusion.nope.nope", "1")                 # raises
```

```text
IllegalArgumentException: [INVALID_CONF_VALUE.REQUIREMENT] The value '1' in the config
'datafusion.nope.nope' is invalid. datafusion engine error: Invalid or Unsupported Configuration:
Config value "nope" not found on ConfigOptions
```

RePark forwards the whole `datafusion.` prefix: a builder `.config()` key is
applied to the engine's `SessionConfig` before the context is built, and a
runtime `conf.set` reaches the live engine as `SET`. The measured forwarding set
([../perf/profiles-1-passthrough-probe-2026-09-09.md](../perf/profiles-1-passthrough-probe-2026-09-09.md),
the `after CONF-UNREAD-1` column) is the optimizer keys
`datafusion.optimizer.prefer_hash_join`, `.repartition_joins`,
`.repartition_aggregations` and `.repartition_file_scans`, the execution keys
`datafusion.execution.target_partitions` and `.batch_size`, the parquet scan
options `datafusion.execution.parquet.pushdown_filters`, `.enable_page_index`
and `.bloom_filter_on_read`, and the parquet write options
`.compression`, `.max_row_group_size`, `.bloom_filter_on_write` and
`.write_batch_size`. Two `datafusion.runtime.*` spellings are repark-owned
pseudo-keys rather than DataFusion options — `memory_limit` (the live pool's
one truth, below) and `temp_directory` (build-time only) — and one real
DataFusion option is refused rather than stored: on DataFusion 54.1.0
`datafusion.execution.coalesce_batches` exists in `ConfigOptions` but no engine
path reads it, so a value set on it could never take effect. A refused key
fails at `.config()` inside `getOrCreate()` and at `conf.set` / SQL `SET` —
naming the key and the reason — instead of being silently accepted:

```python
ReparkSession.builder.config("datafusion.execution.coalesce_batches", "false").getOrCreate()
```

```text
IllegalArgumentException: repark config error: unsupported DataFusion session
config 'datafusion.execution.coalesce_batches' = 'false': DataFusion 54.1.0
defines the option but no engine path reads it, so the value cannot take effect
```

## Where the defaults live

The facade's default conf table is `_SQLCONF_DEFAULTS` in
`python/repark/src/repark/spark/session/_funcs.py` — that is the single home for every key repark
answers `conf.get` for on a session that never set it. Today:

```python
for key in (
    "spark.sql.session.timeZone",
    "spark.sql.ansi.enabled",
    "spark.sql.pyspark.inferNestedDictAsStruct.enabled",
    "spark.sql.sources.partitionOverwriteMode",
    "spark.sql.timestampType",
):
    print(key, "=", spark.conf.get(key))
```

```text
spark.sql.session.timeZone = UTC
spark.sql.ansi.enabled = true
spark.sql.pyspark.inferNestedDictAsStruct.enabled = true
spark.sql.sources.partitionOverwriteMode = STATIC
spark.sql.timestampType = TIMESTAMP_LTZ
```

(`spark.app.name` is in the same table, defaulting to `repark`.)

## `spark.sql.pyspark.inferNestedDictAsStruct.enabled` — default `true`

**This is a deliberate divergence from PySpark**, registry row
[FA-4](../spark-sql-iceberg-parity.md#fa-4--infernesteddictasstruct-defaults-to-true). A
dict-valued *cell* in `createDataFrame` python-object ingestion infers as a `StructType` here;
PySpark's conf (SPARK-35929) defaults to `false` and infers `MapType`.

```python
nested = [{"id": 1, "payload": {"x": 1, "y": "left"}}]

spark.createDataFrame(nested).schema.simpleString()
# 'struct<id:bigint,payload:struct<x:bigint,y:string>>'

spark.conf.set("spark.sql.pyspark.inferNestedDictAsStruct.enabled", "false")
spark.createDataFrame(nested).schema.simpleString()
# 'struct<id:bigint,payload:map<string,string>>'
```

Setting the key to `"false"` restores **byte-identical PySpark inference** — both directions stay
under test. Row-level dicts (a dict *is* the row) are unaffected either way, and an explicit
`schema=` wins over both.

Why the flip: the dominant facade ingestion shape is nested dict rows headed for
`dynamicFlatten` or struct addressing, where map inference is a silent no-op surprise. This is one
of the few keys whose `set` takes effect immediately — inference happens in Python at
`createDataFrame` time, not at session build.

## `spark.sql.session.timeZone` — default `UTC`

repark's default is the fixed constant `UTC`. Spark defaults this key to the **JVM's local zone**,
so the same job gives different wall-clock answers on two hosts; a reproducible default was chosen
instead, and reading the host zone would be an environment read the engine's design forbids.
Registry row [TZ-2](../spark-sql-iceberg-parity.md#tz-2--the-session-timezone-default-is-utc).

Set it **on the builder**, where it reaches the engine:

```python
tz = ReparkSession.builder.config("spark.sql.session.timeZone", "America/New_York").getOrCreate()
tz.sql("SELECT hour(TIMESTAMP '2026-03-01 05:30:00Z') AS h").collect()
```

```text
[Row(h=0)]
```

```python
utc = ReparkSession.builder.getOrCreate()          # after tz.stop()
utc.sql("SELECT hour(TIMESTAMP '2026-03-01 05:30:00Z') AS h").collect()
```

```text
[Row(h=5)]
```

A **runtime** `conf.set` of this key applies to the live session (fixed 2026-09-15): the
value validates in Rust and fresh queries answer the new zone, while frames built before the set
keep the snapshot they were analysed under. An invalid zone refuses before anything is stored:

```python
spark.conf.set("spark.sql.session.timeZone", "Europe/Paris")   # applies to fresh queries
spark.conf.get("spark.sql.session.timeZone")                   # Europe/Paris
```

The whole shape is registry row
[TZ-3](../spark-sql-iceberg-parity.md#tz-3--a-runtime-confset-of-the-session-zone-validates-and-applies--fixed-2026-09-15).
The builder path still validates in the engine at build.

What the zone reaches — and what it does not — is documented in the module that owns the key,
`python/repark/src/repark/spark/session/session_time_zone.py`. Timestamp behavior in general has
its own family of registry rows (`TZ-*` in §4 and §7); read them before you port a timestamp-heavy
job.

## `spark.sql.ansi.enabled` — default `true`

repark's Spark door defaults to **ANSI on**, matching Spark 4. Division and modulo by zero raise
rather than returning `NULL`:

```python
spark.sql("SELECT 1 / 0 AS q").collect()
```

```text
PySparkException: Execution error: [DIVIDE_BY_ZERO] Division by zero. Use try_divide to tolerate
divisor being 0 and return NULL instead. If necessary set "spark.sql.ansi.enabled" to "false" to
bypass this error. (ArithmeticException)
```

Two honest caveats on that message. `try_divide` is Spark's own suggestion text and is **not**
implemented here yet (`Invalid function 'try_divide'`). Integer `+` / `-` / `*` overflow **does**
raise under ANSI (`ARITHMETIC_OVERFLOW`; F-Y10-1, 2026-08-30) for INT/BIGINT;
`ansi=false` wraps at the source type. SMALLINT/Int16 still wraps (residue 2026-08-30).
Decimal overflow is DEC-6 (FIXED). Do not read "ANSI on" as "every arithmetic fault
raises" — float `/ 0` on the ANSI door is still IEEE Inf (F-Y10-2).

It is set on the builder **or** at runtime — both reach the engine:

```python
lax = ReparkSession.builder.config("spark.sql.ansi.enabled", "false").getOrCreate()
lax.sql("SELECT 1 / 0 AS q").collect()
```

```text
[Row(q=None)]
```

```python
spark.sql("SET spark.sql.ansi.enabled = false")   # or spark.conf.set(...)
spark.sql("SELECT 1 / 0 AS q").collect()
```

```text
[Row(q=None)]
```

The key **is** in the defaults table (`true`, the Spark 4 default), so `conf.get` always reads
back; `RESET`/`unset` fall back to that default, applied. An invalid runtime value refuses
before anything is stored. The flag binds when a frame is analysed — a frame built before the
SET keeps the snapshot it was built under. Registry row
[SET-ANSI-RUNTIME-1](../spark-sql-iceberg-parity.md#set-ansi-runtime-1--a-runtime-set-of-sparksqlansienabled-applies--fixed-2026-09-15).

This flag belongs to the **Spark door only**. The native `repark.sql()` door has its own semantics
— see [sql-doors.md](sql-doors.md).

## Partitions, batches and memory

| Key | Alias | Meaning |
|---|---|---|
| `spark.sql.shuffle.partitions` | `repark.target.partitions` | engine target partition count (DataFusion `target_partitions`) |
| `spark.sql.execution.arrow.maxRecordsPerBatch` | `repark.batch.size` | Arrow batch size |
| `repark.memory.limit.gb` | — | build-time size of the bounded memory pool |

All three are build-time. Out-of-range values follow **Spark's own per-key rule**, checked inside
`getOrCreate()`:

```python
ReparkSession.builder.config("spark.sql.shuffle.partitions", "0").getOrCreate()
```

```text
IllegalArgumentException: [INVALID_CONF_VALUE.REQUIREMENT] The value '0' in the config
"spark.sql.shuffle.partitions" is invalid. The value of spark.sql.shuffle.partitions must be
positive
```

`0` or negative for the batch key is Spark's documented "no limit" sentinel, so it is *accepted*
and warns once — repark cannot emit unbounded Arrow batches, so the engine default is used and
values are unaffected:

```text
UserWarning: config 'spark.sql.execution.arrow.maxRecordsPerBatch' = 0 means 'no limit' in Spark;
repark accepts it but cannot honor it (DataFusion always emits bounded Arrow batches), so the
engine default batch size is used instead. Set a positive value to control batching (SAF-006).
```

Note the **timing** divergence on the whole family: repark validates eagerly inside `getOrCreate()`
so a misconfigured session is never handed out, while a fresh-process PySpark only raises at the
first `sessionState` touch. If your script wraps `try`/`except` around its first query rather than
around `getOrCreate()`, move it.

**Memory has exactly one truth, reachable two ways.** `repark.memory.limit.gb` sizes the pool at
build (RAM-relative default, capped at 8 GiB; `0` opts out). To re-size a *live* session use the
DataFusion key — setting the build-time knob at runtime refuses loud and says so:

```python
spark.conf.set("repark.memory.limit.gb", "2")
```

```text
IllegalArgumentException: [INVALID_CONF_VALUE.REQUIREMENT] config 'repark.memory.limit.gb' is
build-time only (FairSpillPool size at getOrCreate; RAM-relative default, cap 8 GiB; 0 =
unbounded). To re-size the live pool use spark.conf.set('datafusion.runtime.memory_limit', 'NG')
or SQL SET datafusion.runtime.memory_limit = 'NG' — same pool, one truth.
```

Setting **both** on the same builder refuses too: same pool, ambiguous initial size.

## Iceberg scans

| Key | Default | Meaning |
|---|---|---|
| `repark.scan.concurrency_limit` | the processors the process may use | planning and data-file concurrency of the target scan of `MERGE`, `DELETE` and `UPDATE` |
| `iceberg.multi_partition_scan` | `true` | `false` reads a table on one partition, whatever `spark.sql.shuffle.partitions` says |
| `iceberg.data_file_concurrency` | `0` | data files read at a time across a scan's partitions; `0` takes `spark.sql.shuffle.partitions` |
| `iceberg.row_selection_enabled` | `true` | page-index row selection on filtered scans |
| `iceberg.read_batch_size` | `0` | rows per batch the reader decodes; `0` takes the session batch size, and at most 4,096 when the scan has more than one partition and reads a column or a filter |

The `iceberg.*` keys are options of the vendored DataFusion integration (`IcebergScanOptions`) and
take effect on a DataFusion `SessionConfig` that registers them. A RePark session does not register
them yet, so it reads with their defaults, and `spark.conf.set` stores such a key without effect.
[The scan measurements](../perf/iceberg-scan-scaling-2026-12-23.md#8-the-read-batch-size) give the
reason for the batch-size default.

## Iceberg writers

| Key | Default | Meaning |
|---|---|---|
| `repark.write.max-concurrent-files` | `4` | How many files one statement writes at a time. Build-time |

The number is a limit for some writes. For others it only chooses between one writer and many:

| Write | At `1` | At `2` or more |
|---|---|---|
| `INSERT OVERWRITE` | one writer | at most that many |
| New rows of a merge-on-read `UPDATE` or `MERGE`, and a `MERGE` that only inserts | one writer | at most that many |
| Position-delete files | one at a time | at most that many at a time |
| `CREATE TABLE AS SELECT` | one writer | one per partition of the query |
| Copy-on-write `DELETE`, `UPDATE` and `MERGE` that rewrite files | one writer | one per rewritten file, at most `spark.sql.shuffle.partitions`, and at most one for each 10 MiB of rewritten files |
| `INSERT INTO` | one per partition of the query | the same |

So a session that sets `4` can still get 64 writers for a rewrite of 64 files on a machine with 64
processors. Set `spark.sql.shuffle.partitions` to limit those. Fewer writers do not mean less
memory: rewriting 64 files of 26 MB with 26 processors peaked at 4.0 to 4.3 GiB with 26 writers at a
time, and at the same with one. The number of processors decides: with 64 worker threads the peak was
5.1 to 7.2 GiB. On a partitioned table each writer has one open file per partition
value.

### Files after a failed write

An `INSERT`, `INSERT OVERWRITE`, `DELETE`, `UPDATE`, `MERGE` or DataFrame write that fails deletes the
files it created. There is one exception. When the catalog answers the commit with an error that
does not prove a refusal, such as a timeout, the commit may have landed. Then the files stay, and
`remove_orphan_files` reclaims them if no snapshot names them. Only a commit conflict proves a
refusal. [The details](../perf/iceberg-row-level-writes-2026-12-22.md#files-after-a-failure) cover
cancelled statements and object stores.

## Iceberg catalog caches

| Key | Alias | Meaning |
|---|---|---|
| `repark.iceberg.metadataCache` | `repark.iceberg.metadata_cache` | session-scoped metadata-document cache (default `true`) |
| `repark.iceberg.metadataCacheEntries` | `repark.iceberg.metadata_cache_entries` | retained-location bound (default `512`): the metadata cache's byte budget is this × 64 KiB (default 32 MiB, evicting single entries by document bytes, inside a statement too), and the statement door clears the whole cache once the retained count passes it |
| `repark.iceberg.manifestCacheBytes` | `repark.iceberg.manifest_cache_bytes` | shared manifest-cache byte budget per catalog instance (default `33554432` = on; `0` disables) |
| `repark.iceberg.footerCacheBytes` | `repark.iceberg.footer_cache_bytes` | session-wide Parquet footer-cache byte budget (default `67108864` = 64 MiB = on; `0` disables; a 10,000-file table needs more) |

All four are build-time and session-scoped: the session hands its caches to every
memory, Glue and S3 Tables catalog it builds (Glue and S3 Tables since ICE-CATALOG-CACHE-1,
2026-09-19; the footer cache since ICE-FOOTER-CACHE-1; their effect on AWS is wired but not yet measured). Glue and S3 Tables catalogs
share metadata entries only within one credential context (the access key id, profile or
assumed role named in the catalog's options; with none, each catalog keeps its own entries).
A bad value fails loud inside
`getOrCreate()`, naming both the key set and the canonical spelling. The manifest
budget sizes the fork's shared `ObjectCache`: on a default session a repeated read opens
no manifest-list and no manifest at all. The default is on since PERF-ICE-CATALOG-IO-3
(2026-09-05): RP-13 landed the fork key fix first (`F-CATIO-KEY` — the cache stores the
context-free parse and applies each caller's lineage per read), so upgrade-boundary
tables serve assigned lineage with the cache on. To turn the cache off, set the key to
`"0"`. The 32 MiB is moka `max_capacity` over charged entry weight per catalog
(one shared cache per catalog handle). Through PERF-ICE-CATALOG-IO-3 the weigher was
the fork's estimate (~1 KiB per small table; file bytes ≥ 5× the charge). **RP-16
(2026-09-11)** at pin `090bc821` (fork `#274`): the weigher charges retained parsed
object graphs (`PERF-CATALOG-CACHE-WEIGHT-1` FIXED) — about 4,184 B per small table
as measured. It is not a resident-bytes ceiling: a session that filled the whole
32 MiB budget at the old estimate (32,768 small tables) held about 617 MB resident
against about 339 MB with the cache off. Size the budget to the working set: a budget far under it
churns, so a second pass over 2,000 tables at 128 KiB costs what explicit `"0"` costs
(8.1 s vs 8.2 s, against 5.6 s cached); below ~1 MiB prefer `"0"`. Numbers and the
commit-side scope live in
[../perf/iceberg-catalog-io-baseline.md](../perf/iceberg-catalog-io-baseline.md) §6.

**The footer cache** (ICE-FOOTER-CACHE-1, fork PR #316) keeps each data file's parsed Parquet
footer, keyed by the catalog's cache scope, the data-file path and the manifest's
`file_size_in_bytes` — Iceberg data files are immutable and uniquely named, so the key cannot go
stale. A repeated scan of the same files reads no footer at all; without the cache every scan
reads one footer per file per partition reader (a single request of up to 512 KiB). When a
filtered scan needs the page index of a footer cached by an unfiltered scan, the entry is
upgraded in place rather than duplicated. One cache per session, never shared between
sessions; the budget is moka weight over each footer's in-memory size, not a resident-bytes
ceiling. Set the key to `"0"` to read every footer from storage, as before.
`ReparkSession::iceberg_footer_cache_stats()` (Rust) reports hits, misses, fetches, upgrades
and evictions.

## `repark.display.style` — a repark extra

`df.show()` defaults to the polars-style table (`polars` style): a `shape: (rows, cols)`
line, a `---` dtype row, and — past `max_rows` — the first and last `max_rows // 2` rows
with a `…` row between them. A fresh session already renders it, with no configuration:

```python
from repark.spark import ReparkSession
spark = ReparkSession.builder.appName("demo").master("local[1]").getOrCreate()
print(spark.display_style)
for key in ("repark.display.style", "repark.display.max_rows", "repark.display.max_cols", "repark.display.str_len"):
    print(key, "=", spark.conf.get(key))
spark.createDataFrame([(1, "a"), (2, "b")], ["id", "name"]).show()
```

```text
polars
repark.display.style = polars
repark.display.max_rows = 10
repark.display.max_cols = 8
repark.display.str_len = 30
shape: (2, 2)
┌─────┬──────┐
│ id  ┆ name │
│ --- ┆ ---  │
│ i64 ┆ str  │
╞═════╪══════╡
│ 1   ┆ a    │
│ 2   ┆ b    │
└─────┴──────┘
```

The other two renderers are one `conf.set` away: the DuckDB-style box, and the
PySpark-shaped ASCII grid (`spark` style) for output that must match PySpark byte for byte:

```python
spark.conf.set("repark.display.style", "duckdb")
spark.createDataFrame([(1, "a"), (2, "b")], ["id", "name"]).show()
spark.conf.set("repark.display.style", "spark")
spark.createDataFrame([(1, "a"), (2, "b")], ["id", "name"]).show()
```

```text
┌───────┬─────────┐
│   id  │   name  │
│ int64 │ varchar │
├───────┼─────────┤
│     1 │ a       │
│     2 │ b       │
├───────┴─────────┤
│      2 rows     │
└─────────────────┘
```

```text
+----+------+
| id | name |
+----+------+
| 1  | a    |
| 2  | b    |
+----+------+
```

Four facade-local keys drive the rendering. They are read at render time, so a runtime
`conf.set` takes effect on the live session and `conf.get` returns each one. `repark.toml`
`[default.display]` carries the same snake_case names, so a file profile and a `conf.set`
spell the same keys:

| Key | Default | Meaning |
|---|---|---|
| `repark.display.style` | `polars` | `spark`, `polars` or `duckdb`; also settable as `session.display_style`. |
| `repark.display.max_rows` | `10` | Rows kept for a styled frame; edges are `max_rows // 2`, so 5 + 5 with a `…` row between them under the default. |
| `repark.display.max_cols` | `8` | Wider frames keep the first half of the columns, a `…` column, then the last half (4 + 4 under the default). |
| `repark.display.str_len` | `30` | Cell width under the styled modes: longer cells keep `str_len` characters plus `…`, measured against polars itself. |

Precedence, highest first: `.config("repark.display.style", …)` on the builder and
`session.display_style` (measured: a builder config of `duckdb` wins over
`REPARK_DISPLAY_STYLE=spark`), then the `REPARK_DISPLAY_STYLE` environment variable
(measured: `spark` there makes a fresh session report `spark`), then the built-in
`polars`. An invalid value refuses loud: `REPARK_DISPLAY_STYLE=bogus` fails session
creation with an `IllegalArgumentException` naming the three styles.

Only a frame past `max_rows` pays a `count()`. The polars renderer first fetches
`limit(max_rows + 1)` — 11 rows under the default — and a frame shorter than that renders
whole from the probe, with no `count()` and no tail fetch (measured: a 7-row `show()`
makes zero `count()` calls). Only a frame with more rows pays one `count()` plus the tail
fetch (measured: a 12-row `show()` makes exactly one).

`show(truncate=…)` maps onto `str_len` under the styled modes: `True` (the default) cuts
cells at the session `str_len`, `False` keeps full cells, and an int cuts at that width:

```python
frame = spark.sql("SELECT 'abcdefghijklmnopqrstuvwxyz0123456789' AS s")
frame.show()
frame.show(truncate=10)
```

```text
shape: (1, 1)
┌─────────────────────────────────┐
│ s                               │
│ ---                             │
│ str                             │
╞═════════════════════════════════╡
│ abcdefghijklmnopqrstuvwxyz0123… │
└─────────────────────────────────┘
```

```text
shape: (1, 1)
┌─────────────┐
│ s           │
│ ---         │
│ str         │
╞═════════════╡
│ abcdefghij… │
└─────────────┘
```

`repr(df)` of a lazy frame prints only its schema under `polars` and `duckdb` — the
column names and dtypes in the data table's own header box, but no rows and no row
count — so a bare `df.withColumns(...)` at the end of a terminal REPL line never runs the
plan (a notebook asks for HTML first: see below). This reverses the shipped DISPLAY-POLARS-1 D-4 behaviour under ruling R-22: the
old default rendered rows with a count, which executed the plan twice (one `count()`,
one head/tail fetch) on every bare expression and made a lazy engine look eager. To see
rows, run the plan one of three ways: `.eager()` (or `.compute()`), an action such as
`show()` or `collect()`, or set `spark.sql.repl.eagerEval.enabled`, under which a lazy
`repr` renders rows through the same path as `show(eagerEval.maxNumRows)`. Eager,
cached, and checkpointed frames keep the data render with at most one `count()`.

### In a notebook

A Jupyter notebook asks a DataFrame for HTML (`_repr_html_`) before its text. Under `polars`, the
default, and `duckdb` the answer is the table of `TRO-Wolf/repark-dotnet`: each column name with
its type under it in smaller, lighter text, `NULL` in italics, values cut at 20 characters with
`...`, at most 20 rows and a footer (`2 rows`, or `only showing top 20 rows`). Every style is
inline and the font is the notebook's code font. The type under each name is the one the type row
of `show()` prints under the same style: Polars's name under `polars` (`i64`, `str`, `null`,
`list[i32]`, `map[str, i32]`), DuckDB's under `duckdb` (`int64`, `varchar`, `"null"`, `int32[]`,
`map(varchar, integer)`):

```python
spark.createDataFrame([(1, "a"), (2, None)], ["id", "name"])._repr_html_()
```

```html
<div style="overflow-x:auto;"><table style="border-collapse:collapse;font-family:var(--jp-code-font-family,monospace);font-size:0.9em;"><thead><tr><th style="text-align:left;padding:4px 8px;border-bottom:2px solid #999;"><div>id</div><div style="font-weight:normal;font-size:0.85em;opacity:0.7;">i64</div></th><th style="text-align:left;padding:4px 8px;border-bottom:2px solid #999;"><div>name</div><div style="font-weight:normal;font-size:0.85em;opacity:0.7;">str</div></th></tr></thead><tbody><tr style="border-bottom:1px solid #ddd;"><td style="padding:4px 8px;">1</td><td style="padding:4px 8px;">a</td></tr><tr style="border-bottom:1px solid #ddd;"><td style="padding:4px 8px;">2</td><td style="padding:4px 8px;font-style:italic;opacity:0.65;">NULL</td></tr></tbody></table><div style="font-size:0.85em;opacity:0.75;margin-top:4px;">2 rows</div></div>
```

**Displaying a frame in a notebook runs its plan for 21 rows.** This is a change: before
2026-12-23 a notebook cell that ended with a lazy frame showed its schema header and ran nothing.
The display writes nothing and leaves the frame lazy: `repr` stays the schema header and the
next action runs the plan again. A frame with `cache()` requested is filled by its first
display, as `show()` fills it. A plan that fails shows `DataFrame[<error>: …]`, and a frame of a
stopped session `DataFrame[<closed session>]`.

`spark.sql.repl.eagerEval.maxNumRows` sets the row limit, `spark.sql.repl.eagerEval.truncate` the
cut (`0` keeps whole values), and `spark.sql.repl.eagerEval.enabled = false` turns the table off,
so the notebook shows the text `repr` again. Under `spark` the eagerEval behaviour is PySpark's:
no HTML unless `spark.sql.repl.eagerEval.enabled` is on, and then PySpark's table. That is the
setting that restores PySpark's answer ([FA-7](../spark-sql-iceberg-parity.md#fa-7--a-notebook-shows-the-repark-table-by-default-pyspark-shows-no-html-until-eagereval-is-on)).

The cells are the reference's text, not `show()`'s: `True` for a boolean, `{'a': 1}` for a map,
`Row(a=1, b='x')` for a struct, a zoned timestamp as its UTC wall clock without the zone. A
frame of `repark.sql()` shows the reference's native table with the Polars type names (`i64`,
`date`) and no setting. A type the style's library has no name for takes the other library's
name, else Spark's: an interval prints `interval` under `polars` too, a half float `f16` under
`duckdb`. The full list of differences, the labels per type and the measurement:
[notebook-display-2026-12-22.md](../design/notebook-display-2026-12-22.md).

## The measured `read` and `write` profiles

The two `repark.toml` profiles from
[repark-toml.md](repark-toml.md) ("The measured `read` and `write` profiles") as
builder `.config()` sets — the same measured values (PROFILES-1, three
repetitions, release build,
[../perf/config-profiles-2026-09-12.md](../perf/config-profiles-2026-09-12.md)).
The file is the home for these; this is the equivalent for a code-built session:

```python
spark = (
    ReparkSession.builder
    .master("local[*]")
    .config("repark.batch.size", "16384")
    .config("repark.target.partitions", "32")
    .config("datafusion.optimizer.repartition_joins", "false")
    .getOrCreate()
)
```

`write` is the defaults — no swept value beat the default by at least 5 % on the
write bed without costing a sibling write shape, so a write-shaped session is
built plain:

```python
spark = ReparkSession.builder.master("local[*]").getOrCreate()
```

`repark.batch.size` is `datafusion.execution.batch_size` (equally
`spark.sql.execution.arrow.maxRecordsPerBatch`); `repark.target.partitions` is
`datafusion.execution.target_partitions` (equally `spark.sql.shuffle.partitions`)
— one engine option per alias group, swept under both spellings. The two
`repark.*` keys are build-time only: set them on the builder or in `repark.toml`;
a `spark.conf.set` after the session exists warns and does not reapply. The
`datafusion.optimizer.repartition_joins` line also works live via `conf.set`.

## Stopping

`spark.stop()` ends the session. Every handle taken from it — DataFrames, `sparkContext`, `conf` —
refuses afterwards rather than working against a dead engine:

```text
RuntimeError: Cannot call methods on a stopped ReparkSession
```

The next `getOrCreate()` builds a fresh one, which is how you change a build-time knob.

## See also

- [dataframe-guide.md](dataframe-guide.md) — what the session hands you.
- [sql-doors.md](sql-doors.md) — the two SQL surfaces and which conf belongs to which.
- [../spark-sql-iceberg-parity.md](../spark-sql-iceberg-parity.md) — every declared difference,
  with its pin.
