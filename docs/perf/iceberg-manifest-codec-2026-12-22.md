# Reading and writing manifests, December 22, 2026

A manifest is a small Avro file that lists data files. Planning reads one for every manifest that
the manifest list does not exclude. This document measures how RePark read and wrote manifests
through the generic `apache-avro` route, designs a codec for these two schemas, and measures again.

| Item | Value |
|---|---|
| Code measured first | `af4b486b4`, the vendored crates as they were before this change |
| Profile | `release` with thin LTO and one codegen unit, as RePark's published wheels |
| Host | 64 processors, 125 GB memory, shared with other builds. One idle core by affinity |
| Unit | microseconds, the median of 21 batches of about 20 ms. The test binary uses the system allocator |
| Input | manifests held in memory, written by RePark's own writer |

An entry of these inputs has a path of about 100 characters and nine columns with sizes, counts and both
bounds: long, int, double, two strings, date, timestamp with zone, decimal(12,2) and boolean. The
partitioned inputs have an identity string, a day and a bucket. RePark writes blocks uncompressed.
The `deflate` rows hold the same entries as Iceberg Java compresses them.

## Before: where the time goes

| Version | Partitioned | Entries | Codec | Header | Table metadata | Reader schema | Second header | Blocks to values | Resolve | Values to serde | Serde to structs | Whole |
|---|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | no | 1 | null | 164 | 23 | 85 | 186 | 10 | 5 | 4 | 2 | 518 |
| 1 | no | 10 | null | 172 | 30 | 84 | 185 | 150 | | 48 | 22 | 715 |
| 1 | yes | 1 | null | 188 | 24 | 92 | 206 | | 17 | 4 | 4 | 567 |
| 1 | yes | 10 | null | 183 | 24 | 104 | 210 | 120 | 13 | 49 | 40 | 781 |
| 2 | no | 1 | null | 198 | 22 | 102 | 224 | | 15 | 4 | 3 | 607 |
| 2 | no | 1 | deflate | 199 | 22 | 106 | 225 | 9 | 19 | 4 | 3 | 633 |
| 2 | no | 10 | null | 202 | 23 | 104 | 229 | 128 | 18 | 49 | 25 | 811 |
| 2 | no | 1,000 | null | 197 | 22 | 102 | 224 | 16,100 | 300 | 7,200 | 2,800 | 20,100 |
| 2 | yes | 1 | null | 222 | 25 | 114 | 254 | | 23 | 5 | 4 | 686 |
| 2 | yes | 10 | null | 217 | 24 | 110 | 252 | 130 | 14 | 52 | 40 | 886 |
| 2 | yes | 1,000 | null | 219 | 24 | 112 | 253 | 19,100 | 100 | 7,400 | 5,300 | 24,600 |
| 2 | yes | 1,000 | deflate | 217 | 24 | 112 | 249 | 19,600 | 400 | 7,500 | 5,500 | 24,600 |
| 3 | no | 1 | null | 197 | 22 | 103 | 224 | | 16 | 4 | 3 | 606 |
| 3 | yes | 1 | null | 216 | 24 | 111 | 246 | | 17 | 5 | 4 | 660 |

- **Header:** the container is opened once to get the key-value metadata. This parses the text of
  the Avro schema and builds a schema object from it.
- **Table metadata:** the Iceberg schema and partition spec in that metadata.
- **Reader schema:** a second Avro schema, built from the partition type.
- **Second header:** the container is opened again with the reader schema. The text is parsed again
  and the two schemas are compared.
- **Blocks to values, resolve, values to serde, serde to structs:** every entry becomes a generic
  value tree, is matched with the reader schema, becomes a serde structure and then the struct the
  rest of the code uses.

"Resolve" and "blocks to values" are differences of two measurements, so small numbers there are
noise and an empty cell is below it. A stage of 1,000 entries keeps all its results in memory, which the
whole route does not. So these stages add up to more than the whole. For version 2, 1,000 entries
without compression are the numbers of version 3, which had the quieter run and the same entries.

**One entry costs 520 to 690 microseconds, and 90 % of that is schema handling. One more entry costs
19 to 24 microseconds,** about two thirds of it for building the value tree.

The manifests of the [planning benchmark](iceberg-dml-planning-2026-12-22.md) have four columns, two
of them with bounds:

| Entries | Whole | Planning on the release wheel, for one manifest |
|---:|---:|---:|
| 1 | 600 | 734 |
| 10 | 702 | 932 |
| 100 | 1,615 | 2,530 |
| 1,000 | 11,456 | 17,910 |

The route is 82 % of the fixed cost of planning a manifest. It is about 10 of the 18 to 22
microseconds that an entry costs there. That is half, and not the 70 % that the plan for this work
assumed. The rest is the planner: opening files, file tasks, evaluation of the bounds. From this I
expected that a codec without any cost would leave about 230 ms for `count_all` over 1,000 manifests
of 10, and 1,700 ms for `prune_files` over 10,000. [The result](#after) is better than that. The old
route evidently cost more inside the planner than in a loop over one manifest in memory.

Writing 10,000 entries took 481 to 557 ms.

## Design

The codec has two parts. `repark-avro` gets the container, the primitive encodings, a small model of
the writer schema, and typed sources for a field. It knows nothing about Iceberg.
`repark-iceberg-format` gets the schemas of manifests and manifest lists. The public functions keep
their names and signatures.

### Reading

1. **Open the container once.** The key-value metadata stays borrowed. An uncompressed block is
   decoded where it lies. A compressed one goes into a buffer that is reused for the next block.
2. **Build a plan from the writer schema.** The plan is a list of steps in the order of the file:
   read this field into that place, or skip a value of this type. A field is matched by name, with
   the same rules for characters that Avro does not allow as today, and then by its Iceberg field id.
   A required field that the file lacks, or a type that does not fit, becomes an error when the first
   entry is read, so a manifest without entries still opens as it does today.
3. **Keep the plan.** Manifests of one table repeat the same header text. A small cache maps the texts
   of the Avro schema, the table schema, the partition spec and the other header values to the plan and
   the parsed table metadata. The key is the whole text, so an entry can never be stale. The cache holds
   at most 64 plans and 4 MiB of text. It holds no manifest and no entry.
4. **Decode straight into the structs.** The partition tuple is written into a vector of the right
   length, in the order of the partition type. A bound is converted from the bytes in the block to its
   typed value. No value tree and no serde step remain.

What is still allocated for one entry: the path, the partition vector and its strings, the six maps,
strings in bounds, and the split offsets. All of them are part of `DataFile`.

An Avro block states how many entries it holds and how long it is. The reader checks both: a block
must end exactly where its last entry ends.

### Writing

1. **The schema text is a constant** for each version, with the partition fields in the middle.
2. **Entries are encoded from the structs** in the order of that schema.
3. **A block closes when it holds 16,000 bytes or more**, as `apache-avro` does it. Manifests stay
   uncompressed.
4. The 16 bytes of the sync marker are random, as today.

`apache-avro` keeps header keys in a hash map, so their order differs from file to file. There is no
order to reproduce. The new writer uses one fixed order, which is one of those that occur today.

### What others do

I read these sources on December 22, 2026.

- **Polars** has its own container reader for Iceberg. Its decoders walk the writer schema and take or
  skip each field, matched by field id. RePark does the same, but builds a plan once instead of walking
  the schema for every entry. It matches names before ids, so that it reads every file as before.
- **DuckDB** scans a manifest into its columnar vectors and builds entries from typed iterators. It
  keeps bounds as raw bytes. RePark's structs hold typed bounds, so it converts them while reading.
- **Iceberg Java** builds a read plan: pairs of position and reader in file order, plus constants for
  missing fields (`ValueReaders.buildReadPlan`). The plan here has the same shape. Java builds it for
  every file and calls readers through an interface. RePark keeps it and matches on an enum.

### The old route as the oracle

The generic route stays in the crate, compiled only for tests. The tests compare the two: the same
structs from the same bytes, the same bytes from the same structs, and an error of the same kind for
damaged input.

## After

Same host and method. The two routes are timed in one binary, one after the other. "Plan built" is the
first manifest with a new header text, "plan known" every later one. Microseconds:

| Version | Partitioned | Entries | Codec | Generic route | New, plan built | New, plan known |
|---|---|---:|---|---:|---:|---:|
| 1 | no | 1 | null | 529 | 74 | 4.1 |
| 1 | yes | 1 | null | 589 | 81 | 4.5 |
| 2 | no | 1 | null | 632 | 85 | 4.1 |
| 2 | no | 1 | deflate | 632 | 87 | 7.8 |
| 2 | no | 10 | null | 825 | 119 | 39 |
| 2 | no | 1,000 | null | 20,128 | 4,189 | 4,110 |
| 2 | no | 1,000 | deflate | 21,006 | 4,730 | 4,650 |
| 2 | yes | 1 | null | 680 | 93 | 4.6 |
| 2 | yes | 10 | null | 900 | 128 | 41 |
| 2 | yes | 1,000 | null | 23,184 | 4,400 | 4,313 |
| 3 | no | 1 | null | 624 | 84 | 4.2 |
| 3 | yes | 1 | null | 676 | 91 | 4.5 |
| 3 | yes | 1,000 | null | 22,815 | 4,394 | 4,307 |

One more entry with bounds on nine columns costs 4.1 to 4.4 microseconds, 4.6 to 4.9 with `deflate`. In a
second run with more load on the host, four of the twelve cells of 1,000 entries rose to between 5.3
and 6.7. The generic route rose by up to a sixth in the same cells.

A manifest list, in microseconds. The paths in it are random texts of up to 100 characters:

| Version | Manifests | Generic route | New |
|---|---:|---:|---:|
| 1 | 1,000 | 5,443 | 1,210 |
| 2 | 1,000 | 6,228 | 1,424 |
| 3 | 1,000 | 13,675 | 2,556 |
| 2 | 10,000 | 63,948 | 12,595 |

Writing 10,000 entries takes 14 to 15 ms. The generic route needed 464 to 533 ms in the same run.

### Planning

`plan_cells.py` on two release-profile wheels, built with the same command: `daf89bf88`, which has the
generic route, and `4712246c6`, which has the codec. Three rounds, the wheels in turn, sixteen processors by
affinity. Each number is the median of three medians of five repeats, in milliseconds. The one-minute
load was 22 to 45, from other builds on the host.

| Manifests | Entries each | Cell | Before | After | Spark 4.1.2 |
|---:|---:|---|---:|---:|---:|
| 1,000 | 1 | `count_all` | 730 | 42 | |
| 1,000 | 10 | `count_all` | 923 | 106 | 460 |
| 1,000 | 100 | `count_all` | 2,825 | 933 | |
| 100 | 1,000 | `count_all` | 1,931 | 947 | |
| 10,000 | 10 | `count_all` | 6,547 | 636 | 3,362 |
| 1,000 | 10 | `prune_files` | 931 | 115 | 459 |
| 10,000 | 10 | `prune_files` | 9,168 | 1,115 | 3,292 |
| 10,000 | 10 | `prune_manifests` | 29 | 14 | 147 |

The Spark column is from the [planning benchmark](iceberg-dml-planning-2026-12-22.md), measured earlier the
same day on this host. Planning in RePark is still on one thread.

### Targets

| Measure | Before | Target | Now |
|---|---:|---:|---:|
| Decode of a one-entry manifest in memory | 529 to 680 µs | at most 100 µs, 5 times faster | 74 to 93 µs with a new plan, 4.1 to 4.6 µs with a known one |
| One more entry with bounds on nine columns | 19.5 to 22.8 µs | at most 5 µs, 4 times faster | 4.1 to 4.4 µs, 4.7 to 5.2 times faster |
| `count_all`, 1,000 manifests of 10 | 923 ms | at most 250 ms | 106 ms |
| `prune_files`, 10,000 manifests of 10 | 9,168 ms | at most 2,500 ms | 1,115 ms |
| Write of 10,000 entries | 464 to 533 ms | no slower | 14 to 15 ms |

## Where the two routes differ

Everything the old route read, the new one reads to the same structs, with the exceptions below. Every
row has a test, except the block over 512 MiB, which I know from the source of `apache-avro`.

**Refused now.** The old route returned an answer, and it was wrong or incomplete:

| Input | Old route |
|---|---|
| A block that holds more entries than it claims, or claims none and holds some | Dropped the rest without a word. After a block that claims none it also dropped every later block |
| A file cut inside the count of its next block | Ended as if the file were complete |
| A last entry cut inside its block | Read missing strings and optional values as null |
| A 64-bit value in a 32-bit field, out of range | Wrapped it |
| A double in a float partition field | Rounded it |
| A list of integers in place of bytes | Converted it. No writer does this |

**Read now.** The old route refused these files:

| Input | Written by |
|---|---|
| Two partition fields with the same decimal type | Spark and Iceberg Java, which name the type at its second use |
| Two partition fields with the same fixed type | Iceberg Java, in the schema. See the note on fixed values below |
| A partition field of type UUID | Iceberg Java, as sixteen raw bytes |
| A field whose name differs but whose Iceberg field id matches | No known writer |
| An optional manifest list field without a union, in version 2 or 3 | No known writer |
| An empty block before other blocks | No known writer. The old route ended there |
| A schema that breaks an Avro rule the reader does not need, such as a default of the wrong type | No known writer |
| A block over 512 MiB | No known writer |

The first row matters to users: RePark could not open a table that Spark 4.1.2 had partitioned by two
columns of type `DECIMAL(9,2)`.

**Read differently.** If a file lists two partition fields of one type in another order than its
partition spec, the old route swapped their values. The new one goes by name. No known writer
produces such a file.

**Kept on purpose.** Iceberg Java 1.11.0 writes the file counts of a version 1 manifest list as
`added_files_count`, `existing_files_count` and `deleted_files_count`. RePark knows only the older names
there and reads the counts as unknown. The new route could find them by field id. It does not, because that would
change what RePark writes when it copies those rows into its next manifest list.

**Writing.** A decimal partition value that does not fit its type is an error. It used to be a panic.
`write_data_files_to_avro` returns the number of bytes it wrote, as documented. It used to return the
size of the last block. Nothing in RePark calls it.

## What today's writer gets wrong

The bytes are unchanged. Each of these needs a decision:

- **A UUID partition value is written as text.** Iceberg writes sixteen raw bytes. Iceberg Java 1.11.0
  cannot read a manifest with the text form.
- **Two partition fields with the same fixed type cannot be written.** The Avro type would be defined
  twice, and the writer refuses.
- **Two partition fields with the same decimal type define the Avro type twice.** Spark 4.1.2 reads such a
  table, and PyIceberg writes the same form. Stricter readers such as `fastavro` refuse it.

Iceberg Java 1.11.0 has a defect of its own: it writes a fixed partition value with a length in front,
which the Avro schema in the same file does not announce. Neither route can read that.

## The comparison of the two routes

Sizes of the runs in CI, and of one local run with 300 times as many seeds:

| Test | In CI | Local run |
|---|---:|---:|
| Generated manifests written by both routes: equal bytes, and each route reads both files | 442 with 3,219 entries | 133,021 with 1,000,754 entries |
| The same with `deflate` and `zstandard`, read by both | 442 | 133,021 |
| Manifests with changed writer schemas: fields added, removed, moved, widened, made optional | 354 | 106,413 |
| Generated manifest lists, written by both and read as each version | 450 | 135,000 |
| Changed bytes in blocks: refused, or read as before | 1,500 | 450,000 |
| Changed bytes in headers: no crash | 3,000 | 900,000 |
| Changed bytes in manifest lists | 2,400 | 720,000 |
| Fixtures in the repository | 54 manifests, 23 lists | the same |
| Files of Spark 4.1.2, Iceberg Java 1.11.0 and PyIceberg 0.12.0 made for this comparison | 21 and 10 of them are fixtures | 135 manifests, 96 lists |

Of the 135 foreign manifests 27 are read by the new route only, all because of the first or third row of
the table "Read now". For the Spark tables they belong to, 120 filtered queries gave the same counts
and sums as live Spark.

## Reproduce

In a copy of the vendored workspace, as [its provenance file](../../vendor/iceberg-rust/PROVENANCE.md#building-and-testing)
describes:

```sh
export CARGO_PROFILE_RELEASE_LTO=thin CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1
cargo test --release -p repark-iceberg-format --lib -- --ignored --nocapture --test-threads 1 codec_timing
MANIFEST_TIMING_FILES=a.avro:b.avro cargo test --release -p repark-iceberg-format --lib -- \
  --ignored --nocapture time_the_stages_on_given_files
MANIFEST_DIFFERENTIAL_SCALE=300 cargo test --release -p repark-iceberg-format --lib -- --nocapture differential
MANIFEST_DIFFERENTIAL_DIRS=table1:table2 cargo test --release -p repark-iceberg-format --lib -- \
  --ignored --nocapture both_routes_read_given_directories_alike
```

Planning, with the beds of the [planning benchmark](iceberg-dml-planning-2026-12-22.md#reproduce):

```sh
(cd python/repark && uvx maturin@1.14.1 build --release)
python python/repark-parity/bench/icescan/plan_cells.py --engine repark --cell prune_files --bed beds/m10000
```
