# Reading and writing manifests, December 22, 2026

A manifest is a small Avro file that lists data files. Planning reads one for every manifest that
the manifest list does not exclude. This document measures how RePark read and wrote manifests
through the generic `apache-avro` route, designs a codec for these two schemas, and measures again.

| Item | Value |
|---|---|
| Code measured first | `af4b486b4`, the vendored crates as they were before this change |
| Profile | `release` with thin LTO and one codegen unit, as RePark's published wheels |
| Host | 64 processors, 125 GB memory, shared with other builds. One idle core by affinity |
| Unit | microseconds, the median of 21 batches of about 20 ms |
| Input | manifests held in memory, written by RePark's own writer |

An entry of these inputs has a path of 105 characters and nine columns with sizes, counts and both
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
noise and an empty cell is below it. The two rows of 1,000 entries for version 2 without compression
repeat version 3, which writes the same bytes and had the quieter run.

**One entry costs 520 to 690 microseconds, and 90 % of that is schema handling. One more entry costs
19 to 24 microseconds,** two thirds of it for building the value tree.

The manifests of the [planning benchmark](iceberg-dml-planning-2026-12-22.md) have four columns, two
of them with bounds:

| Entries | Whole | Planning on the release wheel, for one manifest |
|---:|---:|---:|
| 1 | 600 | 734 |
| 10 | 702 | 932 |
| 100 | 1,615 | 2,530 |
| 1,000 | 11,456 | 17,910 |

The route is 82 % of the fixed cost of planning a manifest. It is about 10 of the 18 to 22
microseconds that an entry costs there, which is half and not the 70 % that the plan for this work
assumed. The other half is the planner: file tasks, evaluation of the bounds, and building and
dropping the maps of each entry. Reading the file, about 130 microseconds, is the rest of the fixed
cost. If decoding became free, `count_all` over 1,000 manifests of 10 would still take about 230 ms
and `prune_files` over 10,000 about 1,700 ms.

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
   at most 64 plans and 8 MiB of text. It holds no manifest and no entry.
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
  the schema for every entry, and falls back on names first because older RePark files need it.
- **DuckDB** scans a manifest into its columnar vectors and builds entries from typed iterators. It
  keeps bounds as raw bytes. RePark's structs hold typed bounds, so it converts them while reading.
- **Iceberg Java** builds a read plan: pairs of position and reader in file order, plus constants for
  missing fields (`ValueReaders.buildReadPlan`). The plan here has the same shape. Java builds it for
  every file and calls readers through an interface. RePark keeps it and matches on an enum.

### The old route as the oracle

The generic route stays in the crate, compiled only for tests. Every test compares the two: the same
structs from the same bytes, the same bytes from the same structs, and an error of the same kind for
damaged input.
