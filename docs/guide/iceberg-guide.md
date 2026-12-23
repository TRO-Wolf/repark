# Iceberg tables

Iceberg is not a bolt-on in repark: the engine owns an `iceberg-rust` fork
([ADR-0001](../adr/0001-own-iceberg-fork.md)) and the commit machinery — snapshots, MERGE, schema
evolution — sits underneath both SQL doors. This guide is about reaching it from Python.

**Which door.** Everything below runs through the **Spark door** — `ReparkSession` and
`spark.sql(...)`. The native `repark.sql` callable is a stock DataFusion session today with no
catalog configuration surface, so it is not the door for Iceberg work; see
[sql-doors.md](sql-doors.md) "Honest scope, today" and [STATUS.md](../../STATUS.md) for where that
stands.

## Nothing to configure, to start with

A bare session already has an Iceberg catalog: `spark_catalog`, in-memory, over a temporary
warehouse that is removed when the session stops.

```python
from repark import ReparkSession

spark = ReparkSession.builder.appName("iceberg").getOrCreate()
spark.range(3).write.saveAsTable("t")
spark.table("t").orderBy("id").show()
```

```text
+----+
| id |
+----+
| 0  |
| 1  |
| 2  |
+----+
```

Opt out with `repark.sql.autoMemoryCatalog=false` on the builder if you want an empty session.

`spark_catalog` is the session catalog, as in Spark, and it exists beside any catalog you
configure: a session with a `spark.sql.catalog.prod.*` block still has `spark_catalog`, and a
`spark.sql.catalog.spark_catalog.*` block of your own takes the auto catalog's place.

### The current catalog

A fresh session's current catalog is `spark_catalog` (namespace `default`), whatever other
catalogs are configured or registered. Registering a catalog — a builder block, a runtime
`conf.set` block, `register_memory_catalog` — makes it available and nothing else. Move the
current catalog the way Spark does:

- `spark.sql.defaultCatalog` on the builder picks the first current catalog; `spark.conf.set` /
  `spark.conf.unset` of the same key move it at runtime.
- `USE <catalog>`, `USE <catalog>.<namespace>` or `spark.catalog.setCurrentCatalog(...)` pin it.
  After a pin, setting or unsetting `spark.sql.defaultCatalog` no longer moves it.

A catalog other than `spark_catalog` starts with the empty namespace (`USE sc` answers `sc`,
`""`), so name the namespace: `USE sc.ns`, or two-part names `ns.t`. A default that names no
configured catalog builds, and its first use answers Spark's `[CATALOG_NOT_FOUND] The catalog
`nope` not found. …`.

`spark_catalog.ns.t` names the session catalog and no other. Before 2026-09-26 the first
registered catalog became the current catalog and `spark_catalog.…` names aliased to it; a table
written to `local.ns.t` is now reachable only as `local.ns.t`, exactly as in Spark (registry row
`CAT-CURRENT-CATALOG`).

## Catalogs

Five catalog kinds are recognized. Two are for AWS, two are for local work, one is not Iceberg at
all:

| `type` | What it is |
|---|---|
| `glue` | AWS Glue Data Catalog — the **primary** production catalog |
| `s3tables` | Amazon S3 Tables — the **secondary** one |
| `hadoop` | a local warehouse directory that sessions share, with each other and with Spark's `HadoopCatalog` |
| `memory` | repark's own in-process catalog over a warehouse directory: local development and tests, no AWS |
| `postgres` / `postgresql` / `jdbc` | a **non-Iceberg** JDBC read catalog; the config parses, engine-core registration is not implemented |

Anything else — `rest`, `hive`, a misspelling — refuses at `getOrCreate` naming the key,
the value it did not recognize, and the set it accepts:

```python
(
    ReparkSession.builder.appName("bad")
    .config("spark.sql.catalog.warehouse_only.type", "hive")
    .config("spark.sql.catalog.warehouse_only.warehouse", "/srv/warehouse")
    .getOrCreate()
)
```

```text
IllegalArgumentException: repark config error: spark.sql.catalog.warehouse_only.type /
repark.sql.catalog.warehouse_only.type has an unrecognized value 'hive' (expected 'glue',
's3tables', 'memory', 'hadoop', 'postgres', or 'jdbc')
```

With `type` set to `hadoop`, a new session finds the tables that are already in the warehouse, and an
open one reads what another session commits at its next statement. Two sessions can write one table:
the first commit of a version wins, and the other writer retries on top of it. A namespace is a
directory, so it takes no comment, properties or location, and neither does a table `LOCATION`. Use
`memory` for those. The table list of a `memory` catalog ends with its session. The cases that differ
from Spark are in the registry row `HADOOP-LOCAL-DISCOVERY-1`.

**`DROP TABLE` deletes the files of the table.** With `type` set to `hadoop` and a local warehouse, it
removes the directory `<warehouse>/<namespace>/<table>` and everything in it: data, metadata, history,
and any file that you put there yourself. It cannot be undone. `PURGE` does the same. Spark's Hadoop
catalog behaves this way too. Files outside that directory stay. RePark refuses to drop a table whose
directory leads out of the warehouse or holds another table (registry row `HADOOP-LOCAL-DROP-1`). The
other catalogs do not change: there a plain `DROP TABLE` keeps the data files.

### The conf keys

Catalogs are declared on the builder under `spark.sql.catalog.<name>.*`. The synonym
`repark.sql.catalog.<name>.*` is the same keyspace — mix the two spellings freely, but giving the
same property *different* values under both fails loud naming both keys rather than picking one.

| Key | Meaning |
|---|---|
| `spark.sql.catalog.<name>.type` | `glue` / `s3tables` / `hadoop` / `memory` / `postgres` |
| `spark.sql.catalog.<name>.catalog-impl` | the Java class-name spelling, if that is what your existing config carries; the suffix decides the kind |
| `spark.sql.catalog.<name>.warehouse` | warehouse location — **required** for `hadoop` and `memory`. For `glue` it places a table made in a database that has no location; without it that `CREATE TABLE` is refused, as Iceberg's Java Glue catalog refuses it |
| `spark.sql.catalog.<name>.table_bucket_arn` | S3 Tables' table-bucket ARN. If it is absent and `warehouse` holds an ARN, the ARN is carried across |
| `spark.sql.catalog.<name>.catalog_id` | Glue: the AWS account that owns the catalog (this is the key, not `glue.id`) |
| `spark.sql.catalog.<name>.uri` | Glue: an endpoint override |
| `spark.sql.catalog.<name>.io-impl` | accepted and **dropped** — the fork's `FileIO` is not pluggable by Java class name |
| anything else under `<name>.` | passed through verbatim to the storage layer (region, `s3.*` credentials, …). Secret-shaped keys are redacted in diagnostics |

A Glue catalog is therefore a type and, in most setups, a warehouse on the builder, plus
whatever your storage layer needs, which passes through untouched:

```python
spark = (
    ReparkSession.builder.appName("etl")
    .config("spark.sql.catalog.prod.type", "glue")
    .config("spark.sql.catalog.prod.warehouse", "s3://example-warehouse/prod/")
    .getOrCreate()
)
```

An S3 Tables catalog is the same shape with `type` set to `s3tables` and `table_bucket_arn` set to
your table bucket's ARN.

### Warehouse locations

Four location forms are accepted: `s3://`, `s3a://`, `file://`, and a bare **absolute**
filesystem path. `s3://` and `s3a://` are both real — repark does not normalize one into the
other, so paths round-trip under whichever scheme you configured.

Anything else refuses loudly rather than being silently treated as a local path:

```python
spark.register_memory_catalog("bad", "gs://example-warehouse/wh")
```

```text
AnalysisException: Error during planning: unsupported storage scheme `gs://` in location
`gs://example-warehouse/wh`: RePark selects a `FileIO` backend by scheme and supports `s3://`,
`s3a://`, `file://`, or a bare absolute filesystem path
```

…including the single-slash typo, which gets its own diagnosis:

```python
spark.register_memory_catalog("bad2", "s3:/example-warehouse/wh")
```

```text
AnalysisException: Error during planning: malformed storage location `s3:/example-warehouse/wh`:
a `:` before the first `/` looks like a mistyped URI scheme — did you mean `scheme://…`? RePark
supports `s3://`, `s3a://`, `file://`, or a bare absolute filesystem path
```

A relative path, or the empty string, refuses the same way.

## A local catalog you can actually run

Everything in the rest of this guide was executed against a local catalog with no AWS anywhere.
`register_memory_catalog(name, warehouse)` is the Python door for it; the `spark.sql.catalog.*`
config block above does the same thing declaratively.

```python
spark.register_memory_catalog("local", "/tmp/repark-warehouse")
spark.sql("CREATE NAMESPACE local.sales")
spark.sql(
    "CREATE TABLE local.sales.orders USING iceberg "
    "PARTITIONED BY (region) "
    "TBLPROPERTIES ('format-version' = '2') AS "
    "SELECT * FROM (VALUES (1, 'eu', 10.0), (2, 'us', 20.0)) AS t(id, region, amount)"
)
spark.sql("SELECT * FROM local.sales.orders ORDER BY id").show()
```

A namespace created without `LOCATION` still writes under that warehouse, at
`<warehouse>/sales/<table>` — the layout Spark's in-memory and Hadoop catalogs use. Pass
`LOCATION` on the table or the namespace to place it anywhere else. Unpartitioned CTAS from a parquet-read temp view conforms
Utf8View/BinaryView batches to the table schema (registry `CTAS-VIEW-1`).

```text
+----+--------+--------+
| id | region | amount |
+----+--------+--------+
| 1  | eu     | 10.0   |
| 2  | us     | 20.0   |
+----+--------+--------+
```

## Reading

Two spellings, and the difference between them matters:

```python
spark.table("local.sales.orders")                              # temp views win on a bare name
spark.read.format("iceberg").load("local.sales.orders")        # catalog table, never a temp view
```

Both return the same rows here. `spark.table` prefers a temp view when the name is unqualified,
which is what PySpark does; `format("iceberg").load(<name>)` resolves names only in the catalog,
so it cannot be shadowed by a same-named view — reach for it when a script creates views and reads
tables in the same namespace. An argument containing `/` is instead read as a path: an absolute
table location, or a `*.metadata.json` file in it.

## Writing

SQL DML works as you would expect, and `MERGE INTO` is repark's own executor rather than a
rewrite into something weaker:

```python
spark.sql("INSERT INTO local.sales.orders SELECT 3 AS id, 'eu' AS region, 30.0 AS amount")
spark.sql("UPDATE local.sales.orders SET amount = 11.0 WHERE id = 1")
spark.sql("DELETE FROM local.sales.orders WHERE id = 2")
spark.sql(
    "MERGE INTO local.sales.orders AS tgt "
    "USING (SELECT * FROM (VALUES (3, 'eu', 33.0), (4, 'us', 44.0)) AS s(id, region, amount)) AS src "
    "ON tgt.id = src.id "
    "WHEN MATCHED THEN UPDATE SET tgt.amount = src.amount "
    "WHEN NOT MATCHED THEN INSERT *"
)
spark.sql("SELECT * FROM local.sales.orders ORDER BY id").show()
```

```text
+----+--------+--------+
| id | region | amount |
+----+--------+--------+
| 1  | eu     | 11.0   |
| 3  | eu     | 33.0   |
| 4  | us     | 44.0   |
+----+--------+--------+
```

The DataFrame writers are there too. `df.write.format("iceberg").mode(...).saveAsTable(...)` takes
the familiar modes (`append` / `overwrite` / `error` / `errorifexists` / `ignore`), and the v2
`writeTo` builder carries `create()`, `createOrReplace()`, `replace()` and `append()`:

```python
new = spark.createDataFrame([(5, "us", 55.0)], ["id", "region", "amount"])
new.writeTo("local.sales.orders").append()
spark.sql("SELECT count(*) AS n FROM local.sales.orders").show()
```

```text
+---+
| n |
+---+
| 4 |
+---+
```

Writes into an existing table resolve columns **by name**, not by position.

### Partition overwrite

Static `INSERT OVERWRITE t PARTITION (k=v) SELECT …` replaces only the named identity
partitions (Iceberg `OverwriteFiles`). Dynamic `INSERT OVERWRITE t PARTITION (k) SELECT …`
and `writeTo(...).overwritePartitions()` replace only the partitions present in the source
(Iceberg `ReplacePartitions`). An empty dynamic overwrite refuses. Spark SQL default-STATIC
empty `PARTITION (k)` wipes; Spark `writeTo().overwritePartitions()` empty is a no-op;
RePark refuses. See registry
[DML-1](../spark-sql-iceberg-parity.md#dml-1--insert-overwrite--partition-).

### The write forms that refuse

Each refuses because the alternative would be silent data loss:

- **`TRUNCATE TABLE`** — first-class whole-table wipe (DML-C, 2026-08-30). Commits a new
  snapshot with `operation = delete`, zero live data files; `VERSION AS OF` the prior snapshot
  still reads the old rows. Registry row
  [DML-2](../spark-sql-iceberg-parity.md#dml-2--truncate-table).
  `TRUNCATE TABLE … PARTITION (…)` still refuses.

Whole-table `INSERT OVERWRITE` (no `PARTITION` clause) works.

`writeTo(...).overwrite(condition)` is Spark's overwrite by filter (U7 PR2, 2026-09-24):
the condition becomes an Iceberg row filter, the data files whose rows all match are
replaced, and the frame's rows are added in one `overwrite` snapshot. A data file that
matches only in part refuses (`Cannot delete file where some, but not all, rows match
filter`), as on Spark, so align the condition with the partitioning. The frame writes by
name. See registry
[EX-W2-1](../spark-sql-iceberg-parity.md#ex-w2-1--overwritecondition-refuses-where-spark-performs-the-conditional-overwrite--fixed-2026-09-24-u7-pr2).

## Time travel

Both the bare Spark spelling and the `FOR SYSTEM_*` spelling parse, over a snapshot id or a
branch / tag name:

```python
snaps = spark.sql(
    "SELECT snapshot_id FROM local.sales.orders.snapshots ORDER BY committed_at"
).collect()
first = snaps[0]["snapshot_id"]

spark.sql(f"SELECT * FROM local.sales.orders VERSION AS OF {first} ORDER BY id").show()
spark.sql(f"SELECT * FROM local.sales.orders FOR SYSTEM_VERSION AS OF {first} ORDER BY id").show()
```

```text
+----+--------+--------+
| id | region | amount |
+----+--------+--------+
| 1  | eu     | 10.0   |
| 2  | us     | 20.0   |
+----+--------+--------+
```

(Both statements print that; snapshot ids are per-commit, so yours will differ.)
`TIMESTAMP AS OF '<ts>'` / `FOR SYSTEM_TIME AS OF <ts>` are the time-keyed equivalents. Time travel
composes with `WHERE`, projections, CTEs, subqueries and joins, and a travelled relation can be the
source of a CTAS, a `MERGE … USING`, or an `INSERT … SELECT`.

The reader has the option form, honoured only on `format("iceberg")`:

```python
spark.read.format("iceberg").option("snapshot-id", str(first)).load(
    "local.sales.orders"
).orderBy("id").show()
```

Four options exist — `snapshot-id`, `as-of-timestamp`, `branch`, `tag` — and they are **mutually
exclusive**:

```text
AnalysisException: Iceberg time-travel reader options are mutually exclusive; got as-of-timestamp
and snapshot-id
```

`start-snapshot-id` / `end-snapshot-id` (incremental read) are not implemented. On the **write**
side a branch is targeted by name (`t.branch_b`, registry row
[REF-1](../spark-sql-iceberg-parity.md#ref-1--writing-to-a-branch-or-tag--fixed-2026-09-01-rp-5)).
A `branch` or `tag` writer option is ignored, as Spark ignores it: the write lands on main
(U7 PR2, 2026-09-24, row
[EX-W2-3](../spark-sql-iceberg-parity.md#ex-w2-3--optionoptions-with-a-branch-or-tag-key-refuse-where-spark-silently-writes-the-default-branch--fixed-2026-09-24-u7-pr2)).

## Metadata tables

Address them as `catalog.namespace.table.<suffix>`. Sixteen exist at pin `5e7b2e4`:

`snapshots` · `manifests` · `all_manifests` · `files` · `data_files` · `delete_files` ·
`all_files` · `all_data_files` · `all_delete_files` · `entries` · `all_entries` · `history` ·
`refs` · `metadata_log_entries` · `partitions` · `position_deletes` (schema only; scan
refuses until the fork ports `PositionDeletesBatchScan`)

```python
spark.sql(
    "SELECT snapshot_id, operation FROM local.sales.orders.snapshots ORDER BY committed_at"
).show()
```

```text
+---------------------+-----------+
| snapshot_id         | operation |
+---------------------+-----------+
| 5257164831836018923 | append    |
| 8267454960064748677 | append    |
| 5851461005167077229 | overwrite |
| 1955206084829184770 | delete    |
| 8414361259379819430 | overwrite |
| 6325637909470701385 | append    |
+---------------------+-----------+
```

Three things to know:

- **They are read-only.** Every write form — `INSERT` / `UPDATE` / `DELETE` / `MERGE` / CTAS /
  `TRUNCATE` / `CREATE VIEW` / `DROP` / `ALTER` — gets one diagnostic, registry row
  [MT-2](../spark-sql-iceberg-parity.md#mt-2--the-read-only-diagnostic-on-a-write-to-a-metadata-table):

  ```text
  AnalysisException: Error during planning: Iceberg metadata table `local.sales.orders.snapshots`
  is read-only — INSERT/UPDATE/DELETE/MERGE/CTAS/TRUNCATE/CREATE VIEW/DROP/ALTER targeting a
  metadata table is not supported
  ```

- **A real table wins.** If a table genuinely occupies the full path, it is read as a table, not
  reinterpreted as a metadata suffix.
- **Time travel does not compose with them** — registry row
  [MT-1](../spark-sql-iceberg-parity.md#mt-1--time-travel-composed-with-a-metadata-table). The base
  table `AS OF` a snapshot works; so does the metadata table on its own; the combination is out of
  scope and refuses.

They are also hidden from `SHOW TABLES` and `information_schema` while staying addressable by name
— a deliberate convergence with Spark and Trino, decided in
[ADR-0006](../adr/0006-hide-iceberg-metadata-tables-from-enumeration.md).

## Maintenance

Each procedure is documented on its own below. [The maintenance
runbook](#the-maintenance-runbook) is the order to run them in, and how often.

Seven procedures run through `CALL`. Six of them are maintenance and return Spark's full column
list; the seventh is adoption:

```python
spark.sql(
    "CALL local.system.register_table("
    "table => 'sales.sparkv3', "
    "metadata_file => '/tmp/repark-v3-1-spark-mor/metadata/v8.metadata.json')"
).show()
```

```text
+---------------------+--------------------+-----------------------+
| current_snapshot_id | total_records_count| total_data_files_count|
+---------------------+--------------------+-----------------------+
| 4803484336433650168 | 40                 | 4                     |
+---------------------+--------------------+-----------------------+
```

Those three numbers are the Spark-written format-v3 fixture this engine ships for CI
(`crates/repark-spark/tests/fixtures/v3-spark-mor/`). Live `SELECT` after the three
Puffin vectors apply is 37 rows.

That is how a table another engine already wrote — including a format-v3 table with Puffin
deletion vectors — becomes visible here. **Creating** one is a session opt-in
(`repark.sql.allowCreateFormatVersion3`, V3-2); the default CREATE is still format v2.
*(Corrected 2026-09-02, SCALE-v3: this line read "the engine still cannot create a v3 table",
which contradicted the `rewrite_data_files` note below.)* Hadoop
catalog pointers named `vN.metadata.json` register, read, and take a write: the next pointer
is `v(N+1).metadata.json` (registry `V3-ADOPT-1`, FIXED 2026-08-30, fork #235). S3 Tables
`register_table` refuses as a dated service gap (fork GAP_MATRIX row R126, #233; registry
`S3T-1`): the Iceberg REST register endpoint is not in the service mapping. Glue implements
it.

Six maintenance procedures return Spark's full column list:

```python
spark.sql("CALL local.system.rewrite_data_files(table => 'sales.orders')").show()
```

```text
+----------------------------+------------------------+-----------------------+-------------------------+----------------------------+
| rewritten_data_files_count | added_data_files_count | rewritten_bytes_count | failed_data_files_count | removed_delete_files_count |
+----------------------------+------------------------+-----------------------+-------------------------+----------------------------+
| 0                          | 0                      | 0                     | 0                       | 0                          |
+----------------------------+------------------------+-----------------------+-------------------------+----------------------------+
```

On a **format-v3** table this CALL now runs, keeps `_row_id` /
`_last_updated_sequence_number` unchanged (RP-4 / fork #243; registry `V3-LINEAGE-1` FIXED),
and drops deletion vectors scoped to rewritten files with a true
`removed_delete_files_count` (V3-5; registry `V3-DANGLE-1` FIXED).
Default CREATE is still format v2 unless the session sets
`repark.sql.allowCreateFormatVersion3`.

### Compacting position deletes

On a merge-on-read table every `MERGE`, `UPDATE` and `DELETE` leaves a position-delete file
behind, and scans get slower as they pile up. Ten sequential MERGEs of the same 200 ids into
a 1,000-row table leave ten delete files; this CALL folds them (measured, STATUS MW
scorecard). `rewrite_position_delete_files` merges them:

```python
spark.sql(
    "CALL local.system.rewrite_position_delete_files(table => 'sales.orders')"
).show()
```

```text
+------------------------------+--------------------------+-----------------------+-------------------+
| rewritten_delete_files_count | added_delete_files_count | rewritten_bytes_count | added_bytes_count |
+------------------------------+--------------------------+-----------------------+-------------------+
| 8                            | 1                        | 12104                 | 2110              |
+------------------------------+--------------------------+-----------------------+-------------------+
```

The row set is unchanged — compaction rewrites which files mask the deleted rows, never which
rows are masked. When there is nothing to compact you get four zeros rather than an error.

On a **format-v3** table whose delete files are already Puffin DVs this returns four zeros —
Spark's own answer, and there is nothing to convert. An upgraded table that still holds parquet
position deletes rewrites them to one DV per data file once the group meets Spark's
min-input-files floor of 5. *(B-MOR-3 FIXED 2026-09-03. SCALE-v3: a merge-on-read write on a v3
table writes one file-scoped Puffin deletion vector per touched data file, and 10 million rows
under 50 MERGEs measured 96 of them carrying 10,000,000 delete records, where the v2 twin grew
400 Parquet position-delete files.)*

Two differences from Spark are worth knowing before you port a maintenance job, and neither
changes what a query returns:

- repark and Spark both wait for 5 delete files in a group before compacting
  (RP-1 / fork F-1 retired [MOR-1](../spark-sql-iceberg-parity.md#mor-1--rewrite_position_delete_files-compacts-below-sparks-min-input-files-floor)).
- RePark-owned `MERGE` honors `write.delete.granularity` (`file` / `partition`). The unset
  default is `file`, matching Spark
  ([MOR-2](../spark-sql-iceberg-parity.md#mor-2--merge-on-read-delete-files-are-partition-granularity-where-sparks-default-is-per-file)).
  SQL `DELETE`/`UPDATE` that go through the fork `TableProvider` still group by partition
  and ignore the property. The MW-7 scale numbers and the runbook's delete-file arithmetic
  were measured at `'partition'` (the engine's implicit MERGE layout before MW-9).

### Compacting manifests

Every commit writes a manifest, so a table that is appended to or merged into often ends up with
hundreds of small ones, and every scan reads the whole manifest list first. `rewrite_manifests`
re-groups the entries into fewer manifests without touching a single data file:

```python
spark.sql("CALL local.system.rewrite_manifests(table => 'sales.orders')").show()
```

```text
+---------------------------+-----------------------+
| rewritten_manifests_count | added_manifests_count |
+---------------------------+-----------------------+
| 5                         | 1                     |
+---------------------------+-----------------------+
```

The live file set is identical before and after — a re-grouped entry keeps its original snapshot
id and sequence numbers, which is what keeps merge-on-read deletes and incremental scans correct.
When there is nothing to re-group you get two zeros and no new snapshot, exactly as Spark does.

Four things to know before you port a maintenance job:

- **Only the current partition spec is rewritten by default.** Manifests written under an
  older spec are kept as they are. That is Spark's default too; pass `spec_id` to rewrite
  another spec's manifests instead.
- **`spec_id` selects the rewritten spec**, and an id the table does not have raises
  `Invalid spec id`. `use_caching` is accepted and does nothing — it tunes Spark's own
  DataFrame cache — but it takes a boolean literal here, where Spark also accepts a quoted
  `'true'`
  ([MANIFEST-2](../spark-sql-iceberg-parity.md#manifest-2--rewrite_manifests-refused-spec_id-use_caching-is-accepted-and-does-nothing)).
- **Delete manifests are rewritten in the same commit.** A leg with a single at-target
  manifest is kept rather than rewritten one to one, so a table quiet on both legs answers
  two zeros and commits nothing
  ([MANIFEST-1](../spark-sql-iceberg-parity.md#manifest-1--rewrite_manifests-rewrote-data-manifests-only-spark-rewrites-delete-manifests-too--fixed-2026-09-20-ice-rm-deletes-1)).
- **On a table whose manifests are individually larger than
  `commit.manifest.target-size-bytes`, `added_manifests_count` will not match Spark's**, because
  the two engines split the entries over a different number of manifests
  ([MANIFEST-3](../spark-sql-iceberg-parity.md#manifest-3--above-the-manifest-target-size-rewrite_manifests-writes-a-different-number-of-manifests)).
  `rewritten_manifests_count` matches, and so does the row set. At the 8 MB default both engines
  write one manifest and the counts are identical.

`expire_snapshots` and `rollback_to_snapshot` are the other two, and `expire_snapshots` returns
Spark's full six-column result:

```python
spark.sql(
    "CALL local.system.expire_snapshots(table => 'sales.orders', retain_last => 5)"
).show()
```

```text
+--------------------------+-------------------------------------+--------------------------------------+
| deleted_data_files_count | deleted_position_delete_files_count | deleted_equality_delete_files_count  |
+--------------------------+-------------------------------------+--------------------------------------+
| 4                        | 2                                   | 0                                    |
+--------------------------+-------------------------------------+--------------------------------------+
```

(plus `deleted_manifest_files_count`, `deleted_manifest_lists_count` and
`deleted_statistics_files_count`.) On a merge-on-read table the three-way split matters: the
position-delete files are counted separately rather than folded into the data-file total.

### Removing orphan files

Files that no snapshot references — an aborted write, a crashed job — are invisible to Iceberg and
cost storage forever. `remove_orphan_files` finds them.

**It is the only procedure here that destroys data, and its defaults are Spark's: a bare
call deletes everything older than three days. Pass `dry_run => true` to list first.**

```python
spark.sql(
    "CALL local.system.remove_orphan_files("
    "table => 'sales.orders', older_than => TIMESTAMP '2026-08-18 00:00:00', "
    "dry_run => true)"
).show()
```

```text
+-----------------------------------------------+
| orphan_file_location                          |
+-----------------------------------------------+
| s3://bucket/sales/orders/data/00003-abc.parquet|
+-----------------------------------------------+
```

That call **listed** those files. It did not delete them, because it passed
`dry_run => true`. Both defaults are Spark's, like-for-like:

- **`older_than` defaults to `now - 3 days`**, exactly as on Spark
  ([ORPHAN-1](../spark-sql-iceberg-parity.md#orphan-1--remove_orphan_files-defaults-older_than-to-three-days-like-spark-retired-2026-09-22)).
  The old required-cutoff refusal is retired: a bare call runs.
- **`dry_run` defaults to false**, exactly as on Spark
  ([ORPHAN-2](../spark-sql-iceberg-parity.md#orphan-2--remove_orphan_files-deletes-by-default-like-spark-retired-2026-09-22)).
  A bare call DELETES. Read the listing first, then arm it:

```python
spark.sql(
    "CALL local.system.remove_orphan_files("
    "table => 'sales.orders', older_than => TIMESTAMP '2026-08-18 00:00:00', "
    "dry_run => false)"
).show()
```

Leaving `dry_run` out deletes too — that is Spark's default, and `dry_run => false` only says
so out loud. `dry_run` takes a boolean literal. A quoted `'false'` refuses rather than being
read as false, so a typo cannot arm the deletion.

One rule is **not** a repark invention: an `older_than` less than 24 hours in the past refuses,
because a short interval can delete files an in-flight commit has written but not yet referenced.
Apache Spark enforces the same floor for the same reason.

If some files cannot be deleted, the call fails and says how many — it never reports a partial
delete as a success.

### Maintenance on Glue and S3 Tables

These procedures run against every catalog, including Glue and S3 Tables.

**On S3 Tables, expect an occasional commit conflict and retry it.** The service runs its own
compaction and snapshot expiry, which commits alongside yours. When the service rewrites a file
that one of your in-flight position deletes refers to, Iceberg's validation catches it and the
commit fails. That is the concurrency control working. Your table is not damaged, and re-running
the procedure is the correct response. The acceptance helper retries a commit conflict a
bounded number of times (three) and records the retry count.

**Scratch tables keep S3 Tables automatic snapshot management on.** Do not add a branch, a tag,
or a `history.expire.*` property on those tables. The engine's `expire_snapshots` and the
service's expiry may run at the same time. MW-10 records the snapshot log before and after
the engine's expire, and whether the two disagree on the table's current snapshot.
Measured 2026-08-30 ([run 33333274383](https://github.com/TRO-Wolf/repark/actions/runs/33333274383), green): with automatic snapshot management left on, the engine's expire removed the CTAS snapshot — present in the before-expire log, absent after — the live row set was unchanged, and no retry budget was exhausted.

Anything else refuses and lists what is supported, rather than pretending:

```text
UnsupportedOperationException: This feature is not implemented: CALL
system.migrate is not supported. Supported procedures: expire_snapshots, register_table,
rewrite_data_files, rewrite_manifests, remove_orphan_files, rewrite_position_delete_files,
rollback_to_snapshot.
```

### The maintenance runbook

Table management is one scheduled cycle, not six separate procedures. **Every number in this
section is format v2 unless it says v3**, because the two formats do not carry the same delete
files: v2 writes Parquet position deletes, v3 writes Puffin deletion vectors, and the cycle
behaves differently on each. Run the whole cycle behind your merge workload, in this order:

1. Your merge workload runs: `MERGE`, `UPDATE`, `DELETE`.
2. `rewrite_position_delete_files` folds the position deletes to one file per partition.
3. `rewrite_data_files` compacts the data files those merges fanned out.
4. `rewrite_manifests` re-groups the manifests the first two steps churned.
5. `expire_snapshots` drops every snapshot older than your cutoff.
6. `remove_orphan_files` with `dry_run => true` lists what no snapshot references.
7. `remove_orphan_files` with the default (or `dry_run => false`) deletes that listing, once
   you have read it.

Each step is one task in an Airflow DAG. The block below is **steps 2 to 6**. Step 1 is your
merge workload. Step 7 is the same orphan call without `dry_run => true` — the default
deletes.

```python
from datetime import UTC, datetime, timedelta

CATALOG = "local"
TABLE = "sales.orders"
now = datetime.now(UTC)
# `expire_snapshots` deletes every snapshot older than this cutoff. The cutoff IS your
# time-travel window. Set it to the oldest instant you must still be able to read.
EXPIRE_CUTOFF = (now - timedelta(days=7)).strftime("TIMESTAMP '%Y-%m-%d %H:%M:%S'")
# `remove_orphan_files` refuses a cutoff under 24 hours old. Three days clears that floor.
ORPHAN_CUTOFF = (now - timedelta(days=3)).strftime("TIMESTAMP '%Y-%m-%d %H:%M:%S'")

MAINTENANCE_CYCLE = [
    f"CALL {CATALOG}.system.rewrite_position_delete_files(table => '{TABLE}')",
    f"CALL {CATALOG}.system.rewrite_data_files(table => '{TABLE}')",
    f"CALL {CATALOG}.system.rewrite_manifests(table => '{TABLE}')",
    f"CALL {CATALOG}.system.expire_snapshots(table => '{TABLE}', "
    f"older_than => {EXPIRE_CUTOFF}, retain_last => 1)",
    f"CALL {CATALOG}.system.remove_orphan_files(table => '{TABLE}', "
    f"older_than => {ORPHAN_CUTOFF}, dry_run => true)",
]

for statement in MAINTENANCE_CYCLE:
    spark.sql(statement).show()
```

**On a format-v3 table the first CALL is a no-op when every delete file is already a Puffin
DV** — four zeros, vectors stay
([B-MOR-3](../spark-sql-iceberg-parity.md#b-mor-3--rewrite_position_delete_files-refuses-live-puffin-deletion-vectors)
FIXED 2026-09-03). Keep it in the list: an upgraded table that still holds parquet position
deletes converts them to one DV per data file once the group meets Spark's min-input-files
floor. `rewrite_data_files` still reclaims the DVs themselves. Measured at 10 million rows and 50
MERGEs on v3: 496 data files and 96 deletion vectors in, `rewritten_data_files_count` 496,
`removed_delete_files_count` **96**, and 144 data files with **zero** delete files and **zero**
delete records out
([SCALE-v3 §3.4](../../task/ledgers/archive/2026-09/2026-09-02-scale-v3-mw7-ledger.md)).

**Always pass `older_than` to `expire_snapshots`.** Without it the engine falls back to the
table's `history.expire.max-snapshot-age-ms`. That property defaults to **5 days**. It is a
time-travel default, not a maintenance one. The cycle then keeps five days of every file it
replaced. On a table younger than five days it reclaims nothing at all. Measured on a 6,000-row
merge-on-read table: three cycles with no cutoff each answered six zeros. The warehouse grew
**544 kB → 3,266 kB (6.0×)**
([MW-8 §3](../../task/ledgers/archive/2026-08/2026-08-24-mw-8-maintenance-runbook-ledger.md#3-measurements-the-expire-cutoff-and-the-idle-cycle-2026-08-24)).
The runbook itself then produces the growth the `expire_snapshots` rule below warns about.

**The cutoff is your time-travel window, so pick it before you schedule the cycle.** A cycle
reclaims only what is older than the cutoff. `retain_last => 1` is a floor, not a cap. It keeps
the current snapshot and nothing else, so it never softens the cutoff. The block computes `now`
once, at the top. So a cycle reclaims what earlier cycles left, never what it just wrote.
Measured through this block on the same table. A seven-day window reclaimed nothing. It left
[time travel](#time-travel) intact. A zero window destroyed most of the history — the exact survivor count depends on the
cutoff literal's second-granularity truncation, so it is not a stable number. Time
travel to the snapshot the CTAS wrote then failed with `unknown Iceberg snapshot id`. A cutoff
one day in the future reclaimed 48 data files, 12 delete files, 39 manifests and 11 manifest
lists. It left one snapshot
([MW-8 §3](../../task/ledgers/archive/2026-08/2026-08-24-mw-8-maintenance-runbook-ledger.md#3-measurements-the-expire-cutoff-and-the-idle-cycle-2026-08-24)).

**The order is load-bearing on v2.** Fold the delete files before you compact the data. At 50
merges of debt, step 2 read 400 delete files and left 8, so step 3 read 8. Reverse the two and
the expensive step reads 50 times the delete files
([MW-7 §6.2](../../task/ledgers/archive/2026-08/2026-08-24-mw-7-scale-measurement-ledger.md#6-what-the-numbers-set-as-mw-8s-runbook-defaults)).
**On v3 the ordering question does not arise:** step 2 refuses and step 3 does the whole reclaim
([SCALE-v3 §3.4](../../task/ledgers/archive/2026-09/2026-09-02-scale-v3-mw7-ledger.md)).

**Run the cycle every 10 merges. Treat 20 merges as the ceiling.** On v2, scans cross 2× the
compacted control at 19.6 merges, and merge 20 already measures 2.05×. At 10 merges every probe
still sits at or below the control. The ceiling tolerates about 2× degradation. It does not hold
you under it
([MW-7 §6.1](../../task/ledgers/archive/2026-08/2026-08-24-mw-7-scale-measurement-ledger.md#6-what-the-numbers-set-as-mw-8s-runbook-defaults)).
**On v3 the same crossing sits later:** the partition probe passes 2× between merge 30 (1.88×)
and merge 40 (2.18×), the point probe between merge 40 (2.41×) and merge 50 (2.69×). A
10-merge cadence is still the safe recommendation; on v3 it is a conservative one
([SCALE-v3 §3.5](../../task/ledgers/archive/2026-09/2026-09-02-scale-v3-mw7-ledger.md)).

**Trigger on the delete-file count where your platform reports it.** A scan opens delete files,
so the file count is the closer proxy for what the debt costs. The same 2× crossing sits at
about 157 delete files **on v2**. That number is the `'partition'` layout MW-7 measured (8
partitions, one delete file per partition per MERGE). **On v3 a delete-file count is not a debt
trigger at all:** a deletion vector is file-scoped and rewritten in place, so the count climbs
to the number of data files carrying deletes and then stops — 96 of them at 10 million rows and
50 MERGEs, where the same workload on v2 reached 400. Trigger on the delete RECORDS or on the
data-file count there
([SCALE-v3 §3.1](../../task/ledgers/archive/2026-09/2026-09-02-scale-v3-mw7-ledger.md)).
Unset `write.delete.granularity` is now `file`
([MOR-2](../spark-sql-iceberg-parity.md#mor-2--merge-on-read-delete-files-are-partition-granularity-where-sparks-default-is-per-file)),
so an unset table grows one delete file per touched data file. Set `'partition'` to keep
the measured arithmetic. A merge count stops meaning anything once the merge size
changes. The file count keeps its meaning.

**Never skip `expire_snapshots`.** Until it runs, every file the rewrites replaced stays
reachable from the snapshot that wrote it. One measured copy-on-write warehouse held 14,782 MB
for a 342 MB table. That is **43×**. The measured cycle took it back to 342 MB. It used a cutoff
one day in the future with `retain_last => 1`. That expires every snapshot but the head, and it
takes all time travel with it
([MW-7 §6.3](../../task/ledgers/archive/2026-08/2026-08-24-mw-7-scale-measurement-ledger.md#6-what-the-numbers-set-as-mw-8s-runbook-defaults),
[§4.4](../../task/ledgers/archive/2026-08/2026-08-24-mw-7-scale-measurement-ledger.md#44-the-maintenance-sequence-at-50-merges-of-debt)).
A production window is a trade against that. A window of zero is not a trade.

**`rewrite_manifests` and the orphan dry run are cheap, so run both every cycle.** They cost
0.4 s and 0.1 s at 50 merges of debt. `rewrite_manifests` cut the manifest list from 25,665 to
3,659 bytes, and every reader opens that file first
([MW-7 §6.4](../../task/ledgers/archive/2026-08/2026-08-24-mw-7-scale-measurement-ledger.md#6-what-the-numbers-set-as-mw-8s-runbook-defaults)).

**The orphan step is a net that lags by a day.** `older_than` must be at least 24 hours in the
past, which is Apache Spark's floor too. So a cycle never sees the orphans that the same cycle's
`expire_snapshots` just created. Step 6 catches yesterday's cycle, not today's. A dry run that
lists nothing on a young warehouse is not a clean bill of health
([ORPHAN-1](../spark-sql-iceberg-parity.md#orphan-1--remove_orphan_files-defaults-older_than-to-three-days-like-spark-retired-2026-09-22)).

**Budget the cycle at about 2.5 minutes on v2** for a 10-million-row merge-on-read table
carrying 50 merges of debt
([MW-7 §6.5](../../task/ledgers/archive/2026-08/2026-08-24-mw-7-scale-measurement-ledger.md#6-what-the-numbers-set-as-mw-8s-runbook-defaults)).
**Budget about 6 minutes on v3** (353.9 s measured on the same shape): the reclaim that v2
splits across two procedures happens inside `rewrite_data_files`
([SCALE-v3 §3.4](../../task/ledgers/archive/2026-09/2026-09-02-scale-v3-mw7-ledger.md)).

#### What the cycle cannot reclaim

**A cycle reclaims a delete-laden file only when one delete file covers it alone.** Since
2026-09-02 a correctly sized data file whose rows are deleted IS a rewrite candidate: the
delete file naming it carries exact, equal `file_path` bounds, the delete-ratio clause counts
it, the rewrite drops the dead rows, and the delete file dies with the data file it named.
Registry row
[RDF-1](../spark-sql-iceberg-parity.md#rdf-1--rewrite_data_files-never-selects-a-delete-laden-file-so-its-dead-rows-are-retained-forever).
**What still is not reclaimed:** one delete file that names TWO OR MORE data files — the shape
`write.delete.granularity = 'partition'` produces whenever a partition holds several data
files. Its `file_path` bounds are unequal, so it is not file-scoped, the ratio clause cannot
see it, and neither it nor the files it covers are selected. The fix for that residue is fork
ask F-16.

Here is what you see after a cycle on **v2**, so you do not go looking for a fault. A
merge-on-read table still reads at **2.02×** the compacted copy-on-write control on a point
predicate. On a partition predicate it reads at **2.45×**. It still holds **1.90×** the
control's live bytes
([MW-7 §4.3](../../task/ledgers/archive/2026-08/2026-08-24-mw-7-scale-measurement-ledger.md#43-mor-against-the-cow-control--what-merge-on-read-costs-on-read),
[§4.4](../../task/ledgers/archive/2026-08/2026-08-24-mw-7-scale-measurement-ledger.md#44-the-maintenance-sequence-at-50-merges-of-debt)).
Every answer is correct at every point, and nothing fails. Cadence bounds how far a scan
degrades between cycles. Those figures were measured before RDF-1 landed, on a
`partition`-granularity shape whose delete files span several data files — the residue above —
so they still stand for that shape.

**On v3 there is nothing left to look for.** The same 10-million-row workload ends the cycle at
**zero delete files and zero delete records**, and the table reads the point predicate at
**0.61×** the copy-on-write control rather than above it. A deletion vector is file-scoped, so
the residue this section describes cannot form
([SCALE-v3 §3.4, §3.5](../../task/ledgers/archive/2026-09/2026-09-02-scale-v3-mw7-ledger.md)).

#### Retrying a step

Retry the step that failed. Do not restart the cycle. Two failures here are expected rather than
exceptional.

**On S3 Tables, a step can fail on a commit conflict.** "Maintenance on Glue and S3 Tables" above
says why that is the concurrency control working rather than damage. Retry that step.

**Step 4 answers zeros on an idle cycle.** When steps 2 and 3 rewrote nothing and the
manifests are already compact, `rewrite_manifests` answers `0, 0` and commits nothing, exactly
as Apache Spark does
([MANIFEST-1](../spark-sql-iceberg-parity.md#manifest-1--rewrite_manifests-rewrote-data-manifests-only-spark-rewrites-delete-manifests-too--fixed-2026-09-20-ice-rm-deletes-1)).
You reach this by running the cycle twice with no merges in between. A retry after a successful
cycle does exactly that.

#### Porting a Spark maintenance DAG

One edit is hygiene, not a divergence: pass `expire_snapshots` an explicit `older_than`, as the
block above does. Spark defaults the cutoff to the same five-day window, so a Spark DAG without
the argument keeps five days of history there too.

`remove_orphan_files` needs no edit: its defaults are Spark's since 2026-09-22 — a bare
call deletes everything older than three days, and `dry_run` takes a boolean literal
([ORPHAN-1](../spark-sql-iceberg-parity.md#orphan-1--remove_orphan_files-defaults-older_than-to-three-days-like-spark-retired-2026-09-22),
[ORPHAN-2](../spark-sql-iceberg-parity.md#orphan-2--remove_orphan_files-deletes-by-default-like-spark-retired-2026-09-22),
both retired).

Two edits are divergences, and neither of them changes what a query returns:

- `rewrite_manifests` takes a boolean literal for `use_caching` where
  Spark also casts a quoted `'true'`
  ([MANIFEST-2](../spark-sql-iceberg-parity.md#manifest-2--rewrite_manifests-refused-spec_id-use_caching-is-accepted-and-does-nothing)).
- `added_manifests_count` diverges from Spark's above `commit.manifest.target-size-bytes`
  ([MANIFEST-3](../spark-sql-iceberg-parity.md#manifest-3--above-the-manifest-target-size-rewrite_manifests-writes-a-different-number-of-manifests)).
  The rewritten count matches, and so does the row set.

## Listing what is there

`SHOW NAMESPACES` lists the session's current catalog — set it with `USE <catalog>` first, or
ride the `spark_catalog` build default; the explicit `IN` form keeps working (registry row
[NS-1](../spark-sql-iceberg-parity.md#ns-1--show-namespaces-without-in--from-requires-an-explicit-catalog--fixed-2026-09-20),
fixed 2026-09-20):

```python
spark.sql("USE local")
spark.sql("SHOW NAMESPACES IN local").show()
```

```text
+-----------+
| namespace |
+-----------+
| sales     |
+-----------+
```

`SHOW TABLES IN …` answers Spark's `(namespace, tableName, isTemporary)` shape: the bare form
lists the current namespace, `IN` takes a namespace or `catalog.namespace` (catalog-first, like
`USE`), and a missing explicit namespace refuses `SCHEMA_NOT_FOUND`. Temp views are not listed
(registry row
[ST-1](../spark-sql-iceberg-parity.md#st-1--show-tables-in--is-unimplemented--fixed-2026-09-20),
fixed 2026-09-20; the facade catalog API remains a working route):

```python
print([t.name for t in spark.catalog.listTables("local.sales")])
```

```text
['orders']
```

On a shared Glue catalog or table bucket your role may not be allowed to list every namespace. The
session starts anyway. In a namespace that refuses, a table works by its name if the role may load it,
and only a statement that lists the namespace fails, with the service's reason. After the permission is
granted, the next listing works in the same session. The role still needs the permission to list the
namespaces themselves (`glue:GetDatabases`, `s3tables:ListNamespaces`).

Nested `SHOW NAMESPACES IN catalog.namespace` still refuses — registry row
[NS-2](../spark-sql-iceberg-parity.md#ns-2--nested-show-namespaces-in-catalognamespace-is-refused).

## The registry sections that govern Iceberg

Everything above that refuses has a row. These are the sections to read before promising a
migration:

| Section | Covers |
|---|---|
| [§2.1 Iceberg metadata tables](../spark-sql-iceberg-parity.md#21-iceberg-metadata-tables) | MT-1, MT-2, F-V4-1 |
| [§2.2 Snapshot-ref DDL (`BRANCH` / `TAG`)](../spark-sql-iceberg-parity.md#22-snapshot-ref-ddl-branch--tag) | REF-1, REF-2 |
| [§2.3 DML statement forms](../spark-sql-iceberg-parity.md#23-dml-statement-forms) | DML-1 … DML-5 (including [DML-5](../spark-sql-iceberg-parity.md#dml-5--serializable-merge-conflict-detection-breadth): serializable DML conflict validation scoped to the statement's own target predicate since 2026-09-17, except a plain-`WHERE` UPDATE) |
| [§2.4 Namespace and table listing statements](../spark-sql-iceberg-parity.md#24-namespace-and-table-listing-statements) | NS-1, NS-2, ST-1 |

The registry is authoritative. Where this guide and a row disagree, the row wins.

## See also

- [sql-doors.md](sql-doors.md) — which `sql()` reaches a catalog, and why there are two.
- [session-and-conf.md](session-and-conf.md) — how builder config differs from a live `conf.set`.
- [ADR-0001](../adr/0001-own-iceberg-fork.md) — why repark owns an `iceberg-rust` fork.
- [ADR-0006](../adr/0006-hide-iceberg-metadata-tables-from-enumeration.md) — why `$`-suffixed
  metadata tables are hidden from enumeration.
- [../design/sql-doors.md](../design/sql-doors.md) — the settled design of the native door's
  Iceberg DDL vocabulary, for what is coming rather than what is here.
- [../spark-sql-iceberg-parity.md](../spark-sql-iceberg-parity.md) — the divergence registry.
