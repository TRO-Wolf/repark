from __future__ import annotations

from itertools import product
from typing import NamedTuple

type Step = str | tuple[str, ...]

COLUMNS = (
    "(id INT, v DOUBLE, amt DECIMAL(10,2), name STRING, p STRING, d DATE, ts TIMESTAMP) "
    "USING iceberg"
)
SEED = (
    "INSERT INTO {T} VALUES "
    "(1, 1.5D, 10.10, 'alpha', 'a', DATE'2024-01-01', TIMESTAMP'2024-01-01 01:02:03.123456'), "
    "(2, 2.5D, 20.20, 'beta', 'b', DATE'2024-01-02', TIMESTAMP'2024-01-02 02:02:03'), "
    "(3, NULL, NULL, NULL, NULL, NULL, NULL), "
    "(4, CAST('NaN' AS DOUBLE), -4.40, 'alps', 'a', DATE'1969-12-31', "
    "TIMESTAMP'1969-12-31 23:59:59.5'), "
    "(5, -0.0D, 0.00, '', 'c', DATE'2024-02-29', TIMESTAMP'2024-01-02 23:59:59.999999'), "
    "(6, 6.25D, 99999999.99, 'éclair', 'c', DATE'2024-12-31', TIMESTAMP'2024-01-01 05:00:00')"
)
SOURCE = (
    "CREATE TABLE {S} " + COLUMNS,
    "INSERT INTO {S} VALUES "
    "(1, 100D, 1.00, 'alpha', 'a', DATE'2024-01-01', TIMESTAMP'2024-01-01 01:02:03'), "
    "(2, 200D, 2.00, 'gone', 'b', DATE'2024-01-02', TIMESTAMP'2024-01-02 02:02:03'), "
    "(90, 900D, 9.00, 'new', 'z', DATE'2025-01-01', TIMESTAMP'2025-01-01 00:00:00'), "
    "(91, NULL, NULL, 'newer', 'a', NULL, NULL)",
)
RANGE = (
    "SELECT CAST(id AS INT) AS id, CAST(id AS DOUBLE) / 4 AS v, "
    "CAST(id AS DECIMAL(10,2)) AS amt, concat('n', CAST(id AS STRING)) AS name, "
    "CASE WHEN id % 3 = 0 THEN 'a' WHEN id % 3 = 1 THEN 'b' ELSE 'd' END AS p, "
    "date_add(DATE'2024-03-01', CAST(id % 3 AS INT)) AS d, "
    "CAST(date_add(DATE'2024-03-01', CAST(id % 3 AS INT)) AS TIMESTAMP) AS ts FROM range({R})"
)
UPSERT = (
    "WHEN MATCHED AND q.name = 'gone' THEN DELETE "
    "WHEN MATCHED THEN UPDATE SET v = q.v, amt = t.amt + q.amt "
    "WHEN NOT MATCHED THEN INSERT *"
)
SHIFTED = "(SELECT id + 500 AS id, v, amt, name, p, d, ts FROM {S})"
SWEEP = "WHEN NOT MATCHED BY SOURCE AND t.id < 10 THEN UPDATE SET name = 'unmatched'"
LAYOUTS = {
    "plain": "",
    "identity": "PARTITIONED BY (p)",
    "bucket": "PARTITIONED BY (bucket(4, id))",
    "truncate": "PARTITIONED BY (truncate(2, name))",
    "days": "PARTITIONED BY (days(ts))",
    "mixed": "PARTITIONED BY (p, bucket(2, id))",
}
MODES = {"cow": "copy-on-write", "mor": "merge-on-read"}
DYNAMIC = "spark.sql.sources.partitionOverwriteMode"


class Scenario(NamedTuple):
    """One table, the statements that prepare its source, and one recorded step per statement."""

    name: str
    steps: tuple[Step, ...]
    setup: tuple[str, ...] = SOURCE
    door: str = "spark"
    partitions: int = 1


def select(first: int, last: int) -> str:
    """Return a query that generates one row per number in the range."""
    return RANGE.replace("{R}", f"{first}, {last}")


def properties(version: int, mode: str, extra: str = "") -> str:
    """Return the table properties that fix the format version and all three write modes."""
    value = MODES[mode]
    return (
        f"TBLPROPERTIES ('format-version'='{version}', 'write.delete.mode'='{value}', "
        f"'write.update.mode'='{value}', 'write.merge.mode'='{value}'{extra})"
    )


def create(version: int, mode: str, layout: str = "", extra: str = "") -> str:
    """Return the statement that creates the recorded table."""
    return f"CREATE TABLE {{T}} {COLUMNS} {layout} {properties(version, mode, extra)}"


def merge(clauses: str, target: str = "{T}", source: str = "{S}") -> str:
    """Return a MERGE on the ID column."""
    return f"MERGE INTO {target} t USING {source} q ON t.id = q.id {clauses}"


def _writes(version: int, mode: str, layout: str) -> tuple[Step, ...]:
    return (
        create(version, mode, LAYOUTS[layout]),
        SEED,
        f"INSERT INTO {{T}} {select(20, 44)}",
        "DELETE FROM {T} WHERE id % 5 = 1",
        "DELETE FROM {T} WHERE p = 'c'",
        "UPDATE {T} SET v = v + 1, name = 'upd' WHERE id BETWEEN 2 AND 24",
        merge(f"{UPSERT} {SWEEP}"),
        merge("WHEN NOT MATCHED THEN INSERT *", source=SHIFTED),
        "INSERT INTO {T} (id, p) VALUES (70, 'a'), (71, NULL)",
        "UPDATE {T} SET p = 'moved' WHERE id = 70",
        ("conf", DYNAMIC, "dynamic"),
        f"INSERT OVERWRITE {{T}} {select(30, 33)}",
        ("conf", DYNAMIC, "static"),
        f"INSERT OVERWRITE {{T}} {select(50, 56)}",
        "TRUNCATE TABLE {T}",
        "INSERT INTO {T} SELECT * FROM {S}",
    )


def _refs(version: int, mode: str, layout: str) -> tuple[Step, ...]:
    branch = "{T}.branch_feat"
    return (
        create(version, mode, layout),
        SEED,
        "ALTER TABLE {T} CREATE BRANCH feat",
        "ALTER TABLE {T} CREATE TAG keep RETAIN 365 DAYS",
        f"INSERT INTO {branch} {select(20, 26)}",
        "DELETE FROM {T} WHERE id = 2",
        f"UPDATE {branch} SET v = 0 WHERE id > 22",
        merge(f"{UPSERT} {SWEEP}", branch),
        merge("WHEN NOT MATCHED BY SOURCE THEN DELETE", branch),
        f"DELETE FROM {branch} WHERE id = 90",
        f"INSERT OVERWRITE {branch} {select(60, 63)}",
        "ALTER TABLE {T} CREATE BRANCH old AS OF VERSION {snap1} "
        "RETAIN 30 DAYS WITH SNAPSHOT RETENTION 2 SNAPSHOTS 5 DAYS",
        "CALL {C}.system.fast_forward('{N}', 'old', 'main')",
        "CALL {C}.system.cherrypick_snapshot('{N}', {snap2})",
        "ALTER TABLE {T} REPLACE TAG keep AS OF VERSION {snap2}",
        "ALTER TABLE {T} REPLACE BRANCH old AS OF VERSION {snap1}",
        "INSERT INTO {T}.tag_keep SELECT * FROM {S}",
        "INSERT INTO {T}.branch_missing SELECT * FROM {S}",
        "ALTER TABLE {T} DROP TAG keep",
        "ALTER TABLE {T} DROP BRANCH feat",
        "CALL {C}.system.rollback_to_snapshot('{N}', {snap1})",
        "CALL {C}.system.set_current_snapshot('{N}', {snap3})",
    )


def _audit(version: int, mode: str) -> tuple[Step, ...]:
    return (
        create(version, mode, "PARTITIONED BY (p)", ", 'write.wap.enabled'='true'"),
        SEED,
        ("conf", "spark.wap.branch", "audit"),
        "INSERT INTO {T} SELECT * FROM {S} WHERE id = 90",
        merge(f"{UPSERT} {SWEEP}"),
        "DELETE FROM {T} WHERE id = 3",
        ("conf", "spark.wap.branch"),
        "CALL {C}.system.fast_forward('{N}', 'main', 'audit')",
        ("conf", "spark.wap.id", "batch-1"),
        "INSERT INTO {T} SELECT * FROM {S} WHERE id = 91",
        ("conf", "spark.wap.id"),
        f"INSERT INTO {{T}} {select(40, 42)}",
        "CALL {C}.system.publish_changes('{N}', 'batch-1')",
        "CALL {C}.system.publish_changes('{N}', 'batch-1')",
    )


def _empties(version: int, mode: str) -> tuple[Step, ...]:
    nothing = "(SELECT * FROM {S} WHERE id < 0)"
    return (
        create(version, mode),
        "DELETE FROM {T} WHERE id = 1",
        SEED,
        "INSERT INTO {T} SELECT * FROM {S} WHERE id < 0",
        "DELETE FROM {T} WHERE id < 0",
        "DELETE FROM {T} WHERE id % 100 = 99",
        "UPDATE {T} SET v = 1 WHERE id < 0",
        merge("WHEN NOT MATCHED THEN INSERT *", source=nothing),
        merge("WHEN MATCHED THEN UPDATE SET v = q.v", source=nothing),
        merge("WHEN NOT MATCHED BY SOURCE AND t.id > 1000 THEN DELETE"),
        "INSERT OVERWRITE {T} SELECT * FROM {S} WHERE id < 0",
        "UPDATE {T} SET v = 1",
    )


def _schemas(version: int, mode: str) -> tuple[Step, ...]:
    return (
        f"CREATE TABLE {{T}} (id INT NOT NULL, f FLOAT, amt DECIMAL(6,2), "
        "st STRUCT<a: INT, b: STRING>, tags ARRAY<STRING>, kv MAP<STRING, INT>, p STRING) "
        f"USING iceberg PARTITIONED BY (p) {properties(version, mode)}",
        "INSERT INTO {T} VALUES "
        "(1, 1.5F, 1.25, named_struct('a', 1, 'b', 'x'), array('t', NULL), map('k', 1), 'a'), "
        "(2, NULL, NULL, NULL, NULL, NULL, 'b')",
        "ALTER TABLE {T} ADD COLUMNS (note STRING COMMENT 'free text', n INT)",
        "ALTER TABLE {T} ADD COLUMN st.c DOUBLE",
        "ALTER TABLE {T} ALTER COLUMN id TYPE BIGINT",
        "ALTER TABLE {T} ALTER COLUMN f TYPE DOUBLE",
        "ALTER TABLE {T} ALTER COLUMN amt TYPE DECIMAL(12,2)",
        "ALTER TABLE {T} RENAME COLUMN note TO remark",
        "INSERT INTO {T} VALUES (3000000000, 2.5D, 1234567890.12, "
        "named_struct('a', 3, 'b', 'z', 'c', 0.5D), array(), map(), 'a', 'r', 7)",
        "UPDATE {T} SET n = 0 WHERE id = 1",
        "ALTER TABLE {T} ALTER COLUMN id DROP NOT NULL",
        "ALTER TABLE {T} ALTER COLUMN n FIRST",
        "ALTER TABLE {T} ALTER COLUMN remark COMMENT 'changed'",
        "ALTER TABLE {T} DROP COLUMN tags",
        "ALTER TABLE {T} RENAME COLUMN p TO part",
        "DELETE FROM {T} WHERE id = 2",
        "ALTER TABLE {T} ADD COLUMN tags INT",
        "INSERT INTO {T} (id, part, tags) VALUES (NULL, 'c', 5)",
    )


def _specs(version: int, mode: str) -> tuple[Step, ...]:
    return (
        create(version, mode),
        SEED,
        "ALTER TABLE {T} ADD PARTITION FIELD p",
        f"INSERT INTO {{T}} {select(20, 26)}",
        "ALTER TABLE {T} ADD PARTITION FIELD bucket(2, id) AS shard",
        "DELETE FROM {T} WHERE id % 2 = 0",
        "ALTER TABLE {T} REPLACE PARTITION FIELD shard WITH truncate(1, name) AS initial",
        merge(f"{UPSERT} {SWEEP}"),
        "ALTER TABLE {T} DROP PARTITION FIELD p",
        "UPDATE {T} SET v = -1 WHERE id > 20",
        "ALTER TABLE {T} WRITE DISTRIBUTED BY PARTITION LOCALLY ORDERED BY id DESC NULLS LAST",
        f"INSERT INTO {{T}} {select(80, 86)}",
        "CALL {C}.system.rewrite_data_files(table => '{N}', options => map('rewrite-all', 'true'))",
    )


def _maintenance(version: int, mode: str) -> tuple[Step, ...]:
    call = "CALL {C}.system."
    return (
        create(version, mode, "PARTITIONED BY (p)"),
        SEED,
        f"INSERT INTO {{T}} {select(20, 26)}",
        f"INSERT INTO {{T}} {select(26, 32)}",
        "DELETE FROM {T} WHERE id IN (1, 21, 27)",
        "DELETE FROM {T} WHERE id IN (4, 23)",
        f"{call}rewrite_position_delete_files(table => '{{N}}', "
        "options => map('rewrite-all', 'true'))",
        f"{call}rewrite_manifests('{{N}}')",
        f"{call}compute_table_stats(table => '{{N}}')",
        f"{call}compute_partition_stats(table => '{{N}}')",
        f"{call}rewrite_data_files(table => '{{N}}', where => 'p = \"a\"', "
        "options => map('rewrite-all', 'true'))",
        f"{call}rewrite_data_files(table => '{{N}}', strategy => 'sort', "
        "sort_order => 'id DESC', options => map('rewrite-all', 'true'))",
        f"INSERT INTO {{T}} {select(40, 43)}",
        f"{call}expire_snapshots(table => '{{N}}', "
        "older_than => TIMESTAMP '2100-01-01 00:00:00', retain_last => 2)",
        f"{call}remove_orphan_files(table => '{{N}}', dry_run => true)",
        "UPDATE {T} SET v = 7 WHERE id = 41",
        f"{call}rewrite_manifests('{{N}}')",
    )


def _settings(version: int) -> tuple[Step, ...]:
    return (
        create(version, "cow", extra=", 'write.metadata.metrics.default'='counts'"),
        SEED,
        "ALTER TABLE {T} SET TBLPROPERTIES ('write.metadata.metrics.default'='full', "
        "'write.metadata.metrics.column.name'='truncate(2)', "
        "'write.metadata.metrics.column.v'='none', "
        "'write.metadata.previous-versions-max'='3', "
        "'write.metadata.delete-after-commit.enabled'='true')",
        SEED,
        "ALTER TABLE {T} SET TBLPROPERTIES ('write.parquet.compression-codec'='snappy', "
        "'comment'='golden')",
        "ALTER TABLE {T} WRITE ORDERED BY p ASC NULLS FIRST, bucket(4, id) DESC",
        "INSERT INTO {T} SELECT * FROM {S}",
        "ALTER TABLE {T} WRITE UNORDERED",
        "ALTER TABLE {T} UNSET TBLPROPERTIES ('comment', 'write.metadata.metrics.column.v')",
        "ALTER TABLE {T} ALTER COLUMN id SET NOT NULL",
        "ALTER TABLE {T} SET IDENTIFIER FIELDS id",
        "ALTER TABLE {T} SET TBLPROPERTIES ('format-version'='3')",
        "INSERT INTO {T} SELECT * FROM {S}",
        "ALTER TABLE {T} SET TBLPROPERTIES ('write.delete.mode'='merge-on-read')",
        "DELETE FROM {T} WHERE id = 90",
        "ALTER TABLE {T} SET TBLPROPERTIES ('format-version'='2')",
    )


def _replaces(version: int) -> tuple[Step, ...]:
    options = f"TBLPROPERTIES ('format-version'='{version}')"
    return (
        f"CREATE TABLE {{T}} USING iceberg PARTITIONED BY (p) {options} AS SELECT * FROM {{S}}",
        "CREATE TABLE {T} USING iceberg AS SELECT 1 AS x",
        "CREATE TABLE IF NOT EXISTS {T} USING iceberg AS SELECT 1 AS x",
        f"CREATE OR REPLACE TABLE {{T}} USING iceberg {options} AS {select(20, 25)}",
        f"REPLACE TABLE {{T}} USING iceberg PARTITIONED BY (bucket(2, x)) {options} "
        "AS SELECT 1 AS x, 'q' AS y",
        f"CREATE OR REPLACE TABLE {{T}} USING iceberg {options} "
        "AS SELECT id, name FROM {S} WHERE id < 0",
        "INSERT INTO {T} VALUES (1, 'after')",
        f"CREATE OR REPLACE TABLE {{T}} (z STRING, y INT) USING iceberg {options}",
        "INSERT INTO {T} VALUES ('z', 1)",
        "DROP TABLE {T}",
        f"CREATE TABLE {{T}} USING iceberg {options} AS SELECT * FROM {{S}} WHERE id < 0",
        "INSERT INTO {T} SELECT * FROM {S}",
    )


def _failures(version: int) -> tuple[Step, ...]:
    return (
        "CREATE TABLE {T} USING iceberg AS SELECT CAST(name AS INT) AS x FROM {S}",
        f"CREATE TABLE {{T}} USING iceberg TBLPROPERTIES ('format-version'='{version}') "
        "AS SELECT id, v FROM {S}",
        "INSERT INTO {T} SELECT CAST(name AS INT), v FROM {S}",
        "INSERT INTO {T} SELECT id FROM {S}",
        "UPDATE {T} SET id = CAST('x' AS INT)",
        "MERGE INTO {T} t USING (SELECT 1 AS id UNION ALL SELECT 1) q ON t.id = q.id "
        "WHEN MATCHED THEN UPDATE SET v = 0",
        "REPLACE TABLE {T} USING iceberg AS SELECT CAST(name AS INT) AS x FROM {S}",
        "INSERT INTO {T} VALUES (5, 5D)",
    )


def _frames(version: int) -> tuple[Step, ...]:
    return (
        ("frame", "create", select(0, 6), str(version)),
        ("frame", "append", select(6, 9)),
        ("frame", "overwrite", "SELECT * FROM {S} WHERE p = 'a'", "a"),
        ("frame", "overwrite_partitions", "SELECT * FROM {S}"),
        ("frame", "insert_into", select(9, 12)),
        ("frame", "save_append", select(12, 15)),
        "ALTER TABLE {T} CREATE BRANCH feat",
        ("frame", "branch_append", select(15, 18)),
        ("frame", "merge", "SELECT * FROM {S}"),
        ("frame", "save_overwrite", select(30, 34)),
        ("frame", "replace", "SELECT * FROM {S} WHERE id < 0", str(version)),
        ("frame", "append", "SELECT * FROM {S}"),
    )


def _types(version: int) -> tuple[Step, ...]:
    return (
        "CREATE TABLE {T} (b BOOLEAN, t TINYINT, s SMALLINT, i INT, l BIGINT, f FLOAT, "
        "x DOUBLE, c DECIMAL(38,10), u STRING, y BINARY, d DATE, z TIMESTAMP, w TIMESTAMP_NTZ, "
        "deep ARRAY<STRUCT<k: STRING, m: MAP<STRING, ARRAY<INT>>>>) USING iceberg "
        f"TBLPROPERTIES ('format-version'='{version}')",
        "INSERT INTO {T} VALUES (true, 127Y, -32768S, 2147483647, -9223372036854775808, "
        "CAST('Infinity' AS FLOAT), 1e-300D, 1234567890123456789012345678.0123456789, "
        "'a string longer than sixteen characters', X'00FF10', DATE'0001-01-01', "
        "TIMESTAMP'9999-12-31 23:59:59.999999', TIMESTAMP_NTZ'2024-06-01 12:00:00', "
        "array(named_struct('k', 'a', 'm', map('q', array(1, NULL)))))",
        "INSERT INTO {T} VALUES (NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, "
        "NULL, NULL, NULL, NULL)",
        "UPDATE {T} SET u = repeat('é', 20) WHERE b",
        "DELETE FROM {T} WHERE b IS NULL",
    )


def _scale(version: int, mode: str) -> tuple[Step, ...]:
    small = "'write.target-file-size-bytes'='65536'"
    return (
        create(version, mode, extra=", 'write.parquet.row-group-size-bytes'='32768'"),
        f"INSERT INTO {{T}} {select(0, 30000)}",
        f"ALTER TABLE {{T}} SET TBLPROPERTIES ({small})",
        "DELETE FROM {T} WHERE id % 3 = 1 AND id % 1000 < 900",
        f"INSERT INTO {{T}} {select(30000, 60000)}",
        "ALTER TABLE {T} UNSET TBLPROPERTIES "
        "('write.target-file-size-bytes', 'write.parquet.row-group-size-bytes')",
        "CALL {C}.system.rewrite_data_files(table => '{N}', options => map('rewrite-all', 'true'))",
        "DELETE FROM {T} WHERE id > 100",
    )


NATIVE_SOURCE = (
    "CREATE TABLE {S} (id INT, v DOUBLE, p VARCHAR)",
    "INSERT INTO {S} VALUES (1, 100, 'a'), (3, 300, 'z')",
)


def _lineage() -> tuple[Step, ...]:
    return (
        create(3, "mor", "PARTITIONED BY (p)"),
        SEED,
        "INSERT INTO {T} (id, p) VALUES (7, 'a'), (8, 'a'), (9, 'b')",
        "DELETE FROM {T} WHERE id = 1",
        "DELETE FROM {T} WHERE id = 7",
        "UPDATE {T} SET v = 5 WHERE p = 'a'",
        "INSERT INTO {T} (id, p) SELECT id + 100, p FROM {T} WHERE id > 5",
        merge(f"{UPSERT} {SWEEP}"),
        "CALL {C}.system.rewrite_data_files(table => '{N}', options => map('rewrite-all', 'true'))",
        "ALTER TABLE {T} SET TBLPROPERTIES ('write.update.mode'='copy-on-write')",
        "UPDATE {T} SET v = 3 WHERE id = 8",
        "INSERT OVERWRITE {T} SELECT * FROM {T} WHERE id < 5",
    )


def _native() -> tuple[Step, ...]:
    return (
        "CREATE TABLE {T} (id INT, v DOUBLE, p VARCHAR)",
        "INSERT INTO {T} VALUES (1, 1.5, 'a'), (2, 2.5, 'b'), (4, NULL, NULL)",
        "INSERT INTO {T} SELECT id + 10, v, p FROM {S}",
        "UPDATE {T} SET v = v + 1 WHERE id = 2",
        "DELETE FROM {T} WHERE id = 4",
        "DELETE FROM {T} WHERE id < 0",
        "UPDATE {T} SET v = 1 WHERE id < 0",
        "INSERT INTO {T} SELECT * FROM {S} WHERE id < 0",
        "INSERT OVERWRITE {T} SELECT * FROM {S}",
        "INSERT INTO {T} SELECT CAST(p AS INT), v, p FROM {S}",
        "DELETE FROM {T}",
    )


def scenarios() -> list[Scenario]:
    """Return the whole script in its fixed order."""
    out: list[Scenario] = []
    for version, mode in product((2, 3), MODES):
        tail = f"v{version}-{mode}"
        out += [Scenario(f"write-{x}-{tail}", _writes(version, mode, x)) for x in LAYOUTS]
        out += [
            Scenario(f"refs-plain-{tail}", _refs(version, mode, "")),
            Scenario(f"refs-identity-{tail}", _refs(version, mode, "PARTITIONED BY (p)")),
            Scenario(f"audit-{tail}", _audit(version, mode)),
            Scenario(f"empty-{tail}", _empties(version, mode)),
            Scenario(f"schema-{tail}", _schemas(version, mode)),
            Scenario(f"spec-{tail}", _specs(version, mode)),
            Scenario(f"maintenance-{tail}", _maintenance(version, mode)),
            Scenario(f"scale-{tail}", _scale(version, mode)),
        ]
    for version in (2, 3):
        out += [
            Scenario(f"replace-v{version}", _replaces(version)),
            Scenario(f"failure-v{version}", _failures(version)),
            Scenario(f"frame-v{version}", _frames(version)),
            Scenario(f"types-v{version}", _types(version)),
        ]
    out += [
        Scenario("settings-v2", _settings(2)),
        Scenario("lineage-v3", _lineage()),
        Scenario("native-v2", _native(), NATIVE_SOURCE, "native"),
    ]
    return out
