from __future__ import annotations

import json
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from repark.spark import SparkSession as ReparkSession

CARD = "EXISTS-OVER-AGGREGATE-1"
DELETE_REFUSAL = "DELETE with a subquery in its WHERE clause is refused"
COUNT = "SELECT count(*) FROM u WHERE u.k = t.k"
COUNT_T2 = "SELECT count(*) FROM u WHERE u.k = t2.k"
ONE = "SELECT 1 FROM u WHERE u.k = t.k"
HAVING_T2 = f"{COUNT_T2} HAVING count(*) = 0"
MERGE_REFUSAL = "UNSUPPORTED_MERGE_CONDITION.SUBQUERY"
QUALIFIED_S = "SELECT count(*) FROM hc.ns.u AS u WHERE u.k = s.k"
MERGE_T = "MERGE INTO hc.ns.t AS t USING hc.ns.t2 AS s ON t.k = s.k "
GROUPING_SETS_T2 = f"{COUNT_T2} GROUP BY GROUPING SETS (())"
MODES = ["copy-on-write", "merge-on-read"]
ANSI = ["true", "false"]

REFUSED_WRITES = {
    "delete_exists_count": (f"DELETE FROM t WHERE EXISTS ({COUNT})", "t", DELETE_REFUSAL),
    "delete_not_exists_count": (f"DELETE FROM t WHERE NOT EXISTS ({COUNT})", "t", DELETE_REFUSAL),
    "delete_exists_max": (
        "DELETE FROM t AS t WHERE EXISTS (SELECT max(u.k) FROM u WHERE u.k = t.k)",
        "t",
        DELETE_REFUSAL,
    ),
    "merge_having_source": (
        f"MERGE INTO t USING (SELECT k FROM t2 WHERE EXISTS ({HAVING_T2})) s "
        "ON t.k = s.k WHEN MATCHED THEN DELETE",
        "t",
        CARD,
    ),
    "merge_insert_having_source": (
        f"MERGE INTO t USING (SELECT k + 10 AS k FROM t2 WHERE EXISTS ({HAVING_T2})) s "
        "ON t.k = s.k WHEN NOT MATCHED THEN INSERT (k) VALUES (s.k)",
        "t",
        CARD,
    ),
    "insert_having_source": (
        f"INSERT INTO t SELECT k + 10 FROM t2 WHERE EXISTS ({HAVING_T2})",
        "t",
        CARD,
    ),
    "insert_overwrite_having_source": (
        f"INSERT OVERWRITE t SELECT k + 10 FROM t2 WHERE EXISTS ({HAVING_T2})",
        "t",
        CARD,
    ),
    "insert_not_in_source": (
        f"INSERT INTO t SELECT k + 10 FROM t2 WHERE k NOT IN ({COUNT_T2})",
        "t",
        CARD,
    ),
    "merge_condition_matched_delete": (
        f"{MERGE_T}WHEN MATCHED AND EXISTS ({QUALIFIED_S}) THEN DELETE",
        "t",
        MERGE_REFUSAL,
    ),
    "merge_condition_matched_update": (
        f"{MERGE_T}WHEN MATCHED AND EXISTS ({QUALIFIED_S}) THEN UPDATE SET k = t.k + 100",
        "t",
        MERGE_REFUSAL,
    ),
    "merge_condition_not_matched_insert": (
        "MERGE INTO hc.ns.t AS t USING (SELECT k + 10 AS k FROM hc.ns.t2) s ON t.k = s.k "
        "WHEN NOT MATCHED AND EXISTS (SELECT max(u.k) FROM hc.ns.u AS u WHERE u.k + 10 = s.k) "
        "THEN INSERT (k) VALUES (s.k)",
        "t",
        MERGE_REFUSAL,
    ),
    "merge_condition_not_matched_by_source_delete": (
        f"{MERGE_T}WHEN NOT MATCHED BY SOURCE AND EXISTS "
        "(SELECT count(*) FROM hc.ns.u AS u WHERE u.k = t.k) THEN DELETE",
        "t",
        MERGE_REFUSAL,
    ),
    "merge_search_condition": (
        "MERGE INTO hc.ns.t AS t USING hc.ns.t2 AS s ON t.k = s.k "
        f"AND EXISTS ({QUALIFIED_S}) WHEN MATCHED THEN DELETE",
        "t",
        MERGE_REFUSAL,
    ),
    "insert_grouping_sets_source": (
        f"INSERT INTO t SELECT k + 10 FROM t2 WHERE EXISTS ({GROUPING_SETS_T2})",
        "t",
        CARD,
    ),
    "insert_rollup_source": (
        f"INSERT INTO t SELECT k + 10 FROM t2 WHERE NOT EXISTS ({COUNT_T2} GROUP BY ROLLUP (u.k))",
        "t",
        CARD,
    ),
    "insert_cube_in_source": (
        f"INSERT INTO t SELECT k + 10 FROM t2 WHERE k IN ({COUNT_T2} GROUP BY CUBE (u.k))",
        "t",
        CARD,
    ),
    "merge_grouping_sets_source": (
        f"MERGE INTO t USING (SELECT k FROM t2 WHERE EXISTS ({GROUPING_SETS_T2})) s "
        "ON t.k = s.k WHEN MATCHED THEN DELETE",
        "t",
        CARD,
    ),
}

REFUSED_CTAS = {
    "having": f"CREATE TABLE t4 USING iceberg AS SELECT k FROM t2 WHERE EXISTS ({HAVING_T2})",
    "grouping_sets": (
        f"CREATE TABLE t4 USING iceberg AS SELECT k FROM t2 WHERE EXISTS ({GROUPING_SETS_T2})"
    ),
}

SPARK_WRITES = {
    "insert_exists": (f"INSERT INTO t3 SELECT k FROM t WHERE EXISTS ({COUNT})", "t3", [1, 5]),
    "insert_not_exists": (f"INSERT INTO t3 SELECT k FROM t WHERE NOT EXISTS ({COUNT})", "t3", []),
    "insert_overwrite_exists": (
        f"INSERT OVERWRITE t3 SELECT k FROM t WHERE EXISTS ({COUNT})",
        "t3",
        [1, 5],
    ),
    "insert_in_count": (f"INSERT INTO t3 SELECT k FROM t WHERE k IN ({COUNT})", "t3", [1]),
    "ctas_exists": (
        f"CREATE TABLE t4 USING iceberg AS SELECT k FROM t WHERE EXISTS ({COUNT})",
        "t4",
        [1, 5],
    ),
    "ctas_not_exists": (
        f"CREATE TABLE t4 USING iceberg AS SELECT k FROM t WHERE NOT EXISTS ({COUNT})",
        "t4",
        [],
    ),
    "merge_matched_delete_exists": (
        f"MERGE INTO t USING (SELECT k FROM t2 WHERE EXISTS ({COUNT_T2})) s "
        "ON t.k = s.k WHEN MATCHED THEN DELETE",
        "t",
        [],
    ),
    "merge_matched_delete_not_exists": (
        f"MERGE INTO t USING (SELECT k FROM t2 WHERE NOT EXISTS ({COUNT_T2})) s "
        "ON t.k = s.k WHEN MATCHED THEN DELETE",
        "t",
        [1, 5],
    ),
    "merge_not_matched_insert": (
        f"MERGE INTO t3 USING (SELECT k FROM t WHERE EXISTS ({COUNT})) s ON t3.k = s.k "
        "WHEN NOT MATCHED THEN INSERT (k) VALUES (s.k)",
        "t3",
        [1, 5],
    ),
    "merge_matched_update": (
        f"MERGE INTO t USING (SELECT k FROM t2 WHERE NOT EXISTS ({COUNT_T2})) s ON t.k = s.k "
        "WHEN MATCHED THEN UPDATE SET k = t.k + 100 WHEN NOT MATCHED THEN INSERT (k) VALUES (s.k)",
        "t",
        [1, 5],
    ),
    "merge_in_source": (
        f"MERGE INTO t USING (SELECT k FROM t2 WHERE k IN ({COUNT_T2})) s "
        "ON t.k = s.k WHEN MATCHED THEN DELETE",
        "t",
        [5],
    ),
    "delete_exists_one": (f"DELETE FROM t WHERE EXISTS ({ONE})", "t", [5]),
    "delete_not_exists_one": (
        f"DELETE FROM t WHERE NOT EXISTS ({ONE})",
        "t",
        [1],
    ),
}

MOR_MEASURED = (
    "merge_matched_delete_exists",
    "merge_matched_delete_not_exists",
    "delete_exists_one",
)
SPARK_MOR_WRITES = {key: SPARK_WRITES[key] for key in MOR_MEASURED}

SPARK_WRITERS = {
    "write_to_append": ("writeto", f"SELECT k FROM t WHERE EXISTS ({COUNT})", "t3", [1, 5]),
    "insert_into": ("insertinto", f"SELECT k FROM t WHERE NOT EXISTS ({COUNT})", "t3", []),
    "save_as_table": ("saveastable", f"SELECT k FROM t WHERE EXISTS ({COUNT})", "t5", [1, 5]),
}


@pytest.fixture
def warehouse(tmp_path: Path) -> Path:
    return tmp_path / "wh"


@pytest.fixture
def session(warehouse: Path) -> Iterator[Any]:
    spark = (
        ReparkSession.builder.appName("exists-over-aggregate-1")
        .config("spark.sql.catalog.hc", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.hc.type", "hadoop")
        .config("spark.sql.catalog.hc.warehouse", str(warehouse))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.ansi.enabled", "true")
        .getOrCreate()
    )
    spark.sql("CREATE NAMESPACE IF NOT EXISTS hc.ns").collect()
    spark.sql("USE hc.ns").collect()
    yield spark
    spark.stop()


def seed(spark: Any, mode: str) -> None:
    spark.sql(
        "CREATE TABLE t (k INT) USING iceberg TBLPROPERTIES ('format-version' = '2', "
        f"'write.delete.mode' = '{mode}', 'write.update.mode' = '{mode}', "
        f"'write.merge.mode' = '{mode}')"
    ).collect()
    for statement in (
        "INSERT INTO t VALUES (1), (5)",
        "CREATE TABLE u (k INT) USING iceberg",
        "INSERT INTO u VALUES (1)",
        "CREATE TABLE t2 (k INT) USING iceberg",
        "INSERT INTO t2 VALUES (1), (5)",
        "CREATE TABLE t3 (k INT) USING iceberg",
    ):
        spark.sql(statement).collect()


def keys(spark: Any, name: str) -> list[int]:
    return [row[0] for row in spark.sql(f"SELECT k FROM hc.ns.{name} ORDER BY k").collect()]


def metadata_state(warehouse: Path, name: str) -> tuple[str, Any] | None:
    folder = warehouse / "ns" / name / "metadata"
    hint = folder / "version-hint.text"
    if not hint.exists():
        return None
    location = folder / f"v{hint.read_text().strip()}.metadata.json"
    current = json.loads(location.read_text()).get("current-snapshot-id")
    return location.name, current


@pytest.mark.parametrize("ansi", ANSI)
@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("key", sorted(REFUSED_WRITES))
def test_a_refused_write_keeps_rows_snapshot_and_metadata(
    session: Any, warehouse: Path, key: str, mode: str, ansi: str
) -> None:
    sql, target, refusal = REFUSED_WRITES[key]
    seed(session, mode)
    rows_before = keys(session, target)
    state_before = metadata_state(warehouse, target)
    assert state_before is not None
    assert state_before[1] is not None
    session.conf.set("spark.sql.ansi.enabled", ansi)
    with pytest.raises(Exception, match=refusal):
        session.sql(sql).collect()
    assert keys(session, target) == rows_before
    assert metadata_state(warehouse, target) == state_before


@pytest.mark.parametrize("ansi", ANSI)
@pytest.mark.parametrize("key", sorted(REFUSED_CTAS))
def test_a_refused_create_table_as_select_leaves_no_table(
    session: Any, warehouse: Path, key: str, ansi: str
) -> None:
    seed(session, "copy-on-write")
    session.conf.set("spark.sql.ansi.enabled", ansi)
    with pytest.raises(Exception, match=CARD):
        session.sql(REFUSED_CTAS[key]).collect()
    assert not session.catalog.tableExists("hc.ns.t4")
    assert metadata_state(warehouse, "t4") is None
    assert keys(session, "t2") == [1, 5]


@pytest.mark.parametrize("ansi", ANSI)
@pytest.mark.parametrize("key", sorted(SPARK_WRITES))
def test_a_rewritten_write_stores_sparks_rows(session: Any, key: str, ansi: str) -> None:
    sql, target, spark_rows = SPARK_WRITES[key]
    seed(session, "copy-on-write")
    session.conf.set("spark.sql.ansi.enabled", ansi)
    session.sql(sql).collect()
    assert keys(session, target) == spark_rows


@pytest.mark.parametrize("ansi", ANSI)
@pytest.mark.parametrize("key", sorted(SPARK_MOR_WRITES))
def test_a_rewritten_write_on_merge_on_read_stores_sparks_rows(
    session: Any, key: str, ansi: str
) -> None:
    sql, target, spark_rows = SPARK_MOR_WRITES[key]
    seed(session, "merge-on-read")
    session.conf.set("spark.sql.ansi.enabled", ansi)
    session.sql(sql).collect()
    assert keys(session, target) == spark_rows


@pytest.mark.parametrize("key", sorted(SPARK_WRITERS))
def test_a_dataframe_writer_over_the_shape_stores_sparks_rows(session: Any, key: str) -> None:
    kind, sql, target, spark_rows = SPARK_WRITERS[key]
    seed(session, "copy-on-write")
    frame = session.sql(sql)
    if kind == "writeto":
        frame.writeTo(f"hc.ns.{target}").append()
    elif kind == "insertinto":
        frame.write.insertInto(f"hc.ns.{target}")
    else:
        frame.write.format("iceberg").saveAsTable(f"hc.ns.{target}")
    assert keys(session, target) == spark_rows


@pytest.mark.parametrize("ansi", ANSI)
def test_a_dataframe_writer_over_a_grouping_set_shape_is_refused(
    session: Any, warehouse: Path, ansi: str
) -> None:
    seed(session, "copy-on-write")
    rows_before = keys(session, "t")
    state_before = metadata_state(warehouse, "t")
    session.conf.set("spark.sql.ansi.enabled", ansi)
    with pytest.raises(Exception, match=CARD):
        session.sql(f"SELECT k + 10 AS k FROM t2 WHERE EXISTS ({GROUPING_SETS_T2})").writeTo(
            "hc.ns.t"
        ).append()
    assert keys(session, "t") == rows_before
    assert metadata_state(warehouse, "t") == state_before
