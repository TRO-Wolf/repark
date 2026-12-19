from __future__ import annotations

import json
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from repark.spark import SparkSession as ReparkSession

ALIAS_CARD = "JOIN-ALIAS-NESTED-PATH-CAPTURE-1"
UNRESOLVED = "UNRESOLVED_COLUMN"
STRUCT_ROWS = ", ".join(f"({i}, named_struct('x', {i}, 'y', 0), 0)" for i in range(1, 7))

READS = {
    "join": ("SELECT t.id FROM t JOIN s AS a ON a.x = t.a.x", [(1,), (2,), (4,)], ["id"]),
    "comma": ("SELECT t.id FROM t, s AS a WHERE a.x = t.a.x", [(1,), (2,), (4,)], ["id"]),
    "left": (
        "SELECT t.id, a.y FROM t LEFT JOIN s AS a ON a.x = t.a.x",
        [(1, 5), (2, 30), (3, None), (4, 40), (5, None), (6, None)],
        ["id", "y"],
    ),
    "select": (
        "SELECT t.id, t.a.y FROM t JOIN s AS a ON a.x = t.id",
        [(1, 0), (2, 0), (4, 0)],
        ["id", "y"],
    ),
    "where": ("SELECT t.id FROM t JOIN s AS a ON a.x = t.id WHERE t.a.y > 10", [], ["id"]),
    "back_quoted": (
        "SELECT t.id FROM t JOIN s AS a ON a.x = `t`.`a`.`x`",
        [(1,), (2,), (4,)],
        ["id"],
    ),
    "namespace_qualified": (
        "SELECT t.id FROM t JOIN s AS a ON a.x = ns.t.a.x",
        [(1,), (2,), (4,)],
        ["id"],
    ),
    "self_join": (
        "SELECT t.id, a.id FROM t JOIN t AS a ON a.id = t.a.x + 1",
        [(1, 2), (2, 3), (3, 4), (4, 5), (5, 6)],
        ["id", "id"],
    ),
    "full_name": (
        "SELECT t.id FROM t JOIN s AS a ON a.x = hc.ns.t.a.x",
        [(1,), (2,), (4,)],
        ["id"],
    ),
    "no_clash": (
        "SELECT t.a.y FROM t JOIN s AS b ON b.x = t.id",
        [(0,), (0,), (0,)],
        ["y"],
    ),
}

ORDERED = (
    "SELECT t.id FROM t JOIN s AS a ON a.x = t.id ORDER BY t.a.y DESC, t.id LIMIT 2",
    [(1,), (2,)],
)

UNNAMED = "SELECT t.id, t.a.y + 1 FROM t JOIN s AS a ON a.x = t.id"
UPPER_CASE_FIELD = "SELECT T.id FROM t JOIN s AS a ON a.x = T.A.X"

LONGER_QUALIFIER_READS = {
    "select": "SELECT ns.a.k FROM hc.ns.t AS a",
    "where": "SELECT k FROM hc.ns.t AS a WHERE x.a.k > 1",
    "join": "SELECT a.k FROM hc.ns.t AS a JOIN hc.ns.s AS b ON hc.ns.a.k = b.k",
}

DML = {
    "delete": "DELETE FROM hc.ns.t AS a WHERE ns.a.k > 1",
    "delete_full": "DELETE FROM hc.ns.t AS a WHERE hc.ns.a.k > 1",
    "update_where": "UPDATE hc.ns.t AS a SET v = 0 WHERE x.a.k > 1",
    "update_set_value": "UPDATE hc.ns.t AS a SET v = ns.a.v + 1",
    "merge_on": (
        "MERGE INTO hc.ns.t AS a USING hc.ns.s AS b ON ns.a.k = b.k WHEN MATCHED THEN DELETE"
    ),
    "merge_condition": (
        "MERGE INTO hc.ns.t AS a USING hc.ns.s AS b ON a.k = b.k "
        "WHEN MATCHED AND x.a.v > 1 THEN DELETE"
    ),
    "merge_action": (
        "MERGE INTO hc.ns.t AS a USING hc.ns.s AS b ON a.k = b.k "
        "WHEN MATCHED THEN UPDATE SET v = ns.a.v + 1"
    ),
    "merge_source": (
        "MERGE INTO hc.ns.t AS a USING hc.ns.s AS b ON a.k = b.k "
        "WHEN MATCHED THEN UPDATE SET v = ns.b.v"
    ),
}

DML_ANSWERED = {
    "delete": ("DELETE FROM hc.ns.t AS a WHERE a.k > 1", [(1, 1)]),
    "merge": (
        "MERGE INTO hc.ns.t AS a USING hc.ns.s AS b ON a.k = b.k "
        "WHEN MATCHED THEN UPDATE SET v = b.v + a.v",
        [(1, 1), (2, 22), (3, 3)],
    ),
}

MERGE_HEAD = "MERGE INTO hc.ns.t AS t USING hc.ns.src AS s ON t.id = s.id "
MERGE_STRUCT = {
    "on": (
        MERGE_HEAD + "AND t.s.u > 15 WHEN MATCHED THEN UPDATE SET v = s.v",
        [(1, 10, 1), (2, 20, 200), (3, 30, 3)],
    ),
    "condition": (
        MERGE_HEAD + "WHEN MATCHED AND t.s.u > 15 THEN UPDATE SET v = s.v",
        [(1, 10, 1), (2, 20, 200), (3, 30, 3)],
    ),
    "set_value": (
        MERGE_HEAD + "WHEN MATCHED THEN UPDATE SET v = t.s.u + 1",
        [(1, 10, 11), (2, 20, 21), (3, 30, 3)],
    ),
    "set_target": (
        MERGE_HEAD + "WHEN MATCHED THEN UPDATE SET t.s.u = s.v",
        [(1, 100, 1), (2, 200, 2), (3, 30, 3)],
    ),
}

STAR_ROWS = [(i, 10 * i, 100 * i, 0) for i in range(1, 7)]
STAR_SOURCE = "MERGE INTO t USING src AS a ON t.id = a.id "
MERGE_STAR = {
    "on": (
        STAR_SOURCE.replace("a.id ", "a.id AND t.a.y > 150 ") + "WHEN MATCHED THEN UPDATE SET *",
        [
            (1, 10, 100, 0),
            (2, 2, 2, 22),
            (3, 30, 300, 0),
            (4, 4, 4, 44),
            (5, 50, 500, 0),
            (6, 60, 600, 0),
        ],
    ),
    "matched": (
        STAR_SOURCE + "WHEN MATCHED AND t.a.y > 150 THEN UPDATE SET * "
        "WHEN NOT MATCHED THEN INSERT *",
        [
            (1, 10, 100, 0),
            (2, 2, 2, 22),
            (3, 30, 300, 0),
            (4, 4, 4, 44),
            (5, 50, 500, 0),
            (6, 60, 600, 0),
            (7, 7, 7, 77),
        ],
    ),
    "delete": (
        STAR_SOURCE + "WHEN MATCHED AND t.a.y > 150 THEN DELETE WHEN NOT MATCHED THEN INSERT *",
        [(1, 10, 100, 0), (3, 30, 300, 0), (5, 50, 500, 0), (6, 60, 600, 0), (7, 7, 7, 77)],
    ),
    "by_target": (
        STAR_SOURCE + "WHEN MATCHED AND t.a.y > 150 THEN UPDATE SET v = 1 "
        "WHEN NOT MATCHED BY TARGET THEN INSERT *",
        [
            (1, 10, 100, 0),
            (2, 20, 200, 1),
            (3, 30, 300, 0),
            (4, 40, 400, 1),
            (5, 50, 500, 0),
            (6, 60, 600, 0),
            (7, 7, 7, 77),
        ],
    ),
    "not_matched": (
        STAR_SOURCE + "WHEN NOT MATCHED AND a.a.y > 5 THEN INSERT *",
        [*STAR_ROWS, (7, 7, 7, 77)],
    ),
    "by_source": (
        STAR_SOURCE + "WHEN MATCHED THEN UPDATE SET * "
        "WHEN NOT MATCHED BY SOURCE AND t.a.y > 450 THEN DELETE",
        [(1, 1, 1, 11), (2, 2, 2, 22), (3, 30, 300, 0), (4, 4, 4, 44)],
    ),
    "evolution": (
        "MERGE WITH SCHEMA EVOLUTION INTO hc.ns.t USING hc.ns.src AS a ON t.id = a.id "
        "AND t.a.y > 150 "
        "WHEN MATCHED THEN UPDATE SET v = a.v",
        [
            (1, 10, 100, 0),
            (2, 20, 200, 22),
            (3, 30, 300, 0),
            (4, 40, 400, 44),
            (5, 50, 500, 0),
            (6, 60, 600, 0),
        ],
    ),
}

WRITES = {
    "insert": "INSERT INTO t2 SELECT t.id FROM t JOIN s AS a ON a.x = t.a.x",
    "insert_comma": "INSERT INTO t2 SELECT t.id FROM t, s AS a WHERE a.x = t.a.x",
}


@pytest.fixture
def warehouse(tmp_path: Path) -> Path:
    return tmp_path / "wh"


@pytest.fixture
def session(warehouse: Path) -> Iterator[Any]:
    spark = (
        ReparkSession.builder.appName("join-alias-struct-path")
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


def props(mode: str) -> str:
    return (
        " TBLPROPERTIES ('format-version' = '2', "
        f"'write.delete.mode' = '{mode}', 'write.update.mode' = '{mode}', "
        f"'write.merge.mode' = '{mode}')"
    )


def seed(spark: Any, mode: str = "copy-on-write") -> None:
    for statement in (
        "CREATE TABLE t (id INT, a STRUCT<x: INT, y: INT>, v INT) USING iceberg",
        f"INSERT INTO t VALUES {STRUCT_ROWS}",
        "CREATE TABLE s (x INT, y INT) USING iceberg",
        "INSERT INTO s VALUES (2, 30), (4, 40), (9, 90), (1, 5)",
        f"CREATE TABLE t2 (id INT) USING iceberg{props(mode)}",
        "INSERT INTO t2 VALUES (99)",
    ):
        spark.sql(statement).collect()


def seed_plain(spark: Any, mode: str) -> None:
    for statement in (
        f"CREATE TABLE hc.ns.t (k INT, v INT) USING iceberg{props(mode)}",
        "INSERT INTO hc.ns.t VALUES (1, 1), (2, 2), (3, 3)",
        "CREATE TABLE hc.ns.s (k INT, v INT) USING iceberg",
        "INSERT INTO hc.ns.s VALUES (2, 20), (5, 50)",
    ):
        spark.sql(statement).collect()


def ordered(rows: Any) -> list[tuple[Any, ...]]:
    return sorted((tuple(row) for row in rows), key=repr)


def stored(spark: Any, name: str) -> list[tuple[Any, ...]]:
    return ordered(spark.sql(f"SELECT * FROM hc.ns.{name}").collect())


def metadata_state(warehouse: Path, name: str) -> tuple[str, Any]:
    folder = warehouse / "ns" / name / "metadata"
    location = folder / f"v{(folder / 'version-hint.text').read_text().strip()}.metadata.json"
    return location.name, json.loads(location.read_text()).get("current-snapshot-id")


def assert_refused_unchanged(
    spark: Any, warehouse: Path, sql: str, target: str, error: str
) -> None:
    rows_before = stored(spark, target)
    state_before = metadata_state(warehouse, target)
    assert state_before[1] is not None
    with pytest.raises(Exception, match=error):
        spark.sql(sql).collect()
    assert stored(spark, target) == rows_before
    assert metadata_state(warehouse, target) == state_before


@pytest.mark.parametrize("key", sorted(READS))
def test_a_struct_path_through_a_join_alias_reads_sparks_field(session: Any, key: str) -> None:
    seed(session)
    sql, rows, names = READS[key]
    frame = session.sql(sql)
    assert ordered(frame.collect()) == ordered(rows)
    assert [field.name for field in frame.schema.fields] == names


def test_an_ordered_read_keeps_sparks_order(session: Any) -> None:
    seed(session)
    sql, rows = ORDERED
    assert [tuple(row) for row in session.sql(sql).collect()] == rows


def test_an_unaliased_select_expression_holding_the_path_is_refused(session: Any) -> None:
    seed(session)
    with pytest.raises(Exception, match=ALIAS_CARD):
        session.sql(UNNAMED).collect()


def test_an_upper_case_field_after_the_alias_is_refused(session: Any) -> None:
    seed(session)
    with pytest.raises(Exception, match=ALIAS_CARD):
        session.sql(UPPER_CASE_FIELD).collect()


def test_a_cte_named_like_the_struct_column_reads_sparks_field(session: Any) -> None:
    seed(session)
    frame = session.sql(
        "WITH a AS (SELECT y AS x, x AS k FROM s) "
        "SELECT t.id, t.a.x AS b FROM t JOIN a ON a.k = t.id"
    )
    assert ordered(frame.collect()) == [(1, 1), (2, 2), (4, 4)]
    with pytest.raises(Exception, match=r"UNRESOLVED_COLUMN|No field named"):
        session.sql(
            "WITH q AS (SELECT y AS x, x AS k FROM s) "
            "SELECT t.id, t.q.x AS b FROM t JOIN q ON q.k = t.id"
        ).collect()


@pytest.mark.parametrize("mode", ["copy-on-write", "merge-on-read"])
@pytest.mark.parametrize("key", sorted(MERGE_STRUCT))
def test_a_merge_reads_the_target_struct_field_beside_a_source_alias_column(
    session: Any, key: str, mode: str
) -> None:
    for statement in (
        f"CREATE TABLE hc.ns.t (id INT, s STRUCT<u: INT>, v INT) USING iceberg{props(mode)}",
        "INSERT INTO hc.ns.t VALUES (1, named_struct('u', 10), 1), "
        "(2, named_struct('u', 20), 2), (3, named_struct('u', 30), 3)",
        "CREATE TABLE hc.ns.src (id INT, v INT, u INT) USING iceberg",
        "INSERT INTO hc.ns.src VALUES (1, 100, 25), (2, 200, 0), (5, 500, 50)",
    ):
        session.sql(statement).collect()
    sql, rows = MERGE_STRUCT[key]
    session.sql(sql).collect()
    assert ordered(session.sql("SELECT id, s.u, v FROM hc.ns.t").collect()) == rows


def test_a_merge_reads_the_source_struct_field_beside_a_target_alias(session: Any) -> None:
    for statement in (
        f"CREATE TABLE hc.ns.t (k INT, v INT, x INT) USING iceberg{props('copy-on-write')}",
        "INSERT INTO hc.ns.t VALUES (1, 1, 0), (2, 2, 0), (3, 3, 0)",
        "CREATE TABLE hc.ns.src (k INT, a STRUCT<x: INT>) USING iceberg",
        "INSERT INTO hc.ns.src VALUES (1, named_struct('x', 20)), (2, named_struct('x', 5)), "
        "(5, named_struct('x', 50))",
    ):
        session.sql(statement).collect()
    session.sql(
        "MERGE INTO hc.ns.t AS a USING hc.ns.src AS b ON a.k = b.k "
        "WHEN MATCHED THEN UPDATE SET v = b.a.x"
    ).collect()
    assert stored(session, "t") == [(1, 20, 0), (2, 5, 0), (3, 3, 0)]


@pytest.mark.parametrize("mode", ["copy-on-write", "merge-on-read"])
@pytest.mark.parametrize("key", sorted(MERGE_STAR))
def test_a_merge_with_the_star_forms_reads_the_target_struct_field(
    session: Any, key: str, mode: str
) -> None:
    rows = ", ".join(f"({i}, named_struct('x', {10 * i}, 'y', {100 * i}), 0)" for i in range(1, 7))
    for statement in (
        f"CREATE TABLE t (id INT, a STRUCT<x: INT, y: INT>, v INT) USING iceberg{props(mode)}",
        f"INSERT INTO t VALUES {rows}",
        "CREATE TABLE src (id INT, a STRUCT<x: INT, y: INT>, v INT, y INT) USING iceberg",
        "INSERT INTO src VALUES (1, named_struct('x', 1, 'y', 1), 11, 500), "
        "(2, named_struct('x', 2, 'y', 2), 22, 5), (4, named_struct('x', 4, 'y', 4), 44, 500), "
        "(7, named_struct('x', 7, 'y', 7), 77, 0)",
    ):
        session.sql(statement).collect()
    sql, expected = MERGE_STAR[key]
    session.sql(sql).collect()
    assert ordered(session.sql("SELECT id, a.x, a.y, v FROM hc.ns.t").collect()) == expected


@pytest.mark.parametrize("mode", ["copy-on-write", "merge-on-read"])
@pytest.mark.parametrize("twin", [False, True])
def test_a_delete_name_led_by_the_target_alias_deletes_by_sparks_field(
    session: Any, mode: str, twin: bool
) -> None:
    extra = ", x INT" if twin else ""
    rows = ", ".join(
        f"({i}, named_struct('x', {10 * i}, 'y', {100 * i}), 0{', 99' if twin else ''})"
        for i in range(1, 7)
    )
    columns = f"id INT, a STRUCT<x: INT, y: INT>, v INT{extra}"
    session.sql(f"CREATE TABLE t ({columns}) USING iceberg{props(mode)}").collect()
    session.sql(f"INSERT INTO t VALUES {rows}").collect()
    session.sql("DELETE FROM t AS a WHERE a.a.x > 15 AND a.a.y > 150").collect()
    assert [row[0] for row in stored(session, "t")] == [1]


def test_a_temporary_view_body_reads_sparks_field(session: Any) -> None:
    seed(session)
    session.sql(
        "CREATE OR REPLACE TEMPORARY VIEW w AS SELECT t.id, t.a.y FROM t JOIN s AS a ON a.x = t.id"
    ).collect()
    frame = session.sql("SELECT * FROM w")
    assert ordered(frame.collect()) == [(1, 0), (2, 0), (4, 0)]
    assert [field.name for field in frame.schema.fields] == ["id", "y"]


@pytest.mark.parametrize("mode", ["copy-on-write", "merge-on-read"])
@pytest.mark.parametrize("key", sorted(WRITES))
def test_every_write_kind_stores_sparks_rows(session: Any, key: str, mode: str) -> None:
    seed(session, mode)
    session.sql(WRITES[key]).collect()
    assert stored(session, "t2") == [(1,), (2,), (4,), (99,)]


def test_the_create_table_as_select_and_writer_store_sparks_rows(session: Any) -> None:
    seed(session)
    session.sql(
        "CREATE TABLE t3 USING iceberg AS SELECT t.id, t.a.y FROM t JOIN s AS a ON a.x = t.id"
    ).collect()
    assert stored(session, "t3") == [(1, 0), (2, 0), (4, 0)]
    assert [field.name for field in session.table("hc.ns.t3").schema.fields] == ["id", "y"]
    session.sql("SELECT t.id FROM t JOIN s AS a ON a.x = t.a.x").writeTo("hc.ns.t2").append()
    assert stored(session, "t2") == [(1,), (2,), (4,), (99,)]


@pytest.mark.parametrize("key", sorted(LONGER_QUALIFIER_READS))
def test_a_qualifier_longer_than_an_alias_raises_sparks_error(session: Any, key: str) -> None:
    seed_plain(session, "copy-on-write")
    with pytest.raises(Exception, match=UNRESOLVED):
        session.sql(LONGER_QUALIFIER_READS[key]).collect()


@pytest.mark.parametrize("mode", ["copy-on-write", "merge-on-read"])
@pytest.mark.parametrize("key", sorted(DML))
def test_a_dml_qualifier_longer_than_an_alias_is_refused_before_writing(
    session: Any, warehouse: Path, key: str, mode: str
) -> None:
    seed_plain(session, mode)
    assert_refused_unchanged(session, warehouse, DML[key], "t", UNRESOLVED)


@pytest.mark.parametrize("key", sorted(DML_ANSWERED))
def test_a_dml_alias_named_as_spark_names_it_still_writes(session: Any, key: str) -> None:
    seed_plain(session, "copy-on-write")
    sql, rows = DML_ANSWERED[key]
    session.sql(sql).collect()
    assert stored(session, "t") == rows


PAIRS = [(i, j) for i in (1, 2, 3, 4) for j in (1, 2, 3, 5)]
SAME_C = {(1, 1), (2, 3), (4, 5)}
SAME_K = {(1, 1), (3, 2), (4, 5)}
DISTINCT_FROM = "SELECT e.id, h.id AS hid, e.c IS DISTINCT FROM h.c AS x"
DISTINCT_READS = {
    "distinct_select": (
        f"{DISTINCT_FROM} FROM t e, u h",
        [(i, j, (i, j) not in SAME_C) for i, j in PAIRS],
    ),
    "not_distinct_select": (
        "SELECT e.id, h.id AS hid, e.c IS NOT DISTINCT FROM h.c AS x FROM t e, u h",
        [(i, j, (i, j) in SAME_C) for i, j in PAIRS],
    ),
    "items_after_the_operand": (
        f"{DISTINCT_FROM}, e.k <=> h.k AS y FROM t e, u h",
        [(i, j, (i, j) not in SAME_C, (i, j) in SAME_K) for i, j in PAIRS],
    ),
    "not_distinct_where": (
        "SELECT e.id, h.id AS hid FROM t e, u h WHERE e.k IS NOT DISTINCT FROM h.k",
        sorted(SAME_K),
    ),
}


def seed_distinct(spark: Any) -> None:
    for statement in (
        "CREATE TABLE t (id INT, k INT, v INT, c DOUBLE) USING iceberg",
        "INSERT INTO t VALUES (1, 1, 10, 1.0), (2, 2, 20, NULL), (3, NULL, 30, 3.0), "
        "(4, 4, 40, 4.0)",
        "CREATE TABLE u (id INT, k INT, c DOUBLE) USING iceberg",
        "INSERT INTO u VALUES (1, 1, 1.0), (2, NULL, 2.0), (3, 3, NULL), (5, 4, 4.0)",
        "CREATE TABLE t3 (x INT, y INT) USING iceberg",
    ):
        spark.sql(statement).collect()


@pytest.mark.parametrize("key", sorted(DISTINCT_READS))
def test_a_distinct_from_operand_through_a_comma_join_alias_reads_sparks_rows(
    session: Any, key: str
) -> None:
    seed_distinct(session)
    sql, rows = DISTINCT_READS[key]
    assert ordered(session.sql(sql).collect()) == ordered(rows)


def test_an_insert_over_a_not_distinct_from_comma_join_stores_sparks_rows(session: Any) -> None:
    seed_distinct(session)
    session.sql(
        "INSERT INTO t3 SELECT e.id, h.id FROM t e, u h WHERE e.k IS NOT DISTINCT FROM h.k"
    ).collect()
    assert stored(session, "t3") == ordered(SAME_K)


def native_door(root: Path) -> Any:
    import repark
    from repark._native import PyReparkSession

    conf = {
        "spark.sql.ansi.enabled": "true",
        "spark.sql.session.timeZone": "UTC",
        "spark.sql.catalog.hc.type": "hadoop",
        "spark.sql.catalog.hc.warehouse": str(root),
    }
    native = PyReparkSession.native(config=conf)
    native.register_late_catalogs(conf)
    native.create_namespace("hc", "ns", str(root / "ns"))
    repark._ANSI_NATIVE = native
    return repark


def native_state(root: Path) -> tuple[str, Any]:
    hints = sorted(root.rglob("t/metadata/version-hint.text"))
    assert len(hints) == 1, hints
    location = hints[0].parent / f"v{hints[0].read_text().strip()}.metadata.json"
    return location.name, json.loads(location.read_text()).get("current-snapshot-id")


@pytest.fixture
def native(tmp_path: Path) -> Iterator[tuple[Any, Path]]:
    import repark

    previous = getattr(repark, "_ANSI_NATIVE", None)
    root = tmp_path / "native"
    root.mkdir(parents=True, exist_ok=True)
    try:
        yield native_door(root), root
    finally:
        repark._ANSI_NATIVE = previous


def test_the_native_door_reads_and_stores_sparks_rows(native: tuple[Any, Path]) -> None:
    door, _ = native
    for statement in (
        "CREATE TABLE hc.ns.t (id INT, a STRUCT<x: INT, y: INT>, v INT)",
        f"INSERT INTO hc.ns.t VALUES {STRUCT_ROWS}",
        "CREATE TABLE hc.ns.s (x INT, y INT)",
        "INSERT INTO hc.ns.s VALUES (2, 30), (4, 40), (9, 90), (1, 5)",
        "CREATE TABLE hc.ns.t2 (id INT)",
        "INSERT INTO hc.ns.t2 VALUES (99)",
    ):
        door.sql(statement).collect()
    rows = door.sql("SELECT t.id FROM hc.ns.t JOIN hc.ns.s AS a ON a.x = t.a.x").collect()
    assert ordered(rows) == [(1,), (2,), (4,)]
    door.sql(
        "INSERT INTO hc.ns.t2 SELECT t.id FROM hc.ns.t, hc.ns.s AS a WHERE a.x = t.a.x"
    ).collect()
    assert ordered(door.sql("SELECT * FROM hc.ns.t2").collect()) == [(1,), (2,), (4,), (99,)]


@pytest.mark.parametrize(
    "sql",
    [
        "UPDATE hc.ns.t AS a SET v = 0 WHERE ns.a.k > 1",
        "UPDATE hc.ns.t AS a SET v = x.a.v + 1",
        "UPDATE hc.ns.t AS a SET hc.ns.a.v = 0 WHERE k > 1",
    ],
)
def test_the_native_door_refuses_an_update_qualifier_longer_than_its_alias(
    native: tuple[Any, Path], sql: str
) -> None:
    door, root = native
    door.sql("CREATE TABLE hc.ns.t (k INT, v INT)").collect()
    door.sql("INSERT INTO hc.ns.t VALUES (1, 1), (2, 2), (3, 3)").collect()
    before = native_state(root)
    assert before[1] is not None
    with pytest.raises(Exception, match=UNRESOLVED):
        door.sql(sql).collect()
    assert ordered(door.sql("SELECT * FROM hc.ns.t").collect()) == [(1, 1), (2, 2), (3, 3)]
    assert native_state(root) == before


NATIVE_SET_TARGET = [
    "UPDATE hc.ns.t AS a SET t.v = 0 WHERE k > 1",
    "UPDATE hc.ns.t AS a SET T.v = 0 WHERE k > 1",
    "UPDATE hc.ns.t AS a SET `t`.`v` = 0 WHERE k > 1",
    "UPDATE hc.ns.t AS a SET v = 5, t.v = 0 WHERE k > 1",
]


def native_seed(door: Any, columns: str, rows: str) -> None:
    door.sql(f"CREATE TABLE hc.ns.t ({columns})").collect()
    door.sql(f"INSERT INTO hc.ns.t VALUES {rows}").collect()


def native_stored(door: Any) -> list[tuple[Any, ...]]:
    rows = []
    for row in door.sql("SELECT * FROM hc.ns.t").collect():
        rows.append(
            tuple(
                tuple(v.values())
                if isinstance(v, dict)
                else tuple(v)
                if isinstance(v, tuple)
                else v
                for v in row
            )
        )
    return sorted(rows, key=repr)


def assert_native_refused(door: Any, root: Path, sql: str, error: str) -> None:
    rows = native_stored(door)
    before = native_state(root)
    assert before[1] is not None
    with pytest.raises(Exception, match=error):
        door.sql(sql).collect()
    assert native_stored(door) == rows
    assert native_state(root) == before


@pytest.mark.parametrize("sql", NATIVE_SET_TARGET)
def test_the_native_door_refuses_a_set_target_named_by_the_table(
    native: tuple[Any, Path], sql: str
) -> None:
    door, root = native
    native_seed(door, "k INT, v INT", "(1, 1), (2, 2), (3, 3)")
    assert_native_refused(door, root, sql, UNRESOLVED)


def test_the_native_door_refuses_the_struct_twin_set_target(native: tuple[Any, Path]) -> None:
    door, root = native
    native_seed(
        door,
        "k INT, v INT, t STRUCT<v: INT>",
        "(1, 1, named_struct('v', 9)), (2, 2, named_struct('v', 0)), (3, 3, named_struct('v', 0))",
    )
    assert_native_refused(door, root, NATIVE_SET_TARGET[0], UNRESOLVED)


def test_the_native_door_update_with_the_alias_named_like_the_table_writes(
    native: tuple[Any, Path],
) -> None:
    door, _ = native
    native_seed(door, "k INT, v INT", "(1, 1), (2, 2), (3, 3)")
    door.sql("UPDATE hc.ns.t AS t SET t.v = 0 WHERE k > 1").collect()
    assert native_stored(door) == [(1, 1), (2, 0), (3, 0)]


@pytest.mark.parametrize("twin", [True, False])
def test_the_native_door_refuses_an_alias_qualified_delete_name(
    native: tuple[Any, Path], twin: bool
) -> None:
    door, root = native
    if twin:
        native_seed(
            door,
            "k INT, v INT, a STRUCT<k: INT>",
            "(1, 1, named_struct('k', 9)), (2, 2, named_struct('k', 0)), "
            "(3, 3, named_struct('k', 0))",
        )
    else:
        native_seed(door, "k INT, v INT", "(1, 1), (2, 2), (3, 3)")
    assert_native_refused(
        door, root, "DELETE FROM hc.ns.t AS a WHERE a.k > 1", "qualified by the target alias a"
    )


def test_the_dataframe_door_refuses_the_path_through_an_alias(session: Any) -> None:
    from repark.spark import functions

    session.sql("CREATE TABLE u (id INT, a STRUCT<x: INT, y: INT>, v INT) USING iceberg").collect()
    session.sql(f"INSERT INTO u VALUES {STRUCT_ROWS}").collect()
    session.sql("CREATE TABLE s (x INT, y INT) USING iceberg").collect()
    session.sql("INSERT INTO s VALUES (2, 30), (4, 40), (9, 90), (1, 5)").collect()
    joined = (
        session.table("u")
        .alias("t")
        .join(session.table("s").alias("a"), functions.col("t.id") == functions.col("a.x"))
    )
    with pytest.raises(Exception, match=ALIAS_CARD):
        joined.select(functions.col("t.a.y")).collect()
    with pytest.raises(Exception, match=ALIAS_CARD):
        joined.filter("t.a.y > 10").select("t.id").collect()
