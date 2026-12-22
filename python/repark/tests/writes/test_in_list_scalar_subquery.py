from __future__ import annotations

import json
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from repark.spark import SparkSession as ReparkSession

TOO_MANY_ROWS = "SCALAR_SUBQUERY_TOO_MANY_ROWS"
REFUSAL = r"\[IN-LIST-SCALAR-SUBQUERY-ROWS-1\]"
MODES = ["copy-on-write", "merge-on-read"]

Q2 = "SELECT y FROM hc.ns.u"
Q1 = "SELECT y FROM hc.ns.u WHERE y = 2"
Q0 = "SELECT y FROM hc.ns.u WHERE y > 9"
QN = "SELECT y FROM hc.ns.un WHERE y IS NULL"

READS = {
    "no_row_not_in": (f"SELECT id FROM t WHERE x NOT IN (({Q0}))", []),
    "no_row_in": (f"SELECT id FROM t WHERE x IN (({Q0}))", []),
    "one_row_not_in": (
        "SELECT id FROM t WHERE x NOT IN ((SELECT y FROM hc.ns.u WHERE y = 1))",
        [(2,), (3,)],
    ),
    "one_row_in": ("SELECT id FROM t WHERE x IN ((SELECT y FROM hc.ns.u WHERE y = 1))", [(1,)]),
    "bigint_subquery": (
        "SELECT id FROM t WHERE x NOT IN ((SELECT CAST(y AS BIGINT) FROM hc.ns.u WHERE y = 2))",
        [(1,), (3,)],
    ),
    "decimal_subquery": (
        "SELECT id FROM t WHERE x IN ((SELECT CAST(y AS DECIMAL(5, 1)) FROM hc.ns.u WHERE y = 2))",
        [(2,)],
    ),
    "having_one_row": (
        f"SELECT x, count(*) AS c FROM t GROUP BY x HAVING x NOT IN (({Q1}))",
        [(1, 1), (3, 1)],
    ),
    "having_no_row": (f"SELECT x, count(*) AS c FROM t GROUP BY x HAVING x NOT IN (({Q0}))", []),
    "select_alias_no_row": (
        f"SELECT id, x NOT IN (({Q0})) AS a FROM t",
        [(1, None), (2, None), (3, None)],
    ),
    "case_one_row": (
        f"SELECT id, CASE WHEN x NOT IN (({Q1})) THEN 1 ELSE 0 END AS a FROM t",
        [(1, 1), (2, 0), (3, 1)],
    ),
    "join_condition": (
        f"SELECT t.id, v.y FROM t JOIN hc.ns.u AS v ON t.x = v.y AND t.x NOT IN (({Q1}))",
        [(1, 1)],
    ),
    "under_or_no_row": (f"SELECT id FROM t WHERE x NOT IN (({Q0})) OR id = 3", [(3,)]),
    "under_or_one_row": (f"SELECT id FROM t WHERE x NOT IN (({Q1})) OR id = 3", [(1,), (3,)]),
    "three_parentheses": (f"SELECT id FROM t WHERE x NOT IN ((({Q1})))", [(1,), (3,)]),
    "comment_inside": (f"SELECT id FROM t WHERE x NOT IN /* c */ ( ({Q1}) )", [(1,), (3,)]),
    "lower_case": ("select id from t where x not in ((select y from hc.ns.u where y > 9))", []),
    "cte_inside": (
        "SELECT id FROM t WHERE x NOT IN ((WITH c AS (SELECT y FROM hc.ns.u) "
        "SELECT y FROM c WHERE y = 2))",
        [(1,), (3,)],
    ),
    "aggregate": ("SELECT id FROM t WHERE x NOT IN ((SELECT max(y) FROM hc.ns.u))", [(1,), (3,)]),
    "no_from": ("SELECT id FROM t WHERE x NOT IN ((SELECT 2))", [(1,), (3,)]),
    "nested": (
        "SELECT id FROM t WHERE x NOT IN ((SELECT y FROM hc.ns.u WHERE y NOT IN "
        "((SELECT y FROM hc.ns.u WHERE y = 1))))",
        [(1,), (3,)],
    ),
    "outer_cte": (
        f"WITH c AS (SELECT id FROM hc.ns.t WHERE x NOT IN (({Q0}))) SELECT * FROM c",
        [],
    ),
}

TWO_ROWS = {
    "where_not_in": f"SELECT id FROM t WHERE x NOT IN (({Q2}))",
    "where_in": f"SELECT id FROM t WHERE x IN (({Q2}))",
    "not_of_in": f"SELECT id FROM t WHERE NOT (x IN (({Q2})))",
    "three_parentheses": f"SELECT id FROM t WHERE x IN ((({Q2})))",
    "having": f"SELECT x, count(*) AS c FROM t GROUP BY x HAVING x NOT IN (({Q2}))",
    "select_alias": f"SELECT id, x NOT IN (({Q2})) AS a FROM t",
    "under_or": f"SELECT id FROM t WHERE x NOT IN (({Q2})) OR id = 3",
}

REFUSED_READS = {
    "correlated_not_in": (
        "SELECT id FROM t WHERE x NOT IN ((SELECT y FROM hc.ns.u WHERE u.y = t.x))",
        [],
    ),
    "correlated_in": (
        "SELECT id FROM t WHERE x IN ((SELECT y FROM hc.ns.u WHERE u.y = t.x))",
        [(1,), (2,)],
    ),
    "unaliased_select_item": (
        f"SELECT id, x NOT IN (({Q1})) FROM t",
        [(1, True), (2, False), (3, True)],
    ),
    "left_join_condition": (
        f"SELECT t.id, v.y FROM t LEFT JOIN hc.ns.u AS v ON t.x = v.y AND t.x IN (({Q1}))",
        [(1, None), (2, 2), (3, None)],
    ),
}

MERGE_REFUSAL = r"\[UNSUPPORTED_MERGE_CONDITION\.SUBQUERY\]"
MERGE_CONDITIONS = {
    "not_matched_condition": (
        f"MERGE INTO t2 USING t q ON t2.id = q.id WHEN NOT MATCHED AND q.x NOT IN (({Q1})) "
        "THEN INSERT *"
    ),
    "not_matched_condition_in": (
        f"MERGE INTO t2 USING t q ON t2.id = q.id WHEN NOT MATCHED AND q.x IN (({Q1})) "
        "THEN INSERT *"
    ),
}

UNCHANGED = {
    "plain_not_in": ("SELECT id FROM t WHERE x NOT IN (SELECT y FROM hc.ns.u)", [(3,)]),
    "plain_in": ("SELECT id FROM t WHERE x IN (SELECT y FROM hc.ns.u)", [(1,), (2,)]),
    "one_literal_in_parentheses": ("SELECT id FROM t WHERE x NOT IN ((2))", [(1,), (3,)]),
}

STILL_REFUSED = {
    "real_not_in_under_or": (
        "SELECT id FROM t WHERE x NOT IN (SELECT y FROM hc.ns.u) OR id = 3",
        "NOT-IN-SUBQUERY-DISJUNCT-1",
    ),
    "scalar_list_beside_real_not_in_under_or": (
        f"SELECT id FROM t WHERE x NOT IN (({Q1})) "
        "AND (x NOT IN (SELECT y FROM hc.ns.u) OR id = 3)",
        "NOT-IN-SUBQUERY-DISJUNCT-1",
    ),
    "two_element_list": (f"SELECT id FROM t WHERE x NOT IN (({Q1}), 3)", "ParseException|Expected"),
}

WRITES = {
    "insert_one_row": (
        f"INSERT INTO t2 SELECT * FROM t WHERE x NOT IN (({Q1}))",
        "t2",
        [(1, 1), (3, 3), (9, 9)],
    ),
    "insert_no_row": (f"INSERT INTO t2 SELECT * FROM t WHERE x NOT IN (({Q0}))", "t2", [(9, 9)]),
    "overwrite_no_row": (f"INSERT OVERWRITE t2 SELECT * FROM t WHERE x NOT IN (({Q0}))", "t2", []),
    "overwrite_one_row": (
        f"INSERT OVERWRITE t2 SELECT * FROM t WHERE x NOT IN (({Q1}))",
        "t2",
        [(1, 1), (3, 3)],
    ),
    "merge_source_no_row": (
        f"MERGE INTO t2 USING (SELECT * FROM t WHERE x NOT IN (({Q0}))) q ON t2.id = q.id "
        "WHEN NOT MATCHED THEN INSERT *",
        "t2",
        [(9, 9)],
    ),
    "merge_source_one_row": (
        f"MERGE INTO t2 USING (SELECT * FROM t WHERE x NOT IN (({Q1}))) q ON t2.id = q.id "
        "WHEN NOT MATCHED THEN INSERT *",
        "t2",
        [(1, 1), (3, 3), (9, 9)],
    ),
    "insert_select_item_no_row": (
        f"INSERT INTO t2 SELECT id, CAST(x NOT IN (({Q0})) AS INT) FROM t",
        "t2",
        [(1, None), (2, None), (3, None), (4, None), (9, 9)],
    ),
}

TWO_ROW_WRITES = {
    "insert": (f"INSERT INTO t2 SELECT * FROM t WHERE x NOT IN (({Q2}))", "t2"),
    "insert_in": (f"INSERT INTO t2 SELECT * FROM t WHERE x IN (({Q2}))", "t2"),
    "overwrite": (f"INSERT OVERWRITE t2 SELECT * FROM t WHERE x NOT IN (({Q2}))", "t2"),
    "merge_source": (
        f"MERGE INTO t2 USING (SELECT * FROM t WHERE x NOT IN (({Q2}))) q ON t2.id = q.id "
        "WHEN NOT MATCHED THEN INSERT *",
        "t2",
    ),
    "insert_select_item": (
        f"INSERT INTO t2 SELECT id, CAST(x NOT IN (({Q2})) AS INT) FROM t",
        "t2",
    ),
}


@pytest.fixture
def warehouse(tmp_path: Path) -> Path:
    return tmp_path / "wh"


@pytest.fixture
def session(warehouse: Path) -> Iterator[Any]:
    spark = (
        ReparkSession.builder.appName("in-list-scalar-subquery")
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


def seed(spark: Any, mode: str = "copy-on-write", with_null: bool = False) -> None:
    props = (
        " TBLPROPERTIES ('format-version' = '2', "
        f"'write.delete.mode' = '{mode}', 'write.update.mode' = '{mode}', "
        f"'write.merge.mode' = '{mode}')"
    )
    rows = "(1, 1), (2, 2), (3, 3), (4, NULL)" if with_null else "(1, 1), (2, 2), (3, 3)"
    for statement in (
        f"CREATE TABLE t (id INT, x INT) USING iceberg{props}",
        f"INSERT INTO t VALUES {rows}",
        "CREATE TABLE u (y INT) USING iceberg",
        "INSERT INTO u VALUES (1), (2)",
        "CREATE TABLE un (y INT) USING iceberg",
        "INSERT INTO un VALUES (1), (NULL)",
        f"CREATE TABLE t2 (id INT, x INT) USING iceberg{props}",
        "INSERT INTO t2 VALUES (9, 9)",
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
def test_a_one_element_list_holding_a_query_reads_as_sparks_scalar_subquery(
    session: Any, key: str
) -> None:
    sql, spark_rows = READS[key]
    seed(session)
    assert ordered(session.sql(sql).collect()) == ordered(spark_rows)


def test_a_null_key_and_a_null_scalar_answer_as_spark(session: Any) -> None:
    seed(session, with_null=True)
    rows = session.sql(f"SELECT id, x NOT IN (({Q1})) AS a FROM t").collect()
    assert ordered(rows) == ordered([(1, True), (2, False), (3, True), (4, None)])
    assert ordered(session.sql(f"SELECT id FROM t WHERE x IN (({Q1}))").collect()) == [(2,)]
    rows = session.sql(f"SELECT id FROM t WHERE x NOT IN (({Q1}))").collect()
    assert ordered(rows) == [(1,), (3,)]
    assert ordered(session.sql(f"SELECT id FROM t WHERE x IN (({QN}))").collect()) == []
    assert ordered(session.sql(f"SELECT id FROM t WHERE x NOT IN (({QN}))").collect()) == []


@pytest.mark.parametrize("key", sorted(TWO_ROWS))
def test_two_subquery_rows_raise_sparks_error(session: Any, key: str) -> None:
    seed(session)
    with pytest.raises(Exception, match=TOO_MANY_ROWS):
        session.sql(TWO_ROWS[key]).collect()


@pytest.mark.parametrize("key", sorted(REFUSED_READS))
def test_the_correlated_form_and_an_unaliased_select_item_are_refused(
    session: Any, key: str
) -> None:
    sql, _spark_rows = REFUSED_READS[key]
    seed(session)
    with pytest.raises(Exception, match=REFUSAL):
        session.sql(sql).collect()


@pytest.mark.parametrize("key", sorted(UNCHANGED))
def test_a_real_subquery_and_a_literal_list_answer_as_before(session: Any, key: str) -> None:
    sql, spark_rows = UNCHANGED[key]
    seed(session)
    assert ordered(session.sql(sql).collect()) == ordered(spark_rows)


@pytest.mark.parametrize("key", sorted(STILL_REFUSED))
def test_a_real_not_in_under_or_and_a_two_element_list_stay_refused(session: Any, key: str) -> None:
    sql, error = STILL_REFUSED[key]
    seed(session)
    with pytest.raises(Exception, match=error):
        session.sql(sql).collect()


def test_a_temporary_view_body_reads_the_scalar_subquery(session: Any) -> None:
    seed(session)
    session.sql(
        f"CREATE OR REPLACE TEMPORARY VIEW w AS SELECT id FROM t WHERE x NOT IN (({Q1}))"
    ).collect()
    assert ordered(session.sql("SELECT * FROM w").collect()) == [(1,), (3,)]
    session.sql(
        f"CREATE OR REPLACE TEMPORARY VIEW w2 AS SELECT id FROM t WHERE x IN (({Q2}))"
    ).collect()
    with pytest.raises(Exception, match=TOO_MANY_ROWS):
        session.sql("SELECT * FROM w2").collect()


def test_the_string_filter_and_an_aliased_select_expr_read_the_scalar_subquery(
    session: Any,
) -> None:
    seed(session)
    one = "x NOT IN ((SELECT y FROM VALUES (1), (2) AS u(y) WHERE y = 2))"
    two = "x NOT IN ((SELECT y FROM VALUES (1), (2) AS u(y)))"
    table = session.table("t")
    assert ordered(table.filter(one).collect()) == [(1, 1), (3, 3)]
    with pytest.raises(Exception, match=TOO_MANY_ROWS):
        table.filter(two).collect()
    rows = table.selectExpr("id", f"{one} AS a").collect()
    assert ordered(rows) == [(1, True), (2, False), (3, True)]


def test_the_dataframe_expression_seats_are_refused(session: Any) -> None:
    from repark.spark import functions as fns

    seed(session)
    one = "x NOT IN ((SELECT y FROM VALUES (1), (2) AS u(y) WHERE y = 2))"
    table = session.table("t")
    with pytest.raises(Exception, match=REFUSAL):
        table.select("id", fns.expr(one).alias("a")).collect()
    with pytest.raises(Exception, match=REFUSAL):
        table.select("id", fns.expr(one)).collect()
    with pytest.raises(Exception, match=REFUSAL):
        table.selectExpr("id", one).collect()
    with pytest.raises(Exception, match=REFUSAL):
        table.withColumn("a", fns.expr(one)).collect()
    with pytest.raises(Exception, match=REFUSAL):
        table.filter(fns.expr(one)).collect()


@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("key", sorted(WRITES))
def test_every_write_kind_stores_sparks_rows(session: Any, key: str, mode: str) -> None:
    sql, target, spark_rows = WRITES[key]
    seed(session, mode, with_null=True)
    session.sql(sql).collect()
    assert stored(session, target) == ordered(spark_rows)
    if key == "merge_source_one_row":
        assert snapshot_operations(session, target) == ["append", "append"]


@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("key", sorted(TWO_ROW_WRITES))
def test_a_two_row_write_raises_sparks_error_and_stores_nothing(
    session: Any, warehouse: Path, key: str, mode: str
) -> None:
    sql, target = TWO_ROW_WRITES[key]
    seed(session, mode, with_null=True)
    assert_refused_unchanged(session, warehouse, sql, target, TOO_MANY_ROWS)


@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("key", sorted(MERGE_CONDITIONS))
def test_a_merge_condition_holding_the_list_is_refused_as_spark_refuses_it(
    session: Any, warehouse: Path, key: str, mode: str
) -> None:
    seed(session, mode, with_null=True)
    assert_refused_unchanged(session, warehouse, MERGE_CONDITIONS[key], "t2", MERGE_REFUSAL)


@pytest.mark.parametrize("mode", MODES)
def test_the_writer_paths_store_sparks_rows(session: Any, mode: str) -> None:
    seed(session, mode, with_null=True)
    session.sql(f"SELECT * FROM t WHERE x NOT IN (({Q0}))").writeTo("hc.ns.t2").append()
    assert stored(session, "t2") == [(9, 9)]
    session.sql(f"SELECT * FROM t WHERE x NOT IN (({Q1}))").write.insertInto("hc.ns.t2")
    assert stored(session, "t2") == ordered([(1, 1), (3, 3), (9, 9)])
    session.sql(f"SELECT * FROM t WHERE x NOT IN (({Q1}))").write.saveAsTable("hc.ns.t3")
    assert stored(session, "t3") == ordered([(1, 1), (3, 3)])


def test_a_two_row_writer_append_raises_and_stores_nothing(session: Any, warehouse: Path) -> None:
    seed(session, with_null=True)
    rows_before = stored(session, "t2")
    state_before = metadata_state(warehouse, "t2")
    with pytest.raises(Exception, match=TOO_MANY_ROWS):
        session.sql(f"SELECT * FROM t WHERE x NOT IN (({Q2}))").writeTo("hc.ns.t2").append()
    assert stored(session, "t2") == rows_before
    assert metadata_state(warehouse, "t2") == state_before


def test_a_create_table_as_select_stores_sparks_rows(session: Any) -> None:
    seed(session, with_null=True)
    session.sql(
        f"CREATE TABLE t3 USING iceberg AS SELECT * FROM t WHERE x NOT IN (({Q1}))"
    ).collect()
    assert stored(session, "t3") == ordered([(1, 1), (3, 3)])


def create_from_scalar(session: Any, query: str, save: bool) -> None:
    select = f"SELECT * FROM t WHERE x NOT IN (({query}))"
    if save:
        session.sql(select).write.saveAsTable("hc.ns.t3")
    else:
        session.sql(f"CREATE TABLE t3 USING iceberg AS {select}").collect()


def snapshot_operations(session: Any, table: str) -> list[str]:
    return sorted(
        row[0] for row in session.sql(f"SELECT operation FROM hc.ns.{table}.snapshots").collect()
    )


@pytest.mark.parametrize("save", [False, True])
def test_failed_create_preserves_target_and_allows_retry(
    session: Any, warehouse: Path, save: bool
) -> None:
    seed(session, with_null=True)
    root = warehouse / "ns" / "t3"
    for _ in range(2):
        with pytest.raises(Exception, match=TOO_MANY_ROWS):
            create_from_scalar(session, Q2, save)
        assert "t3" not in {row[1] for row in session.sql("SHOW TABLES IN hc.ns").collect()}
        assert not root.exists()
    create_from_scalar(session, Q1, save)
    assert stored(session, "t3") == [(1, 1), (3, 3)]
    assert snapshot_operations(session, "t3") == ["append"]


@pytest.mark.parametrize("existing", ["empty", "marker", "metadata"])
@pytest.mark.parametrize("save", [False, True])
def test_failed_create_preserves_existing_directories(
    session: Any, warehouse: Path, existing: str, save: bool
) -> None:
    seed(session)
    root = warehouse / "ns" / "t3"
    root.mkdir()
    if existing == "metadata":
        (root / "metadata").mkdir()
    if existing != "empty":
        (root / "keep").write_bytes(b"existing")
    before = set(root.rglob("*"))
    with pytest.raises(Exception, match=TOO_MANY_ROWS):
        create_from_scalar(session, Q2, save)
    assert root.is_dir() and set(root.rglob("*")) == before
    if existing != "empty":
        assert (root / "keep").read_bytes() == b"existing"


@pytest.mark.parametrize("save", [False, True])
@pytest.mark.parametrize("existing", [False, True])
def test_empty_create_has_one_append_snapshot(
    session: Any, warehouse: Path, save: bool, existing: bool
) -> None:
    seed(session)
    if existing:
        (warehouse / "ns" / "t3" / "metadata").mkdir(parents=True)
    create_from_scalar(session, Q0, save)
    assert stored(session, "t3") == []
    assert snapshot_operations(session, "t3") == ["append"]
    metadata = warehouse / "ns" / "t3" / "metadata"
    assert len(list(metadata.glob("*.metadata.json"))) == 1
    before = metadata_state(warehouse, "t3")
    session.sql("CREATE TABLE IF NOT EXISTS t3 USING iceberg AS SELECT * FROM t").collect()
    assert metadata_state(warehouse, "t3") == before
    assert stored(session, "t3") == []


@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize(
    ("source", "clauses", "operation"),
    [
        (f"WHERE x NOT IN (({Q0}))", "WHEN NOT MATCHED THEN INSERT *", "append"),
        ("WHERE id = 9", "WHEN NOT MATCHED THEN INSERT *", "append"),
        ("", "WHEN NOT MATCHED AND q.id < 0 THEN INSERT *", "append"),
        (
            "WHERE id < 0",
            "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *",
            "overwrite",
        ),
        ("", "WHEN MATCHED THEN DELETE", "overwrite"),
    ],
)
def test_empty_merge_records_spark_operation(
    session: Any, mode: str, source: str, clauses: str, operation: str
) -> None:
    seed(session, mode)
    source_table = "t2" if source == "WHERE id = 9" else "t"
    sql = f"MERGE INTO t2 USING (SELECT * FROM {source_table} {source}) q ON t2.id=q.id {clauses}"
    for count in (1, 2):
        session.sql(sql).collect()
        assert stored(session, "t2") == [(9, 9)]
        assert snapshot_operations(session, "t2") == ["append", *([operation] * count)]


def native_door(root: Path) -> Any:
    import repark
    from repark._native import PyReparkSession

    root.mkdir(parents=True, exist_ok=True)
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
    for statement in (
        "CREATE TABLE hc.ns.t (id INT, x INT)",
        "INSERT INTO hc.ns.t VALUES (1, 1), (2, 2), (3, 3), (4, NULL)",
        "CREATE TABLE hc.ns.u (y INT)",
        "INSERT INTO hc.ns.u VALUES (1), (2)",
        "CREATE TABLE hc.ns.t2 (id INT, x INT)",
        "INSERT INTO hc.ns.t2 VALUES (9, 9)",
    ):
        repark.sql(statement).collect()
    return repark


def test_the_native_door_reads_and_writes_the_scalar_subquery(tmp_path: Path) -> None:
    import repark

    previous = getattr(repark, "_ANSI_NATIVE", None)
    try:
        door = native_door(tmp_path / "native")
        rows = door.sql(f"SELECT id FROM hc.ns.t WHERE x NOT IN (({Q0}))").collect()
        assert ordered(rows) == []
        rows = door.sql(f"SELECT id FROM hc.ns.t WHERE x NOT IN (({Q1}))").collect()
        assert ordered(rows) == [(1,), (3,)]
        with pytest.raises(Exception, match=TOO_MANY_ROWS):
            door.sql(f"SELECT id FROM hc.ns.t WHERE x NOT IN (({Q2}))").collect()
        door.sql(f"INSERT INTO hc.ns.t2 SELECT * FROM hc.ns.t WHERE x NOT IN (({Q0}))").collect()
        assert ordered(door.sql("SELECT * FROM hc.ns.t2").collect()) == [(9, 9)]
        with pytest.raises(Exception, match=TOO_MANY_ROWS):
            door.sql(
                f"INSERT INTO hc.ns.t2 SELECT * FROM hc.ns.t WHERE x NOT IN (({Q2}))"
            ).collect()
        assert ordered(door.sql("SELECT * FROM hc.ns.t2").collect()) == [(9, 9)]
        door.sql(f"INSERT INTO hc.ns.t2 SELECT * FROM hc.ns.t WHERE x NOT IN (({Q1}))").collect()
        assert ordered(door.sql("SELECT * FROM hc.ns.t2").collect()) == [(1, 1), (3, 3), (9, 9)]
        with pytest.raises(Exception, match=REFUSAL):
            door.sql(
                "SELECT id FROM hc.ns.t WHERE x NOT IN ((SELECT y FROM hc.ns.u WHERE u.y = t.x))"
            ).collect()
    finally:
        repark._ANSI_NATIVE = previous


ANSI_OFF = "spark.sql.ansi.enabled to false"
DATES = ("DATE'2024-01-02'", "DATE'2024-01-03'")
TYPE_PAIRS = {
    "date-string-time": ("DATE", DATES, "STRING", "'2024-01-02 00:00:00'"),
    "date-string-short": ("DATE", DATES, "STRING", "'2024-1-2'"),
    "string-date": ("STRING", ("'2024-1-2'", "'2024-01-03'"), "DATE", "DATE'2024-01-02'"),
    "double-string": ("DOUBLE", ("1.5", "2.5"), "STRING", "'1.50'"),
    "string-double": ("STRING", ("'1.50'", "'2.5'"), "DOUBLE", "1.5"),
    "decimal-string": ("DECIMAL(5,2)", ("1.50", "2.00"), "STRING", "'1.5'"),
    "string-decimal": ("STRING", ("'1.5'", "'2'"), "DECIMAL(5,2)", "1.50"),
    "binary-string": ("BINARY", ("X'61'", "X'62'"), "STRING", "'a'"),
    "string-binary": ("STRING", ("'a'", "'b'"), "BINARY", "X'61'"),
}
PAIR_SHAPES = {
    "in-item": (
        "SELECT id, x IN ((SELECT y FROM hc.ns.u)) AS a FROM t",
        [(1, True), (2, False), (3, None)],
    ),
    "not-in-item": (
        "SELECT id, x NOT IN ((SELECT y FROM hc.ns.u)) AS a FROM t",
        [(1, False), (2, True), (3, None)],
    ),
    "in-where": ("SELECT id FROM t WHERE x IN ((SELECT y FROM hc.ns.u))", [(1,)]),
    "not-in-where": ("SELECT id FROM t WHERE x NOT IN ((SELECT y FROM hc.ns.u))", [(2,)]),
}
PAIR_WRITE = "INSERT INTO t2 SELECT * FROM t WHERE x IN ((SELECT y FROM hc.ns.u))"


def seed_pair(spark: Any, key: str) -> None:
    left, (first, second), right, value = TYPE_PAIRS[key]
    props = " TBLPROPERTIES ('format-version' = '2')"
    for statement in (
        f"CREATE TABLE t (id INT, x {left}) USING iceberg{props}",
        f"INSERT INTO t VALUES (1, {first}), (2, {second}), (3, NULL)",
        f"CREATE TABLE u (y {right}) USING iceberg",
        f"INSERT INTO u VALUES ({value})",
        f"CREATE TABLE t2 (id INT, x {left}) USING iceberg{props}",
        f"INSERT INTO t2 VALUES (9, {second})",
    ):
        spark.sql(statement).collect()


@pytest.mark.parametrize("shape", sorted(PAIR_SHAPES))
@pytest.mark.parametrize("key", sorted(TYPE_PAIRS))
def test_with_ansi_on_a_type_pair_answers_as_spark(session: Any, key: str, shape: str) -> None:
    sql, spark_rows = PAIR_SHAPES[shape]
    seed_pair(session, key)
    assert ordered(session.sql(sql).collect()) == ordered(spark_rows)


@pytest.mark.parametrize("shape", sorted(PAIR_SHAPES))
@pytest.mark.parametrize("key", sorted(TYPE_PAIRS))
def test_with_ansi_off_a_type_pair_is_refused_before_planning(
    session: Any, key: str, shape: str
) -> None:
    sql, _ = PAIR_SHAPES[shape]
    seed_pair(session, key)
    session.conf.set("spark.sql.ansi.enabled", "false")
    with pytest.raises(Exception, match=REFUSAL) as raised:
        session.sql(sql).collect()
    assert ANSI_OFF in str(raised.value)


@pytest.mark.parametrize("key", sorted(TYPE_PAIRS))
def test_with_ansi_off_a_type_pair_write_is_refused_and_stores_nothing(
    session: Any, warehouse: Path, key: str
) -> None:
    seed_pair(session, key)
    session.conf.set("spark.sql.ansi.enabled", "false")
    assert_refused_unchanged(session, warehouse, PAIR_WRITE, "t2", REFUSAL)
    rows_before = stored(session, "t2")
    state_before = metadata_state(warehouse, "t2")
    with pytest.raises(Exception, match=REFUSAL):
        session.sql(PAIR_WRITE.split(" ", 3)[3]).writeTo("hc.ns.t2").append()
    assert stored(session, "t2") == rows_before
    assert metadata_state(warehouse, "t2") == state_before
