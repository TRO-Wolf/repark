from __future__ import annotations

import re
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from repark.spark import SparkSession as ReparkSession

SEEDED_IDS = [1, 2, 3, 4, 5, 6]
REFUSAL = "DELETE with a subquery in its WHERE clause is refused"
UNRESOLVED = r"\[UNRESOLVED_COLUMN\.WITH_SUGGESTION\] .* `ice`\.`ns`\.`t`\.`k`"
REFUSED_AS_UNRESOLVED = {"exists_target_alias"}
CAPTURE = "DML-NESTED-TARGET-PATH-CAPTURE-1"
SHADOWED = {
    "exists_bare": (
        "DELETE FROM ice.ns.t WHERE EXISTS "
        "(SELECT 1 FROM ice.ns.su AS t WHERE t.k = ice.ns.t.k AND t.y > 20)"
    ),
    "not_exists_bare": (
        "DELETE FROM ice.ns.t WHERE NOT EXISTS "
        "(SELECT 1 FROM ice.ns.su AS t WHERE t.k = ice.ns.t.k AND t.y > 20)"
    ),
    "exists_upper": (
        "DELETE FROM ice.ns.t WHERE EXISTS "
        "(SELECT 1 FROM ice.ns.su AS T WHERE T.k = ice.ns.t.k AND T.y > 20)"
    ),
    "exists_bare_no_as": (
        "DELETE FROM ice.ns.t WHERE EXISTS (SELECT 1 FROM ice.ns.su t WHERE t.k = ice.ns.t.k)"
    ),
    "exists_target_alias": (
        "DELETE FROM ice.ns.t AS a WHERE EXISTS "
        "(SELECT 1 FROM ice.ns.su AS a WHERE a.k = ice.ns.t.k AND a.y > 20)"
    ),
}
CONTROLS = {
    "exists_q": (
        "DELETE FROM ice.ns.t WHERE EXISTS "
        "(SELECT 1 FROM ice.ns.su AS q WHERE q.k = ice.ns.t.k AND q.y > 20)",
        [1, 3, 4, 6],
    ),
    "not_exists_q": (
        "DELETE FROM ice.ns.t WHERE NOT EXISTS "
        "(SELECT 1 FROM ice.ns.su AS q WHERE q.k = ice.ns.t.k AND q.y > 20)",
        [2, 5],
    ),
    "in_top_full_with_clash": (
        "DELETE FROM ice.ns.t WHERE ice.ns.t.k IN (SELECT t.k FROM ice.ns.su AS t WHERE t.y > 20)",
        [1, 3, 4, 6],
    ),
}
MODES = ["copy-on-write", "merge-on-read"]
STRUCT_VIEW = "CREATE TEMPORARY VIEW tv AS SELECT k, y, named_struct('k', k) AS t FROM ice.ns.su"
STRUCT_SHADOWED = {
    "exists_struct_column": (
        "DELETE FROM ice.ns.t WHERE EXISTS "
        "(SELECT 1 FROM tv AS q WHERE q.k = ice.ns.t.k AND q.y > 20)"
    ),
    "not_exists_struct_column": (
        "DELETE FROM ice.ns.t WHERE NOT EXISTS (SELECT 1 FROM tv AS q WHERE q.k = ice.ns.t.k)"
    ),
}
SET_DECLINED = (
    "UPDATE ice.ns.t SET b = EXISTS "
    "(SELECT ice.ns.t.k FROM ice.ns.t WHERE ice.ns.t.id = 1) WHERE id = 2"
)
SET_REFUSAL = re.escape("UPDATE with SET column = (SELECT ...) is not supported on this statement")


@pytest.fixture
def session(tmp_path: Path) -> Iterator[Any]:
    spark = (
        ReparkSession.builder.appName("dml-subquery-alias-shadow-1")
        .config("spark.sql.catalog.ice", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.ice.type", "hadoop")
        .config("spark.sql.catalog.ice.warehouse", str(tmp_path / "wh"))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.ansi.enabled", "true")
        .getOrCreate()
    )
    spark.sql("CREATE NAMESPACE IF NOT EXISTS ice.ns").collect()
    spark.sql("CREATE TABLE ice.ns.su (k INT, y INT) USING iceberg").collect()
    spark.sql("INSERT INTO ice.ns.su VALUES (1, 10), (2, 25), (5, 60)").collect()
    yield spark
    spark.stop()


def seed_target(spark: Any, mode: str) -> None:
    spark.sql(
        "CREATE TABLE ice.ns.t (id INT, k INT, v INT, s STRING, b BOOLEAN) USING iceberg "
        f"TBLPROPERTIES ('format-version' = '2', 'write.delete.mode' = '{mode}', "
        f"'write.update.mode' = '{mode}', 'write.merge.mode' = '{mode}')"
    ).collect()
    spark.sql(
        "INSERT INTO ice.ns.t VALUES (1, 1, 10, 'a', true), (2, 2, 20, 'b', false), "
        "(3, NULL, 30, 'c', NULL)"
    ).collect()
    spark.sql(
        "INSERT INTO ice.ns.t VALUES (4, 4, NULL, NULL, true), (5, 5, 60, 'ab', false), "
        "(6, -1, 70, 'f', true)"
    ).collect()


def read_kept_ids(spark: Any) -> list[int]:
    return sorted(row[0] for row in spark.sql("SELECT id FROM ice.ns.t").collect())


def count_snapshots(spark: Any) -> int:
    return spark.sql("SELECT count(*) FROM ice.ns.t.snapshots").collect()[0][0]


@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("key", sorted(SHADOWED))
def test_a_shadowed_target_name_refuses_and_keeps_the_table(
    session: Any, key: str, mode: str
) -> None:
    seed_target(session, mode)
    before = count_snapshots(session)
    refusal = UNRESOLVED if key in REFUSED_AS_UNRESOLVED else CAPTURE
    with pytest.raises(Exception, match=refusal):
        session.sql(SHADOWED[key]).collect()
    assert read_kept_ids(session) == SEEDED_IDS
    assert count_snapshots(session) == before


@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("key", sorted(CONTROLS))
def test_an_unshadowed_target_name_keeps_sparks_rows(session: Any, key: str, mode: str) -> None:
    sql, spark_keeps = CONTROLS[key]
    seed_target(session, mode)
    session.sql(sql).collect()
    assert read_kept_ids(session) == spark_keeps


@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("key", sorted(STRUCT_SHADOWED))
def test_a_struct_column_named_like_the_target_refuses_and_keeps_the_table(
    session: Any, key: str, mode: str
) -> None:
    seed_target(session, mode)
    session.sql(STRUCT_VIEW).collect()
    before = count_snapshots(session)
    with pytest.raises(Exception, match=REFUSAL):
        session.sql(STRUCT_SHADOWED[key]).collect()
    assert read_kept_ids(session) == SEEDED_IDS
    assert count_snapshots(session) == before


@pytest.mark.parametrize("mode", MODES)
def test_a_declined_set_value_meets_the_set_subquery_refusal(session: Any, mode: str) -> None:
    seed_target(session, mode)
    before = count_snapshots(session)
    with pytest.raises(Exception, match=SET_REFUSAL):
        session.sql(SET_DECLINED).collect()
    assert read_kept_ids(session) == SEEDED_IDS
    assert count_snapshots(session) == before
