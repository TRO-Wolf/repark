from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from repark import functions
from repark.spark import SparkSession

EQUAL = "GROUPING-SET-EQUAL-KEYS-1"
ALIAS = "GROUPING-SET-ALIAS-KEY-1"
SOURCES = [
    (
        "SELECT nvl(k, 0) AS a, v, count(*) AS n FROM u "
        "GROUP BY GROUPING SETS ((nvl(k, 0)), (v), (coalesce(k, 0)))",
        EQUAL,
    ),
    (
        "SELECT k AS a, v, grouping_id() AS n FROM u GROUP BY GROUPING SETS ((k), (v), (a))",
        ALIAS,
    ),
]


@pytest.fixture
def session(tmp_path: Path) -> Iterator[Any]:
    spark = (
        SparkSession.builder.appName("standard-grouping-keys")
        .config("spark.sql.catalog.hc.type", "hadoop")
        .config("spark.sql.catalog.hc.warehouse", str(tmp_path / "wh"))
        .getOrCreate()
    )
    try:
        spark.sql("CREATE NAMESPACE hc.ns").collect()
        spark.sql("USE hc.ns").collect()
        spark.sql("CREATE TABLE u (k INT, v INT) USING iceberg").collect()
        spark.sql("INSERT INTO u VALUES (1, 10), (1, 20), (NULL, 10), (2, 20), (3, NULL)").collect()
        yield spark
    finally:
        spark.stop()


@pytest.mark.parametrize("ansi", ["true", "false"])
@pytest.mark.parametrize(("source", "reason"), SOURCES)
def test_grouping_keys_fail_before_read_or_write(
    session: Any, tmp_path: Path, ansi: str, source: str, reason: str
) -> None:
    session.conf.set("spark.sql.ansi.enabled", ansi)
    session.sql("CREATE TABLE t (a INT, v INT, n BIGINT) USING iceberg").collect()
    session.sql("INSERT INTO t VALUES (8, 8, 8)").collect()
    root = tmp_path / "wh" / "ns" / "t"
    before = {p: p.read_bytes() for p in root.rglob("*") if p.is_file()}
    assert any(p.name.endswith(".metadata.json") for p in before)
    for sql in (
        source,
        f"INSERT INTO t {source}",
        f"INSERT OVERWRITE t {source}",
        f"CREATE TABLE fresh USING iceberg AS {source}",
        f"CREATE TABLE fresh USING iceberg TBLPROPERTIES ('format-version'='2') AS {source}",
        f"CREATE OR REPLACE TABLE t USING iceberg AS {source}",
        f"MERGE INTO t USING ({source}) s ON t.a = s.a WHEN NOT MATCHED THEN INSERT *",
    ):
        with pytest.raises(Exception, match=reason):
            session.sql(sql).collect()
        assert {p: p.read_bytes() for p in root.rglob("*") if p.is_file()} == before
        assert [tuple(row) for row in session.table("t").collect()] == [(8, 8, 8)]
        assert not session.catalog.tableExists("hc.ns.fresh")
        assert not (root.parent / "fresh").exists()


@pytest.mark.parametrize("kind", ["cube", "rollup"])
def test_dataframe_grouping_keys_fail_before_aggregation(session: Any, kind: str) -> None:
    group = getattr(session.table("u"), kind)
    with pytest.raises(Exception, match=EQUAL):
        group(functions.col("k") + 1, functions.lit(1) + functions.col("k")).agg(
            functions.count("*").alias("n")
        ).collect()


def test_identical_and_distinct_grouping_keys_keep_their_rows(session: Any) -> None:
    for keys in ("(k), (k)", "(k + 1), (k % 2)", "(nvl(k, 0)), (nvl(k, 1))"):
        rows = session.sql(f"SELECT count(*) FROM u GROUP BY GROUPING SETS ({keys})").collect()
        assert sum(row[0] for row in rows) == 10
    rows = session.sql(
        "SELECT k AS a, grouping_id() AS g FROM u GROUP BY GROUPING SETS ((a), ())"
    ).collect()
    assert sorted(row[1] for row in rows) == [0, 0, 0, 0, 1]


def test_equivalent_spellings_are_checked_inside_grouping_constructs(session: Any) -> None:
    for left, right in (
        ("nvl(k, 0)", "ifnull(k, 0)"),
        ("ifnull(k, 0)", "coalesce(k, 0)"),
        ("k != 1", "NOT (k = 1)"),
        ("-k", "negative(k)"),
        ("ceil(k)", "ceiling(k)"),
        ("k % 2", "mod(k, 2)"),
        ("k * 2", "2 * k"),
        ("k > 1", "1 < k"),
        ("k >= 1", "1 <= k"),
        ("k = 1", "1 = k"),
        ("k <=> 1", "1 <=> k"),
        ("power(k, 2)", "pow(k, 2)"),
        ("k IN (1, 2)", "k IN (2, 1)"),
        ("k + v", "v + k"),
        ("k > 1 AND v > 10", "v > 10 AND k > 1"),
        ("greatest(k, v)", "greatest(v, k)"),
        ("k & 1", "1 & k"),
        ("NOT (k > 1)", "k <= 1"),
        ("abs(k + 1)", "abs(1 + k)"),
    ):
        with pytest.raises(Exception, match=EQUAL):
            session.sql(
                f"SELECT {left} AS a, v, count(*) FROM u "
                f"GROUP BY GROUPING SETS (({left}), (v), ({right}))"
            ).collect()


def test_unproven_input_names_keep_the_alias_refusal(session: Any) -> None:
    for sql in (
        "SELECT k AS a, k AS b FROM u GROUP BY GROUPING SETS ((a), (b))",
        "SELECT k + 1 AS a FROM u GROUP BY GROUPING SETS ((a), (k + 1))",
        "SELECT k AS a FROM u GROUP BY GROUPING SETS ((a), (1))",
        "SELECT k AS a FROM u GROUP BY k, a WITH ROLLUP",
        "SELECT k AS a FROM u GROUP BY CUBE (a, k)",
        "WITH u AS (SELECT v FROM hc.ns.u) SELECT v AS k FROM u GROUP BY GROUPING SETS ((k), (v))",
        "SELECT v AS k FROM (SELECT v FROM u) t GROUP BY GROUPING SETS ((k), (v))",
    ):
        with pytest.raises(Exception, match=ALIAS):
            session.sql(sql).collect()


@pytest.mark.parametrize("ansi", ["true", "false"])
def test_physical_key_shadows_select_alias(session: Any, ansi: str) -> None:
    session.conf.set("spark.sql.ansi.enabled", ansi)
    head = "SELECT v AS k, grouping_id() AS x, count(*) AS y FROM "
    query = head + "u GROUP BY GROUPING SETS ((k), (v))"
    expected = [
        (10, 2, 2),
        (20, 2, 2),
        (None, 1, 1),
        (None, 1, 1),
        (None, 1, 1),
        (None, 1, 2),
        (None, 2, 1),
    ]

    for statement in (
        query,
        head + "u GROUP BY GROUPING SETS ((u.k), (u.v))",
        head + "hc.ns.u AS t GROUP BY GROUPING SETS ((k), (v))",
        head + "u AS t GROUP BY GROUPING SETS ((`k`), (v))",
    ):
        frame = session.sql(statement)
        assert frame.columns == ["k", "x", "y"]
        assert sorted(map(tuple, frame.collect()), key=repr) == expected
    union = session.sql(f"{query} UNION ALL SELECT 0, 0, 0")
    assert sorted(map(tuple, union.collect()), key=repr) == sorted([*expected, (0, 0, 0)], key=repr)
    session.sql(f"CREATE TABLE shadowed USING iceberg AS {query}").collect()
    assert sorted(map(tuple, session.table("shadowed").collect()), key=repr) == expected
    session.sql(f"INSERT INTO shadowed {query}").collect()
    assert sorted(map(tuple, session.table("shadowed").collect()), key=repr) == sorted(
        expected * 2, key=repr
    )


def test_shadowing_respects_session_case_sensitivity(session: Any) -> None:
    query = "SELECT v AS K, grouping_id(), count(*) FROM u GROUP BY GROUPING SETS ((K), (v))"
    session.conf.set("spark.sql.caseSensitive", "false")
    qualified = query.replace("((K)", "((u.k)")
    expected = sorted(map(tuple, session.sql(qualified).collect()), key=repr)
    assert sorted(map(tuple, session.sql(query).collect()), key=repr) == expected
    session.conf.set("spark.sql.caseSensitive", "true")
    with pytest.raises(Exception, match=ALIAS):
        session.sql(query).collect()
