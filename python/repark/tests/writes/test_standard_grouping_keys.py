from __future__ import annotations

import json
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
def test_unproven_grouping_keys_fail_before_read_or_write(
    session: Any, tmp_path: Path, ansi: str, source: str, reason: str
) -> None:
    session.conf.set("spark.sql.ansi.enabled", ansi)
    source = source.replace("FROM u ", "FROM (SELECT * FROM u) AS q ")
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
def test_dataframe_equivalent_keys_preserve_repeated_sets(session: Any, kind: str) -> None:
    group = getattr(session.table("u"), kind)
    frame = group(functions.col("k") + 1, functions.lit(1) + functions.col("k")).agg(
        functions.count("*").alias("n")
    )
    expected = [(2, 2, 2), (3, 3, 1), (4, 4, 1), (None, None, 1)]
    expected = expected * (3 if kind == "cube" else 2) + [(None, None, 5)]
    assert frame.schema.simpleString() == "struct<(k + 1):int,(1 + k):int,n:bigint>"
    assert sorted(map(tuple, frame.collect()), key=repr) == sorted(expected, key=repr)


def test_identical_and_distinct_grouping_keys_keep_their_rows(session: Any) -> None:
    for keys in ("(k), (k)", "(k + 1), (k % 2)", "(nvl(k, 0)), (nvl(k, 1))"):
        rows = session.sql(f"SELECT count(*) FROM u GROUP BY GROUPING SETS ({keys})").collect()
        assert sum(row[0] for row in rows) == 10
    rows = session.sql(
        "SELECT k AS a, grouping_id() AS g FROM u GROUP BY GROUPING SETS ((a), ())"
    ).collect()
    assert sorted(row[1] for row in rows) == [0, 0, 0, 0, 1]


@pytest.mark.parametrize(
    ("left", "right", "kind", "groups"),
    [
        ("nvl(k, 0)", "ifnull(k, 0)", "int", [(0, 1), (1, 2), (2, 1), (3, 1)]),
        ("ifnull(k, 0)", "coalesce(k, 0)", "int", [(0, 1), (1, 2), (2, 1), (3, 1)]),
        ("k != 1", "NOT (k = 1)", "boolean", [(False, 2), (None, 1), (True, 2)]),
        ("-k", "negative(k)", "int", [(-1, 2), (-2, 1), (-3, 1), (None, 1)]),
        ("ceil(k)", "ceiling(k)", "bigint", [(1, 2), (2, 1), (3, 1), (None, 1)]),
        ("k % 2", "mod(k, 2)", "int", [(0, 1), (1, 3), (None, 1)]),
        ("k * 2", "2 * k", "int", [(2, 2), (4, 1), (6, 1), (None, 1)]),
        ("k > 1", "1 < k", "boolean", [(False, 2), (None, 1), (True, 2)]),
        ("k >= 1", "1 <= k", "boolean", [(None, 1), (True, 4)]),
        ("k = 1", "1 = k", "boolean", [(False, 2), (None, 1), (True, 2)]),
        ("k <=> 1", "1 <=> k", "boolean", [(False, 3), (True, 2)]),
        ("power(k, 2)", "pow(k, 2)", "double", [(1.0, 2), (4.0, 1), (9.0, 1), (None, 1)]),
        ("k IN (1, 2)", "k IN (2, 1)", "boolean", [(False, 1), (None, 1), (True, 3)]),
        ("k + v", "v + k", "int", [(11, 1), (21, 1), (22, 1), (None, 2)]),
        ("k > 1 AND v > 10", "v > 10 AND k > 1", "boolean", [(False, 3), (None, 1), (True, 1)]),
        ("greatest(k, v)", "greatest(v, k)", "int", [(10, 2), (20, 2), (3, 1)]),
        ("k & 1", "1 & k", "int", [(0, 1), (1, 3), (None, 1)]),
        ("NOT (k > 1)", "k <= 1", "boolean", [(False, 2), (None, 1), (True, 2)]),
        ("abs(k + 1)", "abs(1 + k)", "int", [(2, 2), (3, 1), (4, 1), (None, 1)]),
    ],
)
def test_equivalent_spellings_are_checked_inside_grouping_constructs(
    session: Any, left: str, right: str, kind: str, groups: list[tuple[Any, int]]
) -> None:
    source = (
        f"SELECT {left} AS a, v, count(*) AS n FROM u "
        f"GROUP BY GROUPING SETS (({left}), (v), ({right}))"
    )
    frame = session.sql(source)
    keyed = [(value, None, count) for value, count in groups]
    expected = keyed * 2 + [(None, 10, 2), (None, 20, 2), (None, None, 1)]
    assert frame.schema.simpleString() == f"struct<a:{kind},v:int,n:bigint>"
    assert sorted(map(tuple, frame.collect()), key=repr) == sorted(expected, key=repr)
    with pytest.raises(Exception, match=EQUAL):
        session.sql(source.replace("count(*) AS n", "count(*)")).collect()


def test_unproven_input_names_keep_the_alias_refusal(session: Any) -> None:
    for sql in (
        "SELECT k AS a FROM u GROUP BY GROUPING SETS ((a), (1))",
        "SELECT k AS a FROM u GROUP BY CUBE (a, k) ORDER BY k",
        "SELECT k AS a FROM u WHERE v = 10 GROUP BY CUBE (a, k)",
        "SELECT k AS a FROM u GROUP BY CUBE (a, k) HAVING k > 1",
        "SELECT k AS a FROM u GROUP BY CUBE (a, k) LIMIT 1",
        "SELECT k AS a FROM u GROUP BY CUBE (a, k, v, v, v, v, v, v, v, v, v)",
        "SELECT rand() AS a FROM u GROUP BY GROUPING SETS ((rand()), (a))",
        "SELECT k AS a FROM u GROUP BY CUBE (a, k) UNION ALL "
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
    query = (
        "SELECT v AS K, grouping_id() AS g, count(*) AS n FROM u GROUP BY GROUPING SETS ((K), (v))"
    )
    session.conf.set("spark.sql.caseSensitive", "false")
    qualified = query.replace("((K)", "((u.k)")
    expected = sorted(map(tuple, session.sql(qualified).collect()), key=repr)
    assert sorted(map(tuple, session.sql(query).collect()), key=repr) == expected
    session.conf.set("spark.sql.caseSensitive", "true")
    assert sorted(map(tuple, session.sql(query).collect()), key=repr) == [
        (10, 1, 2),
        (20, 1, 2),
        (None, 1, 1),
        (None, 2, 1),
        (None, 2, 2),
        (None, 2, 2),
    ]


@pytest.mark.parametrize("ansi", ["true", "false"])
@pytest.mark.parametrize("keys", ["(k), (a)", "(a), (k)", "(k), (v), (a)"])
def test_disabling_aliases_stops_the_chain_before_any_target_change(
    session: Any, tmp_path: Path, ansi: str, keys: str
) -> None:
    session.conf.set("spark.sql.ansi.enabled", ansi)
    session.conf.set("spark.sql.groupByAliases", "false")
    session.sql("CREATE TABLE t (a INT, k INT) USING iceberg").collect()
    session.sql("INSERT INTO t VALUES (99, 99)").collect()
    root = tmp_path / "wh" / "ns" / "t"
    before = {p: p.read_bytes() for p in root.rglob("*") if p.is_file()}
    assert any(p.name.endswith(".metadata.json") for p in before)
    source = f"SELECT k AS a, max(k) AS k FROM u GROUP BY GROUPING SETS ({keys})"
    for statement in (
        source,
        f"SELECT * FROM ({source}) AS q",
        f"INSERT INTO t {source}",
        f"INSERT OVERWRITE t {source}",
        f"CREATE TABLE fresh USING iceberg AS {source}",
        f"CREATE OR REPLACE TABLE t USING iceberg AS {source}",
        f"MERGE INTO t USING ({source}) s ON t.a = s.a WHEN NOT MATCHED THEN INSERT *",
    ):
        with pytest.raises(Exception, match=ALIAS):
            session.sql(statement).collect()
        assert before == {p: p.read_bytes() for p in root.rglob("*") if p.is_file()}
        assert list(map(tuple, session.table("t").collect())) == [(99, 99)]
        assert not session.catalog.tableExists("hc.ns.fresh")
        assert not (root.parent / "fresh").exists()
    session.conf.unset("spark.sql.groupByAliases")
    assert sorted(map(tuple, session.sql(source).collect()), key=repr) == chain_rows(keys)


def test_alias_chain_control_is_still_a_physical_column(session: Any) -> None:
    source = "SELECT k AS a, max(k) AS k FROM u GROUP BY GROUPING SETS ((k), (v))"
    expected = [(1, 1), (2, 2), (3, 3), (None, 1), (None, 2), (None, 3), (None, None)]
    for text in (source, source.replace("((k)", "((u.k)")):
        assert sorted(map(tuple, session.sql(text).collect()), key=repr) == expected
    session.sql(f"CREATE TABLE fresh USING iceberg AS {source}").collect()
    assert sorted(map(tuple, session.table("fresh").collect()), key=repr) == expected


def chain_rows(keys: str) -> list[tuple[Any, ...]]:
    rows = [(1, 1), (2, 2), (3, 3), (None, 1), (None, 2), (None, 3), (None, None), (None, None)]
    if "(v)" in keys:
        rows.extend([(None, 1), (None, 2), (None, 3)])
    return sorted(rows, key=repr)


def snapshot(tmp_path: Path, table: str) -> int:
    root = tmp_path / "wh" / "ns" / table / "metadata"
    version = (root / "version-hint.text").read_text().strip()
    return int(json.loads((root / f"v{version}.metadata.json").read_text())["current-snapshot-id"])


def verify_table(session: Any, table: str, schema: str, rows: list[tuple[Any, ...]]) -> None:
    frame = session.table(table)
    assert frame.schema.simpleString() == schema
    assert sorted(map(tuple, frame.collect()), key=repr) == sorted(rows, key=repr)


@pytest.mark.parametrize("ansi", ["true", "false"])
@pytest.mark.parametrize(("source", "reason"), SOURCES)
def test_resolved_keys_preserve_rows_and_retry_state(
    session: Any, tmp_path: Path, ansi: str, source: str, reason: str
) -> None:
    session.conf.set("spark.sql.ansi.enabled", ansi)
    if reason == EQUAL:
        keyed = [(0, None, 1), (1, None, 2), (2, None, 1), (3, None, 1)]
        expected = keyed * 2 + [(None, 10, 2), (None, 20, 2), (None, None, 1)]
    else:
        keyed = [(1, None, 6), (2, None, 6), (3, None, 6), (None, None, 6)]
        expected = keyed + [(None, 10, 5), (None, 20, 5), (None, None, 5)] + [(None, None, 3)] * 4
    schema = "struct<a:int,v:int,n:bigint>"
    frame = session.sql(source)
    assert frame.schema.simpleString() == schema
    assert sorted(map(tuple, frame.collect()), key=repr) == sorted(expected, key=repr)
    session.sql(f"CREATE TABLE t USING iceberg AS {source}").collect()
    verify_table(session, "t", schema, expected)
    before = snapshot(tmp_path, "t")
    session.sql(f"CREATE TABLE IF NOT EXISTS t USING iceberg AS {source}").collect()
    assert snapshot(tmp_path, "t") == before
    session.sql(f"INSERT INTO t {source}").collect()
    assert snapshot(tmp_path, "t") != before
    verify_table(session, "t", schema, expected * 2)
    for _ in range(2):
        before = snapshot(tmp_path, "t")
        session.sql(f"INSERT OVERWRITE t {source}").collect()
        assert snapshot(tmp_path, "t") != before
        verify_table(session, "t", schema, expected)
    session.sql(f"CREATE OR REPLACE TABLE t USING iceberg AS {source}").collect()
    verify_table(session, "t", schema, expected)
    session.sql("CREATE TABLE fresh (a INT, v INT, n BIGINT) USING iceberg").collect()
    session.sql(
        f"MERGE INTO fresh USING ({source}) s ON fresh.a = s.a WHEN NOT MATCHED THEN INSERT *"
    ).collect()
    verify_table(session, "fresh", schema, expected)
    frame.writeTo("hc.ns.fresh").append()
    verify_table(session, "fresh", schema, expected * 2)


@pytest.mark.parametrize("keys", ["(k), (a)", "(a), (k)", "(k), (v), (a)"])
def test_aggregate_named_after_input_does_not_rebind_alias(session: Any, keys: str) -> None:
    source = f"SELECT k AS a, max(k) AS k FROM u GROUP BY GROUPING SETS ({keys})"
    for sql in (source, f"SELECT * FROM ({source}) q"):
        assert sorted(map(tuple, session.sql(sql).collect()), key=repr) == chain_rows(keys)
    session.sql(f"CREATE TABLE t USING iceberg AS {source}").collect()
    verify_table(session, "t", "struct<a:int,k:int>", chain_rows(keys))


@pytest.mark.parametrize(
    ("source", "reason"),
    [
        (
            "SELECT k IN (1,2) AS a, grouping_id() AS g FROM u "
            "GROUP BY CUBE(k IN (1,2), k IN (2,1,1))",
            EQUAL,
        ),
        ("SELECT k AS a, count(distinct *) AS n FROM u GROUP BY CUBE(k,a)", ALIAS),
        ("SELECT k AS a, count(distinct u.*) AS n FROM u GROUP BY CUBE(k,a)", ALIAS),
        ("SELECT k AS a, count(*) FROM u GROUP BY CUBE(k,a)", ALIAS),
        ("SELECT k AS a, min(__repark_grouping_key_0) AS n FROM u GROUP BY CUBE(k,a)", ALIAS),
        (
            "SELECT (SELECT sum(g) FROM (SELECT 1+k AS a, grouping_id() AS g FROM u "
            "GROUP BY CUBE(1+k,k+1)) q)",
            EQUAL,
        ),
    ],
)
def test_uncertain_shapes_do_not_reach_storage(
    session: Any, tmp_path: Path, source: str, reason: str
) -> None:
    before = snapshot(tmp_path, "u")
    for sql in (source, f"CREATE TABLE t USING iceberg AS {source}"):
        with pytest.raises(Exception, match=reason):
            session.sql(sql).collect()
    assert snapshot(tmp_path, "u") == before
    assert not (tmp_path / "wh" / "ns" / "t").exists()


@pytest.mark.parametrize("ansi", ["true", "false"])
def test_reordered_and_synonym_grouping_keys_stop_before_write(
    session: Any, tmp_path: Path, ansi: str
) -> None:
    session.conf.set("spark.sql.ansi.enabled", ansi)
    session.sql("CREATE TABLE u_syn (k INT, v INT, s STRING, d DATE) USING iceberg").collect()
    session.sql(
        "INSERT INTO u_syn VALUES (1, 10, 'x', DATE '2026-01-01'), "
        "(1, 20, 'xyz', DATE '2026-01-01'), (NULL, 10, NULL, NULL)"
    ).collect()
    session.sql("CREATE TABLE t_syn (g BIGINT, n BIGINT) USING iceberg").collect()
    session.sql("INSERT INTO t_syn VALUES (99, 99)").collect()
    root = tmp_path / "wh" / "ns" / "t_syn"
    before = {p: p.read_bytes() for p in root.rglob("*") if p.is_file()}
    for left, right in (
        ("k + 1 + 2", "2 + 1 + k"),
        ("len(s)", "length(s)"),
        ("char_length(s)", "length(s)"),
        ("character_length(s)", "length(s)"),
        ("left(s, 1)", "substring(s, 1, 1)"),
        ("substr(s, 1)", "substring(s, 1, 2147483647)"),
        ("round(k)", "round(k, 0)"),
        ("dateadd(d, k)", "date_add(d, k)"),
    ):
        source = (
            "SELECT grouping_id() AS g, count(*) AS n FROM u_syn "
            f"GROUP BY GROUPING SETS (({left}), (v), ({right}))"
        )
        for statement in (
            source,
            f"INSERT INTO t_syn {source}",
            f"CREATE TABLE fresh_syn USING iceberg AS {source}",
        ):
            with pytest.raises(Exception, match=EQUAL):
                session.sql(statement).collect()
            assert {p: p.read_bytes() for p in root.rglob("*") if p.is_file()} == before
            assert [tuple(row) for row in session.table("t_syn").collect()] == [(99, 99)]
            assert not session.catalog.tableExists("hc.ns.fresh_syn")
            assert not (root.parent / "fresh_syn").exists()
    control = (
        "SELECT grouping_id() AS g, count(*) AS n FROM u_syn "
        "GROUP BY GROUPING SETS ((round(k)), (v), (round(k, 1)))"
    )
    assert sum(row[1] for row in session.sql(control).collect()) == 9
