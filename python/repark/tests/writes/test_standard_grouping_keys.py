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


@pytest.mark.parametrize("ansi", ["true", "false"])
@pytest.mark.parametrize("group", ["GROUPING SETS ((a), ())", "CUBE(a)", "ROLLUP(a)", "a"])
def test_disabling_single_alias_preserves_existing_target(
    session: Any, tmp_path: Path, ansi: str, group: str
) -> None:
    session.conf.set("spark.sql.ansi.enabled", ansi)
    session.conf.set("spark.sql.groupByAliases", "false")
    measure = "count(*)" if group == "a" else "grouping_id()"
    query = f"SELECT k AS a, {measure} AS g FROM u GROUP BY {group}"
    session.sql("CREATE TABLE t (a INT, g BIGINT) USING iceberg").collect()
    session.sql("INSERT INTO t VALUES (99, 99)").collect()
    root = tmp_path / "wh" / "ns" / "t"
    before = {p: p.read_bytes() for p in root.rglob("*") if p.is_file()}
    assert any(p.name.endswith(".metadata.json") for p in before)
    for _ in range(2):
        for sql in (query, f"SELECT * FROM ({query}) q", f"INSERT OVERWRITE t {query}"):
            with pytest.raises(Exception, match=ALIAS):
                session.sql(sql).collect()
        with pytest.raises(Exception, match=ALIAS):
            session.sql(query).writeTo("hc.ns.t").append()
        assert before == {p: p.read_bytes() for p in root.rglob("*") if p.is_file()}
        assert list(map(tuple, session.table("t").collect())) == [(99, 99)]
    control = f"SELECT k AS k, {measure} AS g FROM u GROUP BY {group.replace('a', 'k')}"
    assert len(session.sql(control).collect()) == (4 if group == "a" else 5)


@pytest.mark.parametrize(
    "keys",
    [
        "(NOT(k <> 1)), (k = 1)",
        "(1 = k), (NOT ((k != 1)))",
        "(k + v + 1), (v + k + 1), (1 + v + k)",
        "(1 + v + k), (v + k + 1), (k + v + 1)",
    ],
)
def test_uncertain_groups_are_checked_before_substitution(
    session: Any, tmp_path: Path, keys: str
) -> None:
    query = f"SELECT grouping_id() AS g, count(*) AS n FROM u GROUP BY GROUPING SETS ({keys})"
    for _ in range(2):
        with pytest.raises(Exception, match=EQUAL):
            session.sql(f"CREATE TABLE fresh USING iceberg AS {query}").collect()
        assert not session.catalog.tableExists("hc.ns.fresh")
        assert not (tmp_path / "wh" / "ns" / "fresh").exists()


@pytest.mark.parametrize("ansi", ["true", "false"])
def test_nullable_xor_in_projection_grouping_and_append(session: Any, ansi: str) -> None:
    session.conf.set("spark.sql.ansi.enabled", ansi)
    source = session.table("u")
    k, v = source.k, source.v
    frame = source.select(k.bitwiseXOR(k).alias("x"), k.bitwiseXOR(v).bitwiseXOR(k).alias("y"))
    expected = sorted([(0, 10), (0, 20), (None, None), (0, 20), (0, None)], key=repr)
    assert sorted(map(tuple, frame.collect()), key=repr) == expected
    session.sql("CREATE TABLE t (x INT, y INT) USING iceberg").collect()
    frame.writeTo("hc.ns.t").append()
    assert sorted(map(tuple, session.table("t").collect()), key=repr) == expected
    for expression, value in (("k ^ k", 0), ("k ^ 1 ^ k", 1)):
        query = f"SELECT {expression} AS x, count(*) AS n FROM u GROUP BY {expression}"
        assert sorted(map(tuple, session.sql(query).collect()), key=repr) == [(value, 4), (None, 1)]


@pytest.mark.parametrize("ansi", ["true", "false"])
@pytest.mark.parametrize(
    ("value", "key"),
    [
        ("k", "+a"),
        ("1", "a + 1"),
        ("1", "cast(a AS INT)"),
        ("1", "coalesce(a, 0)"),
        ("1", "abs(a)"),
        ("named_struct('b', 1)", "a.b"),
        ("named_struct('b', 1)", "a['b']"),
    ],
)
def test_disabling_nested_alias_preserves_target(
    session: Any, tmp_path: Path, ansi: str, value: str, key: str
) -> None:
    session.conf.set("spark.sql.ansi.enabled", ansi)
    session.conf.set("spark.sql.groupByAliases", "false")
    data_type = "STRUCT<b: INT>" if value.startswith("named_struct") else "INT"
    seed = "named_struct('b',99)" if data_type.startswith("STRUCT") else "99"
    session.sql(f"CREATE TABLE t (a {data_type}, g BIGINT) USING iceberg").collect()
    session.sql(f"INSERT INTO t VALUES ({seed}, 99)").collect()
    before = snapshot(tmp_path, "t")
    rows = session.table("t").collect()
    for group in (key, f"GROUPING SETS (({key}), ())", f"ROLLUP({key})", f"CUBE({key})"):
        measure = "count(*)" if group == key else "grouping_id()"
        query = f"SELECT {value} AS a, {measure} AS g FROM u GROUP BY {group}"
        for text in (
            query,
            f"INSERT OVERWRITE t {query}",
            f"CREATE TABLE fresh USING iceberg AS {query}",
        ):
            with pytest.raises(Exception, match=ALIAS):
                session.sql(text).collect()
        with pytest.raises(Exception, match=ALIAS):
            session.sql(query).writeTo("hc.ns.t").append()
        assert snapshot(tmp_path, "t") == before
        assert session.table("t").collect() == rows
        assert not (tmp_path / "wh" / "ns" / "fresh").exists()


@pytest.mark.parametrize("source", ["(SELECT * FROM u) q", "u JOIN (SELECT 1 AS f) r ON true"])
def test_disabled_aliases_allow_same_name_input(session: Any, source: str) -> None:
    session.conf.set("spark.sql.groupByAliases", "false")
    query = f"SELECT k AS k, count(*) AS n FROM {source} GROUP BY k"
    expected = [(1, 2), (2, 1), (3, 1), (None, 1)]
    assert sorted(map(tuple, session.sql(query).collect()), key=repr) == expected
    sets = f"SELECT k AS k, grouping_id() AS g FROM {source} GROUP BY GROUPING SETS ((k), ())"
    assert sorted(row.g for row in session.sql(sets).collect()) == [0, 0, 0, 0, 1]


def test_disabled_aliases_qualify_nested_physical_inputs(session: Any) -> None:
    session.conf.set("spark.sql.groupByAliases", "false")
    query = "SELECT k + 1 AS k, count(*) AS n FROM u GROUP BY k + 1"
    expected = [(2, 2), (3, 1), (4, 1), (None, 1)]
    assert sorted(map(tuple, session.sql(query).collect()), key=repr) == expected


@pytest.mark.parametrize("aliases", ["true", "false"])
def test_alias_and_relation_qualifiers(session: Any, aliases: str) -> None:
    session.conf.set("spark.sql.groupByAliases", aliases)
    for query in (
        "SELECT x.k AS x, count(*) n FROM u x GROUP BY x.k",
        "SELECT k AS x, count(*) n FROM u x GROUP BY x.k",
        "SELECT x.k AS k, count(*) n FROM u x JOIN (SELECT 1 f) r ON true GROUP BY k",
        "SELECT x.k AS k, count(*) n FROM (SELECT * FROM u) x GROUP BY k",
    ):
        expected = [(1, 2), (2, 1), (3, 1), (None, 1)]
        assert sorted(map(tuple, session.sql(query).collect()), key=repr) == expected
    for key in ("a.b", "GROUPING SETS ((a.b), ())"):
        query = f"SELECT named_struct('b', 1) AS a, count(*) AS n FROM u GROUP BY {key}"
        with pytest.raises(Exception, match=ALIAS):
            session.sql(query).collect()


def test_xor_temp_view_filter_preserves_integer_width(session: Any) -> None:
    session.sql(
        "CREATE TEMPORARY VIEW wide AS SELECT CAST(k AS BIGINT) AS k "
        "FROM VALUES (1), (4294967297), (CAST(NULL AS BIGINT)), (3) AS t(k)"
    ).collect()
    for expr in ("k ^ 1", "1 ^ k"):
        for condition in ("= 0", "IS NULL", "= 4294967296"):
            query = f"SELECT COUNT(*) AS n FROM wide WHERE ({expr}) {condition}"
            assert session.sql(query).collect()[0].n == 1
        query = f"SELECT ({expr}) ^ k AS x FROM wide"
        assert sorted((row.x for row in session.sql(query).collect()), key=repr) == [1, 1, 1, None]


@pytest.mark.parametrize("aliases", ["true", "false"])
def test_grouping_alias_needs_unique_input(session: Any, tmp_path: Path, aliases: str) -> None:
    session.conf.set("spark.sql.groupByAliases", aliases)
    session.sql("CREATE TABLE t (a INT, n BIGINT) USING iceberg").collect()
    session.sql("INSERT INTO t VALUES (99, 99)").collect()
    before = snapshot(tmp_path, "t")
    for value, key in (
        ("x.k", "k"),
        ("x.k", "K"),
        ("x.K", "k"),
        ("x.`k`", "k"),
        ("x.k", "`k`"),
        ("(x.k)", "k"),
        ("+x.k", "k"),
        ("(+x.k)", "(k)"),
    ):
        for group in (key, f"GROUPING SETS (({key}), ())"):
            measure = "count(*)" if group == key else "grouping_id()"
            query = f"SELECT {value} AS k, {measure} n FROM u x JOIN u y ON true GROUP BY {group}"
            for statement in (query, f"INSERT OVERWRITE t {query}"):
                with pytest.raises(Exception, match=ALIAS):
                    session.sql(statement).collect()
            assert snapshot(tmp_path, "t") == before
            assert list(map(tuple, session.table("t").collect())) == [(99, 99)]
    for key in ("a.b", "(a).b"):
        query = f"SELECT named_struct('b', 1) AS a, count(*) AS n FROM u a GROUP BY {key}"
        with pytest.raises(Exception, match=ALIAS):
            session.sql(query).collect()
    for query in (
        "SELECT 1 AS x, count(*) n FROM u x GROUP BY x.k",
        "SELECT k + 1 AS x, count(*) n FROM u x GROUP BY x.k",
        "SELECT k + 1 AS k, count(*) n FROM u k GROUP BY k.k",
        "SELECT k + 1 AS k, count(*) n FROM u k GROUP BY k",
        "SELECT named_struct('b', 1) AS a, count(*) AS n FROM u a GROUP BY a.k",
    ):
        assert sorted(row.n for row in session.sql(query).collect()) == [1, 1, 1, 2]


def test_struct_field_name_is_not_a_standalone_input(session: Any) -> None:
    session.sql(
        "CREATE TEMPORARY VIEW structs AS SELECT named_struct('k', val) AS x "
        "FROM VALUES (1), (1), (2), (CAST(NULL AS INT)) AS t(val)"
    ).collect()
    for key in ("k", "GROUPING SETS ((k), ())"):
        query = f"SELECT x.k AS k, count(*) AS n FROM structs GROUP BY {key}"
        session.conf.set("spark.sql.groupByAliases", "false")
        with pytest.raises(Exception, match=ALIAS):
            session.sql(query).collect()
        session.conf.set("spark.sql.groupByAliases", "true")
        expected = [1, 1, 2] if key == "k" else [1, 1, 2, 4]
        assert sorted(row.n for row in session.sql(query).collect()) == expected


def test_disabling_aliases_respects_case_sensitive_inputs(session: Any, tmp_path: Path) -> None:
    session.conf.set("spark.sql.caseSensitive", "true")
    session.conf.set("spark.sql.groupByAliases", "false")
    session.sql("CREATE TABLE t (a INT, g BIGINT) USING iceberg").collect()
    session.sql("INSERT INTO t VALUES (99, 99)").collect()
    before = snapshot(tmp_path, "t")
    for value, key in (
        ("k", "K"),
        ("k", "`K`"),
        ("`k`", "`K`"),
        ("(k)", "K"),
        ("+k", "K"),
        ("x.k", "K"),
        ("x.k", "`K`"),
    ):
        query = (
            f"SELECT {value} AS {key}, grouping_id() AS g FROM u x "
            f"GROUP BY GROUPING SETS (({key}), ())"
        )
        for statement in (query, f"INSERT OVERWRITE t {query}"):
            with pytest.raises(Exception, match=f"{ALIAS}|UNRESOLVED_COLUMN"):
                session.sql(statement).collect()
        assert snapshot(tmp_path, "t") == before
        assert list(map(tuple, session.table("t").collect())) == [(99, 99)]
    query = "SELECT x.k AS `K`, count(*) AS n FROM u x GROUP BY k"
    assert sorted(row.n for row in session.sql(query).collect()) == [1, 1, 1, 2]
