from __future__ import annotations

import json
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

REFUSAL = r"\[UNRESOLVED_COLUMN\.WITH_SUGGESTION\] A column, variable, or function parameter"
SEEDED = [(1, 1), (2, 2), (3, 3)]
TWIN_SEEDED = [(1, 1, (5,)), (2, 2, (0,)), (3, 3, (2,))]

REFUSED = {
    "table_name": "DELETE FROM hc.ns.t AS a WHERE t.k > 1",
    "namespace_and_table": "DELETE FROM hc.ns.t AS a WHERE ns.t.k > 1",
    "upper_case_namespace_and_table": "DELETE FROM hc.ns.t AS a WHERE ns.T.K > 1",
    "upper_case_table": "DELETE FROM hc.ns.t AS a WHERE T.k > 1",
    "back_quoted": "DELETE FROM hc.ns.t AS a WHERE `t`.`k` > 1",
    "alias_without_as": "DELETE FROM hc.ns.t a WHERE t.k > 1",
    "full_name": "DELETE FROM hc.ns.t AS a WHERE hc.ns.t.k > 1",
    "alias_named_like_the_table": "DELETE FROM hc.ns.t AS t WHERE ns.t.k > 1",
    "alias_named_like_the_namespace": "DELETE FROM hc.ns.t AS ns WHERE ns.t.k > 1",
    "under_or": "DELETE FROM hc.ns.t AS a WHERE k = 1 OR t.v = 3",
}

ANSWERED = {
    "unaliased_table_name": ("DELETE FROM hc.ns.t WHERE t.k > 1", [(1, 1)]),
    "unaliased_namespace_and_table": ("DELETE FROM hc.ns.t WHERE ns.t.k > 1", [(1, 1)]),
    "alias_named_like_the_table": ("DELETE FROM hc.ns.t AS t WHERE t.k > 1", [(1, 1)]),
    "upper_case_alias_named_like_the_table": ("DELETE FROM hc.ns.t AS T WHERE t.k > 1", [(1, 1)]),
    "bare_column": ("DELETE FROM hc.ns.t AS a WHERE k > 1", [(1, 1)]),
}

ALIAS = "DELETE FROM hc.ns.t AS a WHERE a.k > 1"
ALIAS_TODAY = "qualified by the target alias a is refused"

UPDATE_REFUSED = {
    "alias_named_like_the_table_where": "UPDATE hc.ns.t AS t SET v = 0 WHERE ns.t.k > 1",
    "alias_named_like_the_table_set_value": "UPDATE hc.ns.t AS t SET v = ns.t.v + 1",
    "alias_named_like_the_table_set_target": "UPDATE hc.ns.t AS t SET ns.t.v = 0 WHERE k > 1",
    "namespace_and_table": "UPDATE hc.ns.t AS a SET v = 0 WHERE ns.t.k > 1",
}

UPDATE_ANSWERED = (
    "UPDATE hc.ns.t AS t SET v = 0 WHERE t.k > 1",
    [(1, 1), (2, 0), (3, 0)],
)

UPDATE_TODAY = {
    "update_where": "UPDATE hc.ns.t AS a SET v = 0 WHERE t.k > 1",
    "update_set": "UPDATE hc.ns.t AS a SET v = t.v + 1",
}
UPDATE_TODAY_ERROR = "No field named"

STRUCT_TWIN_REFUSED = {
    "table_name": "DELETE FROM hc.ns.t AS a WHERE t.k > 1",
    "namespace_and_table": "DELETE FROM hc.ns.t AS a WHERE ns.t.k > 1",
    "upper_case_table": "DELETE FROM hc.ns.t AS a WHERE T.k > 1",
}

STRUCT_TWIN_ANSWERED = {
    "unaliased_delete": ("DELETE FROM hc.ns.t WHERE t.k > 1", [(1, 1, (5,))]),
    "aliased_update": (
        "UPDATE hc.ns.t AS a SET v = 0 WHERE t.k > 1",
        [(1, 0, (5,)), (2, 2, (0,)), (3, 0, (2,))],
    ),
}

NESTED_REFUSED = "DELETE FROM hc.ns.t AS a WHERE t.a.x > 2"
NESTED_UNALIASED = ("DELETE FROM hc.ns.t WHERE t.a.x > 2", [(1, 1, (1,))])


@pytest.fixture
def door(tmp_path: Path) -> Iterator[tuple[Any, Path]]:
    import repark
    from repark._native import PyReparkSession

    root = tmp_path / "native"
    root.mkdir(parents=True, exist_ok=True)
    conf = {
        "spark.sql.ansi.enabled": "true",
        "spark.sql.session.timeZone": "UTC",
        "spark.sql.catalog.hc.type": "hadoop",
        "spark.sql.catalog.hc.warehouse": str(root),
    }
    previous = getattr(repark, "_ANSI_NATIVE", None)
    native = PyReparkSession.native(config=conf)
    native.register_late_catalogs(conf)
    native.create_namespace("hc", "ns", str(root / "ns"))
    repark._ANSI_NATIVE = native
    try:
        yield repark, root
    finally:
        repark._ANSI_NATIVE = previous


def seed(door: Any, columns: str, rows: str) -> None:
    door.sql(f"CREATE TABLE hc.ns.t ({columns})").collect()
    door.sql(f"INSERT INTO hc.ns.t VALUES {rows}").collect()


def seed_plain(door: Any) -> None:
    seed(door, "k INT, v INT", "(1, 1), (2, 2), (3, 3)")


def seed_twin(door: Any) -> None:
    seed(
        door,
        "k INT, v INT, t STRUCT<k: INT>",
        "(1, 1, named_struct('k', 5)), (2, 2, named_struct('k', 0)), (3, 3, named_struct('k', 2))",
    )


def seed_nested(door: Any) -> None:
    seed(
        door,
        "k INT, v INT, a STRUCT<x: INT>",
        "(1, 1, named_struct('x', 1)), (2, 2, named_struct('x', 3)), (3, 3, named_struct('x', 5))",
    )


def plain(value: Any) -> Any:
    if isinstance(value, dict):
        return tuple(plain(part) for part in value.values())
    if isinstance(value, tuple):
        return tuple(plain(part) for part in value)
    return value


def stored(door: Any) -> list[tuple[Any, ...]]:
    rows = door.sql("SELECT * FROM hc.ns.t").collect()
    return sorted((plain(tuple(row)) for row in rows), key=repr)


def metadata_state(root: Path) -> tuple[str, Any]:
    hints = sorted(root.rglob("t/metadata/version-hint.text"))
    assert len(hints) == 1, hints
    folder = hints[0].parent
    location = folder / f"v{hints[0].read_text().strip()}.metadata.json"
    current = json.loads(location.read_text()).get("current-snapshot-id")
    return location.name, current


def assert_refused_unchanged(door: Any, root: Path, sql: str, refusal: str) -> None:
    rows_before = stored(door)
    state_before = metadata_state(root)
    assert state_before[1] is not None
    with pytest.raises(Exception, match=refusal):
        door.sql(sql).collect()
    assert stored(door) == rows_before
    assert metadata_state(root) == state_before


@pytest.mark.parametrize("key", sorted(REFUSED))
def test_an_aliased_delete_target_named_by_part_of_its_name_is_refused_as_spark_refuses_it(
    door: tuple[Any, Path], key: str
) -> None:
    session, root = door
    seed_plain(session)
    assert_refused_unchanged(session, root, REFUSED[key], REFUSAL)
    assert stored(session) == SEEDED


@pytest.mark.parametrize("key", sorted(ANSWERED))
def test_the_unaliased_target_and_the_alias_named_like_the_table_store_sparks_rows(
    door: tuple[Any, Path], key: str
) -> None:
    session, _ = door
    sql, spark_rows = ANSWERED[key]
    seed_plain(session)
    session.sql(sql).collect()
    assert stored(session) == sorted(spark_rows, key=repr)


def test_the_alias_keeps_todays_refusal(door: tuple[Any, Path]) -> None:
    session, root = door
    seed_plain(session)
    assert_refused_unchanged(session, root, ALIAS, ALIAS_TODAY)


@pytest.mark.parametrize("key", sorted(UPDATE_REFUSED))
def test_an_aliased_update_target_named_by_two_or_more_parts_of_its_name_is_refused(
    door: tuple[Any, Path], key: str
) -> None:
    session, root = door
    seed_plain(session)
    assert_refused_unchanged(session, root, UPDATE_REFUSED[key], REFUSAL)
    assert stored(session) == SEEDED


def test_an_update_alias_named_like_the_table_stores_sparks_rows(door: tuple[Any, Path]) -> None:
    session, _ = door
    sql, spark_rows = UPDATE_ANSWERED
    seed_plain(session)
    session.sql(sql).collect()
    assert stored(session) == sorted(spark_rows, key=repr)


@pytest.mark.parametrize("key", sorted(UPDATE_TODAY))
def test_an_aliased_update_target_named_by_the_table_name_keeps_todays_refusal(
    door: tuple[Any, Path], key: str
) -> None:
    session, root = door
    seed_plain(session)
    assert_refused_unchanged(session, root, UPDATE_TODAY[key], UPDATE_TODAY_ERROR)


@pytest.mark.parametrize("key", sorted(STRUCT_TWIN_REFUSED))
def test_a_struct_column_named_like_the_table_is_refused_on_an_aliased_delete(
    door: tuple[Any, Path], key: str
) -> None:
    session, root = door
    seed_twin(session)
    assert_refused_unchanged(session, root, STRUCT_TWIN_REFUSED[key], REFUSAL)
    assert stored(session) == TWIN_SEEDED


@pytest.mark.parametrize("key", sorted(STRUCT_TWIN_ANSWERED))
def test_a_struct_column_named_like_the_table_answers_outside_the_aliased_delete(
    door: tuple[Any, Path], key: str
) -> None:
    session, _ = door
    sql, spark_rows = STRUCT_TWIN_ANSWERED[key]
    seed_twin(session)
    session.sql(sql).collect()
    assert stored(session) == sorted(spark_rows, key=repr)


def test_a_nested_path_under_the_table_name_is_refused_on_an_aliased_delete(
    door: tuple[Any, Path],
) -> None:
    session, root = door
    seed_nested(session)
    assert_refused_unchanged(session, root, NESTED_REFUSED, REFUSAL)


def test_a_nested_path_under_the_table_name_answers_on_the_unaliased_delete(
    door: tuple[Any, Path],
) -> None:
    session, _ = door
    seed_nested(session)
    sql, spark_rows = NESTED_UNALIASED
    session.sql(sql).collect()
    assert stored(session) == sorted(spark_rows, key=repr)
