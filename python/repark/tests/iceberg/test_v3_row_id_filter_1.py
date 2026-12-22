"""Filters and join keys on `_row_id` and `_last_updated_sequence_number` answer as Spark does.

The first test compares with recorded Spark answers. The second generates tables and filters and
compares each filtered read with the unfiltered read of the same table.
"""

from __future__ import annotations

import json
import operator
import random
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from _v3_row_id_filter_1_cells import QUERIES, SEQUENCE, TABLES, answer, prepare

from repark import ReparkSession

ORACLE = json.loads(
    (Path(__file__).parent / "v3_row_id_filter_1_spark_oracle.json").read_text(encoding="utf-8")
)
COLUMNS = ("id", "v", "_row_id", SEQUENCE)
Row = dict[str, Any]
Node = tuple[Any, ...]
COMPARE = {"=": operator.eq, "<>": operator.ne, "<": operator.lt, ">=": operator.ge}
HISTORIES = 12
FILTERS = 40


@pytest.fixture
def session(tmp_path: Path) -> Iterator[Any]:
    """Yield a session with a local catalog."""
    opened = (
        ReparkSession.builder.config("repark.sql.allowCreateFormatVersion3", "true")
        .config("spark.sql.catalog.rec.type", "hadoop")
        .config("spark.sql.catalog.rec.warehouse", str(tmp_path))
        .getOrCreate()
    )
    yield opened
    opened.stop()


def test_filters_and_joins_answer_as_spark(session: Any) -> None:
    prepare(session, "rec.ns")
    assert set(ORACLE) == {f"{table}: {query}" for table in TABLES for query in QUERIES}
    different = {}
    for table in TABLES:
        for query in QUERIES:
            try:
                seen = answer(session, "rec.ns", table, query)
            except Exception as error:
                seen = {"error": str(error)[:200]}
            if seen != ORACLE[f"{table}: {query}"]:
                different[f"{table}: {query}"] = seen
    assert different == {}


def _text(node: Node) -> str:
    if node[0] == "NOT":
        return f"NOT ({_text(node[1])})"
    if node[0] in ("AND", "OR"):
        return f"({_text(node[1])} {node[0]} {_text(node[2])})"
    sign, column, value = node
    return f"{column} {sign} " + (f"'{value}'" if isinstance(value, str) else str(value))


def _holds(node: Node, row: Row) -> bool | None:
    if node[0] == "NOT":
        value = _holds(node[1], row)
        return None if value is None else not value
    if node[0] in ("AND", "OR"):
        sides = (_holds(node[1], row), _holds(node[2], row))
        decides = node[0] == "OR"
        if decides in sides:
            return decides
        return None if None in sides else not decides
    sign, column, value = node
    return None if row[column] is None else COMPARE[sign](row[column], value)


def _filter(generator: random.Random, rows: list[Row], depth: int = 0) -> Node:
    shape = generator.random()
    if depth < 2 and shape < 0.45:
        word = generator.choice(("AND", "OR"))
        return (word, _filter(generator, rows, depth + 1), _filter(generator, rows, depth + 1))
    if depth < 2 and shape < 0.55:
        return ("NOT", _filter(generator, rows, depth + 1))
    column = generator.choice(("_row_id", "_row_id", SEQUENCE, "id", "v"))
    known = [row[column] for row in rows if row[column] is not None]
    value = generator.choice(known) if known else 1
    if column != "v" and generator.random() < 0.2:
        value += generator.choice((-1, 1, 1000))
    return (generator.choice(("=", "=", "=", "<>", "<", ">=")), column, value)


def _history(session: Any, generator: random.Random, table: str) -> None:
    mode = generator.choice(("copy-on-write", "merge-on-read"))
    version = generator.choice((2, 3, 3))
    layout = generator.choice(("", "PARTITIONED BY (v)", "PARTITIONED BY (bucket(3, id))"))
    session.sql(
        f"CREATE TABLE {table} (id BIGINT, v STRING) USING iceberg {layout} TBLPROPERTIES ("
        f"'format-version'='{version}', 'write.delete.mode'='{mode}', "
        f"'write.update.mode'='{mode}', 'write.parquet.row-group-size-bytes'='2048', "
        "'write.parquet.page-row-limit'='50')"
    )
    first = 0
    for step in range(generator.randint(3, 6)):
        count = generator.choice((1, 7, 400))
        session.sql(
            f"INSERT INTO {table} SELECT id, concat('p', CAST(id % 3 AS STRING)) "
            f"FROM range({first}, {first + count})"
        )
        first += count
        if step == 1 and version == 2:
            session.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('format-version'='3')")
        if step == 2 and generator.random() < 0.5:
            session.sql(f"ALTER TABLE {table} ADD COLUMN extra{step} INT")
            session.sql(f"ALTER TABLE {table} DROP COLUMN extra{step}")
        chosen = generator.random()
        if chosen < 0.4:
            session.sql(f"DELETE FROM {table} WHERE id % 11 = {generator.randint(0, 10)}")
        elif chosen < 0.7:
            session.sql(f"UPDATE {table} SET v = 'u' WHERE id % 13 = {generator.randint(0, 12)}")


def test_a_filtered_read_returns_the_rows_of_the_unfiltered_read(session: Any) -> None:
    session.sql("CREATE NAMESPACE rec.ns")
    names = ", ".join(COLUMNS)
    answered = 0
    for number in range(HISTORIES):
        generator = random.Random(20261222 + number)
        table = f"rec.ns.t{number}"
        _history(session, generator, table)
        rows = [
            dict(zip(COLUMNS, row, strict=True))
            for row in session.sql(f"SELECT {names} FROM {table}").collect()
        ]
        assert len({row["_row_id"] for row in rows}) == len(rows)
        for _ in range(FILTERS):
            node = _filter(generator, rows)
            text = _text(node)
            want = sorted(tuple(row.values()) for row in rows if _holds(node, row))
            query = f"SELECT {names} FROM {table} WHERE {text}"
            seen = sorted(tuple(row) for row in session.sql(query).collect())
            assert seen == want, f"history {number}: {text}"
            only = session.sql(f"SELECT id FROM {table} WHERE {text}").collect()
            assert sorted(row[0] for row in only) == sorted(row[0] for row in want), text
            answered += bool(want)
    assert answered > HISTORIES * FILTERS // 3


def test_changelog_columns_filter_too(session: Any) -> None:
    session.sql("CREATE NAMESPACE rec.ns")
    session.sql("CREATE TABLE rec.ns.t (id BIGINT) USING iceberg")
    session.sql("INSERT INTO rec.ns.t VALUES (1), (2)")
    session.sql("INSERT INTO rec.ns.t VALUES (3)")
    for text, expected in (
        ("_change_type = 'INSERT'", [1, 2, 3]),
        ("_change_type = 'DELETE'", []),
        ("_change_ordinal = 1", [3]),
        ("_change_ordinal = 0 AND id = 2", [2]),
    ):
        rows = session.sql(f"SELECT id FROM rec.ns.t.changes WHERE {text}").collect()
        assert sorted(row[0] for row in rows) == expected, text


@pytest.mark.parametrize(
    ("query", "kind"),
    [
        ("SELECT id FROM {T} WHERE _row_id IN (SELECT r FROM {N}.k)", "subqueries"),
        ("WITH c AS (SELECT _row_id AS r FROM {T}) SELECT r FROM c", "CTEs"),
        ("SELECT a._row_id FROM {T} a JOIN {T} b USING (id)", "USING"),
    ],
)
def test_forms_that_are_not_served_say_so(session: Any, query: str, kind: str) -> None:
    session.sql("CREATE NAMESPACE rec.ns")
    for name in ("t", "k"):
        session.sql(
            f"CREATE TABLE rec.ns.{name} (id BIGINT, r BIGINT) USING iceberg "
            "TBLPROPERTIES ('format-version'='3')"
        )
    with pytest.raises(Exception, match="V3-ROWID-2") as refused:
        session.sql(query.replace("{T}", "rec.ns.t").replace("{N}", "rec.ns")).collect()
    assert kind in str(refused.value)
