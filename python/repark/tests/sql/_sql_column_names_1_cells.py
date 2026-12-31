from __future__ import annotations

from pathlib import Path
from typing import Any

VIEW = "names_cells"
SCHEMA = "id INT, name STRING, score DOUBLE"
ROWS: tuple[tuple[Any, ...], ...] = ((1, "a", 1.5), (2, "b", None), (3, None, 2.25))
CATALOG = "names_cat"
STATEMENTS: dict[str, str] = {
    "add": f"SELECT id + 1 FROM {VIEW}",
    "sub-mul": f"SELECT id - 1, id * 2 FROM {VIEW}",
    "nested-arith": f"SELECT id * 2 - 1 FROM {VIEW}",
    "modulo": f"SELECT id % 2 FROM {VIEW}",
    "negate": f"SELECT -id FROM {VIEW}",
    "equal-not-equal": f"SELECT id = 1, id <> 1 FROM {VIEW}",
    "compare": f"SELECT id < 2, id <= 2, id > 2, id >= 2 FROM {VIEW}",
    "null-safe-equal": f"SELECT id <=> 1 FROM {VIEW}",
    "is-null": f"SELECT id IS NULL, name IS NOT NULL FROM {VIEW}",
    "not": f"SELECT NOT (id > 1) FROM {VIEW}",
    "and": f"SELECT id > 1 AND id < 3 FROM {VIEW}",
    "or": f"SELECT id = 1 OR id = 3 FROM {VIEW}",
    "between": f"SELECT id BETWEEN 1 AND 2 FROM {VIEW}",
    "in-list": f"SELECT id IN (1, 2) FROM {VIEW}",
    "bitwise": f"SELECT id & 1, id | 2, id ^ 3 FROM {VIEW}",
    "case-searched": f"SELECT CASE WHEN id > 1 THEN 'big' ELSE 'small' END FROM {VIEW}",
    "case-simple": f"SELECT CASE id WHEN 2 THEN 'two' END FROM {VIEW}",
    "concat-operator": f"SELECT name || '!' FROM {VIEW}",
    "upper-lower": f"SELECT upper(name), lower(name) FROM {VIEW}",
    "concat-three": f"SELECT concat(name, '-', name) FROM {VIEW}",
    "coalesce": f"SELECT coalesce(name, 'none') FROM {VIEW}",
    "abs-nested": f"SELECT abs(id - 3) FROM {VIEW}",
    "sum-distinct": f"SELECT sum(DISTINCT id) FROM {VIEW}",
    "double-times-decimal": f"SELECT score * 0.5 FROM {VIEW}",
    "double-plus-decimal": f"SELECT score + 1.25 FROM {VIEW}",
    "int-plus-decimal": f"SELECT id + 1.5 FROM {VIEW}",
    "literals": f"SELECT 5, 'abc', NULL, true FROM {VIEW}",
    "cast-columns": f"SELECT CAST(id AS BIGINT), CAST(name AS STRING) FROM {VIEW}",
    "cast-literal": f"SELECT CAST(1 AS INT) FROM {VIEW}",
    "aliases": f"SELECT id, name AS n, id + 1 AS k FROM {VIEW}",
    "qualified": f"SELECT {VIEW}.id + 1 FROM {VIEW}",
    "sum": f"SELECT sum(id) FROM {VIEW}",
    "count-star": f"SELECT count(*) FROM {VIEW}",
    "count-distinct": f"SELECT count(id), count(DISTINCT name) FROM {VIEW}",
    "aggregate-arith": f"SELECT max(id) + 1, min(id) - 1 FROM {VIEW}",
    "avg-mean": f"SELECT avg(score), mean(score) FROM {VIEW}",
    "aggregate-sum": f"SELECT sum(id) + count(*) FROM {VIEW}",
    "count-filter": f"SELECT count(id) FILTER (WHERE id > 1) FROM {VIEW}",
    "count-star-filter": f"SELECT count(*) FILTER (WHERE id > 1) FROM {VIEW}",
    "group-key": f"SELECT name, count(*) FROM {VIEW} GROUP BY name",
    "group-expression": f"SELECT id % 2, sum(id) FROM {VIEW} GROUP BY id % 2",
    "group-plus": f"SELECT id + 1, count(name) FROM {VIEW} GROUP BY id + 1",
    "having": f"SELECT sum(id) FROM {VIEW} GROUP BY name HAVING sum(id) > 1",
    "nested-calls": f"SELECT upper(concat(name, 'x')) FROM {VIEW}",
    "collect-list": f"SELECT collect_list(id) FROM {VIEW}",
    "bool-aggregates": f"SELECT bool_and(id > 0), bool_or(id > 2) FROM {VIEW}",
    "corr": f"SELECT corr(id, score) FROM {VIEW}",
    "where": f"SELECT id + 1 FROM {VIEW} WHERE id > 1",
    "limit": f"SELECT id + 1 FROM {VIEW} LIMIT 2",
    "distinct": f"SELECT DISTINCT id % 2 FROM {VIEW}",
    "subquery": f"SELECT x + 1 FROM (SELECT id AS x FROM {VIEW}) s",
    "cte": f"WITH c AS (SELECT id FROM {VIEW}) SELECT id * 10 FROM c",
    "join": f"SELECT a.id + b.id FROM {VIEW} a JOIN {VIEW} b ON a.id = b.id",
    "abs": f"SELECT abs(-1), abs(id) FROM {VIEW}",
    "greatest-least": f"SELECT greatest(id, 2), least(id, 2) FROM {VIEW}",
    "array": f"SELECT array(id, 2) FROM {VIEW}",
    "hex-crc": f"SELECT hex(id), crc32(name) FROM {VIEW}",
    "no-from": "SELECT 1 + 2, 'x' || 'y'",
    "column-and-literal": f"SELECT id, 7 FROM {VIEW}",
    "order-by": f"SELECT id + 1 FROM {VIEW} ORDER BY id",
}
WRITES: dict[str, str] = {
    "ctas": f"SELECT id + 1, upper(name), id FROM {VIEW}",
    "writeTo": f"SELECT id + 1, upper(name), id FROM {VIEW}",
}
SHAPES: dict[str, str] = {
    "aggregate": "SELECT id, count(*) FROM {view} WHERE {cut} GROUP BY id",
    "case": "SELECT id, CASE WHEN id > 1 THEN 'big' ELSE 'small' END FROM {view} WHERE {cut}",
    "add": "SELECT id, id + 1 FROM {view} WHERE {cut}",
}
MAKERS = ("ctas", "create", "save")
WRITERS = ("merge", "by-name")
ROUND_TRIPS = sorted(
    f"{shape}/{maker}/{writer}" for shape in SHAPES for maker in MAKERS for writer in WRITERS
)


def seed(session: Any) -> None:
    session.createDataFrame(list(ROWS), SCHEMA).createOrReplaceTempView(VIEW)


def schema_fields(frame: Any) -> list[list[Any]]:
    return [[field.name, dict(field.metadata)] for field in frame.schema.fields]


def arrow_fields(frame: Any) -> list[list[Any]]:
    fields = []
    for field in frame.toArrow().schema:
        metadata = {key.decode(): value.decode() for key, value in (field.metadata or {}).items()}
        fields.append([field.name, metadata])
    return fields


def written(session: Any, key: str) -> list[list[Any]]:
    table = f"{CATALOG}.ns.names_{key.lower()}"
    session.sql(f"DROP TABLE IF EXISTS {table}")
    if key == "ctas":
        session.sql(f"CREATE TABLE {table} AS {WRITES[key]}").collect()
    else:
        session.sql(WRITES[key]).writeTo(table).create()
    return schema_fields(session.table(table))


def measure(session: Any) -> dict[str, Any]:
    seed(session)
    found: dict[str, Any] = {}
    for key, text in STATEMENTS.items():
        frame = session.sql(text)
        found[key] = {"schema": schema_fields(frame), "arrow": arrow_fields(frame)}
    return found


def measure_writes(session: Any) -> dict[str, Any]:
    seed(session)
    session.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.ns")
    return {key: written(session, key) for key in WRITES}


def round_trip(session: Any, key: str) -> dict[str, Any]:
    shape, maker, writer = key.split("/")
    table = f"{CATALOG}.ns.trip_{shape}_{maker}_{writer.replace('-', '_')}"
    first = SHAPES[shape].format(view=VIEW, cut="id <= 2")
    again = SHAPES[shape].format(view=VIEW, cut="id >= 1")
    session.sql(f"DROP TABLE IF EXISTS {table}")
    if maker == "ctas":
        session.sql(f"CREATE TABLE {table} AS {first}").collect()
    elif maker == "create":
        session.sql(first).writeTo(table).create()
    else:
        session.sql(first).write.saveAsTable(table)
    if writer == "merge":
        statement = (
            f"MERGE INTO {table} AS t USING ({again}) AS s ON t.id = s.id "
            "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"
        )
    else:
        statement = f"INSERT INTO {table} BY NAME {again}"
    try:
        session.sql(statement).collect()
        outcome = "answered"
    except Exception:
        outcome = "refused"
    stored = session.table(table)
    return {
        "outcome": outcome,
        "columns": list(stored.columns),
        "rows": sorted([list(row) for row in stored.collect()]),
    }


def measure_round_trips(session: Any) -> dict[str, Any]:
    seed(session)
    session.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.ns")
    return {key: round_trip(session, key) for key in ROUND_TRIPS}


def catalog_settings(warehouse: Path) -> dict[str, str]:
    return {
        f"spark.sql.catalog.{CATALOG}": "org.apache.iceberg.spark.SparkCatalog",
        f"spark.sql.catalog.{CATALOG}.type": "hadoop",
        f"spark.sql.catalog.{CATALOG}.warehouse": str(warehouse),
    }
