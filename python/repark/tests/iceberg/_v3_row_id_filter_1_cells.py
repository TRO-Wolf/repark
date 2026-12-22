"""Tables and queries of `test_v3_row_id_filter_1.py`, run on both engines."""

from __future__ import annotations

import json
from typing import Any

SEQUENCE = "_last_updated_sequence_number"
MERGE_ON_READ = "".join(
    f", 'write.{kind}.mode'='merge-on-read'" for kind in ("delete", "update", "merge")
)
TABLES: dict[str, tuple[str, int, str, tuple[str, ...]]] = {
    "plain": ("", 3, "", ()),
    "vectors": (
        "",
        3,
        MERGE_ON_READ,
        ("DELETE FROM {T} WHERE id = 2", "UPDATE {T} SET v = 'u' WHERE id = 4"),
    ),
    "rewritten": (
        "",
        3,
        "",
        ("DELETE FROM {T} WHERE id = 2", "UPDATE {T} SET v = 'u' WHERE id = 4"),
    ),
    "evolved": (
        "",
        3,
        "",
        (
            "ALTER TABLE {T} ADD COLUMN extra INT",
            "ALTER TABLE {T} RENAME COLUMN v TO w",
            "INSERT INTO {T} VALUES (7, 'g', 70)",
        ),
    ),
    "partitioned": ("PARTITIONED BY (v)", 3, "", ("DELETE FROM {T} WHERE id = 2",)),
    "upgraded": ("", 2, "", ("ALTER TABLE {T} SET TBLPROPERTIES ('format-version'='3')",)),
}
QUERIES: dict[str, str] = {
    "all": f"SELECT id, _row_id, {SEQUENCE} FROM {{T}}",
    "equal": "SELECT id FROM {T} WHERE _row_id = 2",
    "equal, projected": f"SELECT _row_id, id, {SEQUENCE} FROM {{T}} WHERE _row_id = 2",
    "literal first": "SELECT id FROM {T} WHERE 2 = _row_id",
    "range": "SELECT id FROM {T} WHERE _row_id > 1 AND _row_id <= 4",
    "in": "SELECT id FROM {T} WHERE _row_id IN (0, 3, 99)",
    "null": "SELECT id FROM {T} WHERE _row_id IS NULL",
    "not": "SELECT id FROM {T} WHERE NOT (_row_id = 2)",
    "or": "SELECT id FROM {T} WHERE _row_id = 2 OR id = 1",
    "and": "SELECT id FROM {T} WHERE _row_id = 2 AND id = 3",
    "sequence": f"SELECT id FROM {{T}} WHERE {SEQUENCE} = 2",
    "sequence count": f"SELECT count(*) AS n FROM {{T}} WHERE {SEQUENCE} = 1",
    "both": f"SELECT id FROM {{T}} WHERE _row_id = 0 AND {SEQUENCE} = 1",
    "wildcard": "SELECT * FROM {T} WHERE _row_id = 2",
    "wildcard except": "SELECT * EXCEPT (id), _row_id FROM {T} WHERE _row_id < 3",
    "limit": "SELECT _row_id FROM {T} WHERE _row_id = 3 LIMIT 1",
    "group": f"SELECT {SEQUENCE}, count(*) AS n FROM {{T}} WHERE _row_id < 100 GROUP BY 1",
    "text literal": "SELECT id FROM {T} WHERE _row_id = '2'",
    "alias": "SELECT x.id FROM {T} x WHERE x._row_id = 2",
    "upper case": "SELECT id FROM {T} WHERE _ROW_ID = 2",
    "no match": "SELECT id FROM {T} WHERE _row_id = 9999",
    "join": "SELECT a.id, k.x FROM {T} a JOIN {N}.k k ON a._row_id = k.r",
    "join on sequence": f"SELECT a.id, k.x FROM {{T}} a JOIN {{N}}.k k ON a.{SEQUENCE} = k.r",
    "self join": "SELECT a.id, b.id FROM {T} a JOIN {T} b ON a._row_id = b._row_id",
    "left join": "SELECT a.id, a._row_id, k.x FROM {T} a LEFT JOIN {N}.k k ON a._row_id = k.r",
    "full join": "SELECT a.id, k.x FROM {T} a FULL OUTER JOIN {N}.k k ON a._row_id = k.r",
    "semi join": "SELECT * FROM {T} a LEFT SEMI JOIN {N}.k k ON a._row_id = k.r",
    "anti join": "SELECT a.id FROM {T} a LEFT ANTI JOIN {N}.k k ON a._row_id = k.r",
    "comma join": "SELECT a.id, k.x FROM {T} a, {N}.k k WHERE a._row_id = k.r",
    "three tables": (
        "SELECT a.id, b.id, k.x FROM {T} a JOIN {T} b ON a._row_id = b._row_id "
        "JOIN {N}.k k ON k.r = b._row_id"
    ),
    "join, filtered": (
        "SELECT a.id, k.x FROM {T} a JOIN {N}.k k ON a.id = k.r + 1 WHERE a._row_id = 2"
    ),
    "join, wildcard": "SELECT * FROM {T} a JOIN {N}.k k ON a._row_id = k.r",
    "join, one wildcard": "SELECT a.*, k.x FROM {T} a JOIN {N}.k k ON a._row_id = k.r",
    "join, no alias": "SELECT id, x FROM {T} JOIN {N}.k ON _row_id = r",
    "join a view": "SELECT a.id, q.x FROM {T} a JOIN keys q ON a._row_id = q.r",
    "join a view's own name": (
        "SELECT a.id, q._row_id FROM {T} a JOIN renamed q ON a._row_id = q._row_id"
    ),
}


def prepare(session: Any, space: str) -> None:
    """Create the tables and the two views."""
    session.sql(f"CREATE NAMESPACE {space}")
    session.sql(f"CREATE TABLE {space}.k (r BIGINT, x STRING) USING iceberg")
    session.sql(f"INSERT INTO {space}.k VALUES (0, 'zero'), (2, 'two'), (5, 'five'), (77, 'none')")
    session.sql(f"CREATE OR REPLACE TEMPORARY VIEW keys AS SELECT * FROM {space}.k")
    session.sql(
        f"CREATE OR REPLACE TEMPORARY VIEW renamed AS SELECT r AS _row_id, x FROM {space}.k"
    )
    for name, (layout, version, modes, statements) in TABLES.items():
        table = f"{space}.{name}"
        session.sql(
            f"CREATE TABLE {table} (id BIGINT, v STRING) USING iceberg {layout} "
            f"TBLPROPERTIES ('format-version'='{version}'{modes})"
        )
        session.sql(f"INSERT INTO {table} VALUES (1, 'a'), (2, 'b'), (3, 'a')")
        session.sql(f"INSERT INTO {table} VALUES (4, 'b'), (5, 'a'), (6, 'c')")
        for statement in statements:
            session.sql(statement.replace("{T}", table))


def answer(session: Any, space: str, table: str, query: str) -> dict[str, Any]:
    """Return one query's column names and sorted rows."""
    text = QUERIES[query].replace("{T}", f"{space}.{table}").replace("{N}", space)
    frame = session.sql(text)
    rows = sorted((list(row) for row in frame.collect()), key=json.dumps)
    return {"columns": list(frame.columns), "rows": rows}
