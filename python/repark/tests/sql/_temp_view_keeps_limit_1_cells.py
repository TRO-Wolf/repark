from __future__ import annotations

import re
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

CATALOG = "tvl"
ANSI_KEY = "spark.sql.ansi.enabled"
ZONE_KEY = "spark.sql.session.timeZone"
MODES = {"on": "true", "off": "false"}
TABLES = {"t16": f"{CATALOG}.db.t16", "t1": f"{CATALOG}.db.t1", "t16x2": f"{CATALOG}.db.t16x2"}
VALUES = "VALUES " + ", ".join(f"({i}, {(i * 7) % 5})" for i in range(1, 17)) + " AS s(id, k)"
BODIES = {
    "limit": "SELECT id FROM {t} LIMIT 3",
    "top3": "SELECT id FROM {t} ORDER BY id DESC LIMIT 3",
    "offset": "SELECT id FROM {t} ORDER BY id DESC LIMIT 3 OFFSET 2",
    "subquery": "SELECT id FROM (SELECT id FROM {t} ORDER BY id DESC LIMIT 3) s WHERE id > 0",
    "join": (
        "SELECT a.id FROM (SELECT id FROM {t} ORDER BY id DESC LIMIT 3) a JOIN {t} b ON a.id = b.id"
    ),
    "union": (
        "SELECT id FROM (SELECT id FROM {t} ORDER BY id DESC LIMIT 3) a "
        "UNION ALL SELECT id FROM (SELECT id FROM {t} ORDER BY id LIMIT 2) b"
    ),
    "aggregate-over-limit": (
        "SELECT max(id) AS id, count(*) AS c FROM (SELECT id FROM {t} ORDER BY id DESC LIMIT 3) x"
    ),
    "agg2": "SELECT k AS id, count(*) AS c FROM {t} GROUP BY k ORDER BY c DESC, k LIMIT 2",
    "agg-limit": "SELECT k AS id, count(*) AS c FROM {t} GROUP BY k LIMIT 2",
    "window-over-limit": (
        "SELECT id, row_number() OVER (ORDER BY id) AS rn "
        "FROM (SELECT id FROM {t} ORDER BY id DESC LIMIT 3) x"
    ),
    "limit-over-window": (
        "SELECT id, rank() OVER (PARTITION BY k ORDER BY id) AS r FROM {t} ORDER BY id DESC LIMIT 3"
    ),
    "no-limit": "SELECT id FROM {t} WHERE id > 13",
}
COLUMNS = {"top3": "id INT", "agg2": "id INT, c BIGINT"}
ORDERED = "SELECT * FROM {v} ORDER BY 1"
READS = {
    "ordered": (ORDERED, "ordered"),
    "star": ("SELECT * FROM {v}", "sorted"),
    "star-rowcount": ("SELECT * FROM {v}", "rowcount"),
    "where-rowcount": ("SELECT * FROM {v} WHERE id > 0", "rowcount"),
    "where": ("SELECT * FROM {v} WHERE id > 0", "sorted"),
    "count": ("SELECT count(*) FROM {v}", "ordered"),
    "distinct": ("SELECT DISTINCT id FROM {v}", "sorted"),
    "group": ("SELECT id % 2 AS g, count(*) AS n FROM {v} GROUP BY id % 2", "sorted"),
    "join-table": ("SELECT v.id FROM {v} v JOIN {t} t ON v.id = t.id", "sorted"),
    "self-join": ("SELECT a.id FROM {v} a JOIN {v} b ON a.id = b.id", "sorted"),
    "union-self": ("SELECT id FROM {v} UNION ALL SELECT id FROM {v}", "sorted"),
    "window": ("SELECT id, row_number() OVER (ORDER BY id) AS rn FROM {v}", "sorted"),
    "limit-below": (
        "SELECT count(*) FROM (SELECT * FROM {v} LIMIT 1) q WHERE id >= 14",
        "ordered",
    ),
    "limit-below-2": (
        "SELECT count(*) FROM (SELECT * FROM {v} LIMIT 2) q WHERE id >= 14",
        "ordered",
    ),
    "limit-above": ("SELECT count(*) FROM (SELECT * FROM {v} LIMIT 10) q", "ordered"),
    "scalar": ("SELECT (SELECT count(*) FROM {v}) AS n", "ordered"),
    "in": ("SELECT count(*) FROM {t} WHERE id IN (SELECT id FROM {v})", "ordered"),
    "exists": (
        "SELECT count(*) FROM {t} t WHERE EXISTS (SELECT 1 FROM {v} v WHERE v.id = t.id)",
        "ordered",
    ),
}
DEFECTS: dict[str, tuple[str, str, str, str]] = {
    "files.sixteen.ordered": ("sql", "top3", "t16", "ordered"),
    "files.one.aggregate-count": ("sql", "agg2", "t1", "count"),
    "files.one.aggregate-ordered": ("sql", "agg2", "t1", "ordered"),
    "files.one.aggregate-limit-count": ("sql", "agg-limit", "t1", "count"),
    "files.one.aggregate-limit-rowcount": ("sql", "agg-limit", "t1", "star-rowcount"),
    "body.limit.star-rowcount": ("sql", "limit", "t16", "star-rowcount"),
    "body.limit.where-rowcount": ("sql", "limit", "t16", "where-rowcount"),
    "body.offset.ordered": ("sql", "offset", "t16", "ordered"),
    "body.offset.paired-files": ("sql", "offset", "t16x2", "ordered"),
    "body.subquery.count": ("sql", "subquery", "t16", "count"),
    "body.join.ordered": ("sql", "join", "t16", "ordered"),
    "body.union.ordered": ("sql", "union", "t16", "ordered"),
    "body.aggregate-over-limit.star": ("sql", "aggregate-over-limit", "t16", "star"),
    "body.window-over-limit.star": ("sql", "window-over-limit", "t16", "star"),
    "body.limit-over-window.ordered": ("sql", "limit-over-window", "t16", "ordered"),
    "read.count": ("sql", "join", "t16", "count"),
    "read.distinct": ("sql", "agg2", "t16", "distinct"),
    "read.group": ("sql", "top3", "t16", "group"),
    "read.join-table": ("sql", "top3", "t16", "join-table"),
    "read.self-join": ("sql", "top3", "t16", "self-join"),
    "read.union-self": ("sql", "top3", "t16", "union-self"),
    "read.window": ("sql", "top3", "t16", "window"),
    "read.limit-below": ("sql", "top3", "t16", "limit-below-2"),
    "read.limit-above": ("sql", "join", "t16", "limit-above"),
    "read.scalar": ("sql", "join", "t16", "scalar"),
    "read.in": ("sql", "top3", "t16", "in"),
    "read.exists": ("sql", "top3", "t16", "exists"),
    "read.view-over-view-2": ("sql", "top3", "t16", "view-2"),
    "read.view-over-view-3": ("sql", "top3", "t16", "view-3"),
    "frame.order-by": ("sql", "top3", "t16", "frame-order-by"),
    "frame.filter-count": ("sql", "agg2", "t16", "frame-filter-count"),
    "frame.count": ("sql", "join", "t16", "frame-count"),
    "frame.join": ("sql", "top3", "t16", "frame-join"),
    "frame.limit-count": ("sql", "join", "t16", "frame-limit-count"),
    "stored.insert-select": ("sql", "top3", "t16", "stored-insert-select"),
    "stored.ctas-ordered": ("sql", "top3", "t16", "stored-ctas-ordered"),
    "stored.merge-update": ("sql", "top3", "t16", "stored-merge-update"),
    "stored.merge-insert": ("sql", "top3", "t16", "stored-merge-insert"),
    "stored.merge-delete": ("sql", "top3", "t16", "stored-merge-delete"),
    "stored.frame-insert-into": ("sql", "top3", "t16", "stored-frame-insert-into"),
    "stored.aggregate-merge-update": ("sql", "agg2", "t1", "stored-merge-update"),
    "stored.settings.ansi.insert-select": ("sql-ansi", "top3", "t16", "stored-insert-select"),
    "stored.settings.ansi.merge-insert": ("sql-ansi", "top3", "t16", "stored-merge-insert"),
    "stored.settings.ansi.merge-delete": ("sql-ansi", "top3", "t16", "stored-merge-delete"),
    "stored.settings.ansi.frame-insert-select": (
        "frame-ansi",
        "top3",
        "t16",
        "stored-insert-select",
    ),
    "stored.settings.ansi.frame-merge-insert": ("frame-ansi", "top3", "t16", "stored-merge-insert"),
    "maker.temporary": ("temporary", "top3", "t16", "ordered"),
    "maker.or-replace": ("or-replace", "top3", "t16", "ordered"),
    "maker.column-list": ("columns", "top3", "t16", "ordered"),
    "maker.frame-over-sql-view": ("frame-over-sql", "top3", "t16", "ordered"),
    "source.values-count": ("sql", "limit", "values", "count"),
    "source.sql-view": ("sql", "top3", "sql-view", "ordered"),
    "source.frame-view": ("sql", "top3", "frame-view", "ordered"),
    "source.parquet-frame": ("sql", "agg2", "parquet", "ordered"),
    "settings.ansi.sql-view": ("sql-ansi", "top3", "t16", "ordered"),
    "settings.zone.sql-view": ("sql-zone", "top3", "t16", "ordered"),
    "settings.ansi.frame-view": ("frame-ansi", "top3", "t16", "ordered"),
    "settings.zone.frame-view": ("frame-zone", "top3", "t16", "ordered"),
}
CONTROLS: dict[str, tuple[str, str, str, str]] = {
    "control.frame-view": ("frame", "top3", "t16", "ordered"),
    "control.cte": ("cte", "top3", "t16", "ordered"),
    "control.inline": ("inline", "top3", "t16", "ordered"),
    "control.persistent-view": ("persistent", "top3", "t16", "ordered"),
    "control.cached-frame-view": ("cached", "top3", "t16", "ordered"),
    "control.no-limit": ("sql", "no-limit", "t16", "ordered"),
    "control.plain-read": ("sql", "top3", "t16", "star"),
    "control.ctas": ("sql", "top3", "t16", "stored-ctas"),
    "control.insert-overwrite": ("sql", "top3", "t16", "stored-insert-overwrite"),
    "control.frame-write-to": ("sql", "top3", "t16", "stored-frame-write-to"),
    "control.refuse.nested-depth": ("sql", "top3", "t16", "refuse-nested-depth"),
    "control.refuse.dropped-view": ("sql", "top3", "t16", "refuse-dropped-view"),
    "control.read.count-from-statistics": ("sql", "top3", "t16", "count"),
    "control.read.distinct": ("sql", "top3", "t16", "distinct"),
    "control.read.scalar": ("sql", "top3", "t16", "scalar"),
    "control.read.limit-above": ("sql", "top3", "t16", "limit-above"),
    "control.read.filter-into-view": ("sql", "agg2", "t16", "where"),
    "control.frame.limit-count": ("sql", "top3", "t16", "frame-limit-count"),
    "control.schema-fixed": ("sql", "top3", "t16", "schema-fixed"),
    "control.settings-captured": ("sql", "top3", "t16", "settings-captured"),
    "control.table-replaced": ("sql", "top3", "t16", "table-replaced"),
    "control.read.input-files": ("sql", "top3", "parquet", "input-files"),
}
CELLS = sorted([*DEFECTS, *CONTROLS])
TARGET = ", ".join(f"({i}, -1)" for i in range(0, 17))


def stem_of(key: str, mode: str) -> str:
    return f"{key}_{mode}".replace(".", "_").replace("-", "_")


def condition_of(error: Exception) -> str:
    getter = getattr(error, "getCondition", None)
    condition = getter() if callable(getter) else None
    if condition:
        return str(condition)
    found = re.search(r"\[([A-Z][A-Z_]+(?:\.[A-Z_]+)?)\]", str(error))
    return found.group(1) if found else type(error).__name__


def shaped(rows: list[Any], shape: str) -> list[list[Any]]:
    values = [list(row) for row in rows]
    if shape == "rowcount":
        return [[len(values)]]
    if shape == "sorted":
        return sorted(values, key=repr)
    return values


def source_of(session: Any, source: str, stem: str, parquet: Path) -> str:
    if source in TABLES:
        return TABLES[source]
    if source == "values":
        return VALUES
    holder = f"h_{stem}"
    if source == "sql-view":
        session.sql(f"CREATE TEMP VIEW {holder} AS SELECT * FROM {TABLES['t16']}").collect()
    elif source == "frame-view":
        session.table(TABLES["t16"]).filter("id > 0").createOrReplaceTempView(holder)
    else:
        session.read.parquet(str(parquet)).createOrReplaceTempView(holder)
    return holder


def make_view(session: Any, maker: str, view: str, body: str, mode: str) -> tuple[str, str]:
    other = MODES["off" if mode == "on" else "on"]
    if maker in ("sql", "sql-ansi", "sql-zone"):
        if maker == "sql-ansi":
            session.conf.set(ANSI_KEY, other)
        if maker == "sql-zone":
            session.sql("SET TIME ZONE 'UTC'").collect()
        session.sql(f"CREATE TEMP VIEW {view} AS {body}").collect()
    elif maker in ("frame", "frame-ansi", "frame-zone"):
        if maker == "frame-ansi":
            session.conf.set(ANSI_KEY, other)
        if maker == "frame-zone":
            session.sql("SET TIME ZONE 'UTC'").collect()
        session.sql(body).createOrReplaceTempView(view)
    elif maker == "temporary":
        session.sql(f"CREATE TEMPORARY VIEW {view} AS {body}").collect()
    elif maker == "or-replace":
        session.sql(f"CREATE OR REPLACE TEMP VIEW {view} AS {body}").collect()
    elif maker == "columns":
        session.sql(f"CREATE TEMP VIEW {view} (n) AS {body}").collect()
    elif maker == "frame-over-sql":
        session.sql(f"CREATE TEMP VIEW {view}_sql AS {body}").collect()
        session.table(f"{view}_sql").createOrReplaceTempView(view)
    elif maker == "cached":
        session.sql(body).cache().createOrReplaceTempView(view)
    elif maker == "persistent":
        session.sql(f"CREATE VIEW default.{view} AS {body}").collect()
        return f"default.{view}", ""
    elif maker == "cte":
        return view, f"WITH {view} AS ({body}) "
    elif maker == "inline":
        return f"({body}) {view}", ""
    session.conf.set(ANSI_KEY, MODES[mode])
    if maker.endswith("zone"):
        session.sql("SET TIME ZONE 'America/Los_Angeles'").collect()
    return view, ""


def stored(session: Any, read: str, view: str, stem: str, columns: str) -> list[list[Any]]:
    table = f"{CATALOG}.db.s_{stem}"
    if read == "stored-insert-select":
        session.sql(f"CREATE TABLE {table} ({columns}) USING iceberg").collect()
        session.sql(f"INSERT INTO {table} SELECT * FROM {view}").collect()
    elif read == "stored-insert-overwrite":
        session.sql(f"CREATE TABLE {table} ({columns}) USING iceberg").collect()
        session.sql(f"INSERT INTO {table} SELECT * FROM {view} WHERE id < 0").collect()
        session.sql(f"INSERT OVERWRITE {table} SELECT * FROM {view}").collect()
    elif read == "stored-ctas":
        session.sql(f"CREATE TABLE {table} USING iceberg AS SELECT * FROM {view}").collect()
    elif read == "stored-ctas-ordered":
        session.sql(
            f"CREATE TABLE {table} USING iceberg AS SELECT * FROM {view} ORDER BY 1"
        ).collect()
    elif read == "stored-frame-insert-into":
        session.sql(f"CREATE TABLE {table} ({columns}) USING iceberg").collect()
        session.table(view).write.insertInto(table)
    elif read == "stored-frame-write-to":
        session.table(view).writeTo(table).using("iceberg").create()
    else:
        session.sql(f"CREATE TABLE {table} (id INT, v INT) USING iceberg").collect()
        seed = "(100, -1)" if read == "stored-merge-insert" else TARGET
        session.sql(f"INSERT INTO {table} VALUES {seed}").collect()
        action = {
            "stored-merge-update": "WHEN MATCHED THEN UPDATE SET t.v = 1",
            "stored-merge-insert": "WHEN NOT MATCHED THEN INSERT (id, v) VALUES (s.id, 1)",
            "stored-merge-delete": "WHEN MATCHED THEN DELETE",
        }[read]
        session.sql(f"MERGE INTO {table} t USING {view} s ON t.id = s.id {action}").collect()
    return shaped(session.sql(f"SELECT * FROM {table}").collect(), "sorted")


def frame_read(session: Any, read: str, view: str, table: str) -> list[list[Any]]:
    frame = session.table(view)
    first = frame.columns[0]
    if read == "frame-order-by":
        return shaped(frame.orderBy(first).collect(), "ordered")
    if read == "frame-filter-count":
        return [[frame.filter(f"{first} >= 0").count()]]
    if read == "frame-count":
        return [[frame.count()]]
    if read == "frame-limit-count":
        return [[frame.limit(10).count()]]
    other = session.table(table)
    return shaped(
        frame.join(other, frame[first] == other["id"]).select(frame[first]).collect(), "sorted"
    )


def special(session: Any, read: str, view: str, body: str, stem: str, mode: str) -> list[list[Any]]:
    table = f"{CATALOG}.db.s_{stem}"
    if read == "refuse-nested-depth":
        session.sql(f"CREATE TEMP VIEW {view}_0 AS {body}").collect()
        for level in range(1, 101):
            session.sql(
                f"CREATE TEMP VIEW {view}_{level} AS SELECT * FROM {view}_{level - 1}"
            ).collect()
        return shaped(session.sql(f"SELECT * FROM {view}_100").collect(), "sorted")
    if read == "refuse-dropped-view":
        session.sql(f"CREATE TEMP VIEW {view}_base AS SELECT * FROM {TABLES['t16']}").collect()
        session.sql(
            f"CREATE TEMP VIEW {view} AS SELECT id FROM {view}_base ORDER BY id DESC LIMIT 3"
        ).collect()
        session.sql(f"DROP VIEW {view}_base").collect()
        return shaped(session.sql(f"SELECT * FROM {view}").collect(), "sorted")
    if read == "schema-fixed":
        session.sql(f"CREATE TABLE {table} (id INT, k INT) USING iceberg").collect()
        session.sql(f"INSERT INTO {table} VALUES (1, 10), (2, 20), (3, 30), (4, 40)").collect()
        session.sql(
            f"CREATE TEMP VIEW {view} AS SELECT * FROM {table} ORDER BY id DESC LIMIT 3"
        ).collect()
        session.sql(f"ALTER TABLE {table} ADD COLUMN z INT").collect()
        return shaped(session.sql(f"SELECT * FROM {view}").collect(), "sorted")
    if read == "settings-captured":
        session.conf.set(ANSI_KEY, MODES["off" if mode == "on" else "on"])
        session.sql(f"CREATE TEMP VIEW {view} AS SELECT CAST('x' AS INT) AS c").collect()
        session.conf.set(ANSI_KEY, MODES[mode])
        return shaped(session.sql(f"SELECT * FROM {view}").collect(), "ordered")
    session.sql(f"CREATE TABLE {table} (id INT) USING iceberg").collect()
    session.sql(f"INSERT INTO {table} VALUES (1), (2)").collect()
    session.sql(
        f"CREATE TEMP VIEW {view} AS SELECT id FROM {table} ORDER BY id DESC LIMIT 3"
    ).collect()
    session.sql(f"DROP TABLE {table}").collect()
    session.sql(f"CREATE TABLE {table} (id INT) USING iceberg").collect()
    session.sql(f"INSERT INTO {table} VALUES (7), (8), (9), (10)").collect()
    return shaped(session.sql(f"SELECT * FROM {view} ORDER BY 1").collect(), "ordered")


def run_cell(session: Any, key: str, mode: str, parquet: Path) -> dict[str, Any]:
    maker, body_name, source, read = {**DEFECTS, **CONTROLS}[key]
    stem = stem_of(key, mode)
    view = f"v_{stem}"
    default_ansi = session.conf.get(ANSI_KEY)
    default_zone = session.conf.get(ZONE_KEY)
    session.conf.set(ANSI_KEY, MODES[mode])
    try:
        relation = source_of(session, source, stem, parquet)
        body = BODIES[body_name].format(t=relation)
        if read in (
            "refuse-nested-depth",
            "refuse-dropped-view",
            "schema-fixed",
            "settings-captured",
            "table-replaced",
        ):
            return {"ok": True, "rows": special(session, read, view, body, stem, mode)}
        name, prefix = make_view(session, maker, view, body, mode)
        if read.startswith("stored-"):
            return {"ok": True, "rows": stored(session, read, name, stem, COLUMNS[body_name])}
        if read.startswith("frame-"):
            return {"ok": True, "rows": frame_read(session, read, name, TABLES["t16"])}
        if read == "input-files":
            return {"ok": True, "rows": [[len(session.table(name).inputFiles())]]}
        if read in ("view-2", "view-3"):
            session.sql(f"CREATE TEMP VIEW {view}_w2 AS SELECT * FROM {name}").collect()
            top = f"{view}_w2"
            if read == "view-3":
                session.sql(f"CREATE TEMP VIEW {view}_w3 AS SELECT * FROM {top}").collect()
                top = f"{view}_w3"
            return {
                "ok": True,
                "rows": shaped(session.sql(ORDERED.format(v=top)).collect(), "ordered"),
            }
        template, shape = READS[read]
        statement = prefix + template.format(v=name, t=TABLES["t16"])
        return {"ok": True, "rows": shaped(session.sql(statement).collect(), shape)}
    except Exception as error:
        return {"ok": False, "condition": condition_of(error)}
    finally:
        session.conf.set(ANSI_KEY, default_ansi)
        session.conf.set(ZONE_KEY, default_zone)


def seed(session: Any, scratch: Path) -> Path:
    session.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.db").collect()
    session.sql(f"CREATE TABLE {TABLES['t16']} (id INT, k INT) USING iceberg").collect()
    for i in range(1, 17):
        session.sql(f"INSERT INTO {TABLES['t16']} VALUES ({i}, {(i * 7) % 5})").collect()
    session.sql(f"CREATE TABLE {TABLES['t1']} (id INT, k INT) USING iceberg").collect()
    rows = ", ".join(f"({i}, {(i * 7) % 5})" for i in range(1, 17))
    session.sql(f"INSERT INTO {TABLES['t1']} VALUES {rows}").collect()
    session.sql(f"CREATE TABLE {TABLES['t16x2']} (id INT, k INT) USING iceberg").collect()
    for i in range(1, 17):
        pair = f"({i}, {(i * 7) % 5}), ({i + 16}, {((i + 16) * 7) % 5})"
        session.sql(f"INSERT INTO {TABLES['t16x2']} VALUES {pair}").collect()
    parquet = scratch / "parquet"
    parquet.mkdir(parents=True, exist_ok=True)
    for i in range(1, 17):
        frame = pa.table(
            {"id": pa.array([i], pa.int32()), "k": pa.array([(i * 7) % 5], pa.int32())}
        )
        pq.write_table(frame, str(parquet / f"part-{i:02d}.parquet"))
    return parquet


def all_cells(session: Any, scratch: Path) -> dict[str, Any]:
    parquet = seed(session, scratch)
    return {
        f"{key}.{mode}": run_cell(session, key, mode, parquet) for key in CELLS for mode in MODES
    }
