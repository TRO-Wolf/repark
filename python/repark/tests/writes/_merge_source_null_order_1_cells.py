from __future__ import annotations

from typing import Any

CATALOG = "mno"
ANSI_KEY = "spark.sql.ansi.enabled"
SOURCE = f"{CATALOG}.db.keyed"
SEED = "(1, NULL, 10.0), (2, 10, 20.0), (3, 20, 30.0), (4, 30, 40.0)"
TARGET_SEED = "(1, -1), (2, -1), (3, -1), (4, -1)"
LAYOUTS = {
    "v2-cow": ("2", "copy-on-write"),
    "v2-mor": ("2", "merge-on-read"),
    "v3-cow": ("3", "copy-on-write"),
    "v3-mor": ("3", "merge-on-read"),
}
MODES = {"on": True, "off": False}
SQL_CELLS: dict[str, str] = {
    "source.row-number": (
        "MERGE INTO {t} t USING (SELECT id, row_number() OVER (ORDER BY k) AS v FROM {s}) s "
        "ON t.id = s.id WHEN MATCHED THEN UPDATE SET t.v = s.v"
    ),
    "source.row-number-desc.insert": (
        "MERGE INTO {t} t USING (SELECT id + 100 AS id, row_number() OVER (ORDER BY k DESC) AS v "
        "FROM {s}) s ON t.id = s.id WHEN NOT MATCHED THEN INSERT (id, v) VALUES (s.id, s.v)"
    ),
    "source.running-sum": (
        "MERGE INTO {t} t USING (SELECT id, CAST(sum(x) OVER (ORDER BY k ROWS BETWEEN UNBOUNDED "
        "PRECEDING AND CURRENT ROW) AS BIGINT) AS v FROM {s}) s ON t.id = s.id "
        "WHEN MATCHED THEN UPDATE SET t.v = s.v"
    ),
    "source.lag": (
        "MERGE INTO {t} t USING (SELECT id, CAST(lag(id) OVER (ORDER BY k) AS BIGINT) AS v "
        "FROM {s}) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET t.v = s.v"
    ),
    "source.named-window": (
        "MERGE INTO {t} t USING (SELECT id, row_number() OVER w AS v FROM {s} "
        "WINDOW w AS (ORDER BY k DESC)) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET t.v = s.v"
    ),
    "source.dedup": (
        "MERGE INTO {t} t USING (SELECT g + 1 AS id, pick FROM (SELECT id % 2 AS g, "
        "CAST(id AS BIGINT) AS pick, row_number() OVER (PARTITION BY id % 2 ORDER BY k DESC) "
        "AS rn FROM {s}) WHERE rn = 1) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET t.v = s.pick"
    ),
    "source.top-n": (
        "MERGE INTO {t} t USING (SELECT id FROM {s} ORDER BY k LIMIT 2) s ON t.id = s.id "
        "WHEN MATCHED THEN UPDATE SET t.v = 1"
    ),
    "source.top-n-desc.delete": (
        "MERGE INTO {t} t USING (SELECT id FROM {s} ORDER BY k DESC LIMIT 2) s ON t.id = s.id "
        "WHEN MATCHED THEN DELETE"
    ),
    "set.scalar": (
        "MERGE INTO {t} t USING {s} s ON t.id = s.id WHEN MATCHED THEN UPDATE SET "
        "t.v = (SELECT s2.id FROM {s} s2 ORDER BY s2.k LIMIT 1)"
    ),
    "insert-values.scalar": (
        "MERGE INTO {t} t USING {s} s ON t.id = s.id + 100 WHEN NOT MATCHED THEN INSERT (id, v) "
        "VALUES (s.id + 100, (SELECT s2.id FROM {s} s2 ORDER BY s2.k DESC LIMIT 1))"
    ),
    "nmbs-set.scalar": (
        "MERGE INTO {t} t USING (SELECT id FROM {s} WHERE id > 100) s ON t.id = s.id "
        "WHEN NOT MATCHED BY SOURCE THEN UPDATE SET "
        "t.v = (SELECT s2.id FROM {s} s2 ORDER BY s2.k LIMIT 1)"
    ),
    "control.explicit": (
        "MERGE INTO {t} t USING (SELECT id, row_number() OVER (ORDER BY k ASC NULLS LAST) AS v "
        "FROM {s}) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET t.v = s.v"
    ),
    "control.explicit-top-n": (
        "MERGE INTO {t} t USING (SELECT id FROM {s} ORDER BY k DESC NULLS FIRST LIMIT 2) s "
        "ON t.id = s.id WHEN MATCHED THEN UPDATE SET t.v = 1"
    ),
    "control.no-order": (
        "MERGE INTO {t} t USING (SELECT id, CAST(x AS BIGINT) AS v FROM {s}) s ON t.id = s.id "
        "WHEN MATCHED THEN UPDATE SET t.v = s.v"
    ),
}
FRAME_CELLS: dict[str, tuple[str, str]] = {
    "frame.sql-source": (
        "SELECT id, CAST(row_number() OVER (ORDER BY k) AS BIGINT) AS v FROM {s}",
        "update",
    ),
    "frame.sql-source-dedup": (
        "SELECT g + 1 AS id, pick AS v FROM (SELECT id % 2 AS g, CAST(id AS BIGINT) AS pick, "
        "row_number() OVER (PARTITION BY id % 2 ORDER BY k DESC) AS rn FROM {s}) WHERE rn = 1",
        "update",
    ),
    "frame.sql-source-top-n.delete": ("SELECT id FROM {s} ORDER BY k DESC LIMIT 2", "delete"),
    "frame.expr-window": ("CAST(row_number() OVER (ORDER BY k DESC) AS BIGINT)", "expr"),
    "frame.order-by-limit": ("k", "order"),
}
CELLS = sorted([*SQL_CELLS, *FRAME_CELLS])


def table_name(key: str, layout: str, mode: str) -> str:
    stem = f"{key}_{layout}_{mode}".replace(".", "_").replace("-", "_")
    return f"{CATALOG}.db.t_{stem}"


def fresh_target(session: Any, table: str, layout: str) -> None:
    version, write_mode = LAYOUTS[layout]
    session.sql(f"DROP TABLE IF EXISTS {table}").collect()
    session.sql(
        f"CREATE TABLE {table} (id INT, v BIGINT) USING iceberg TBLPROPERTIES ("
        f"'format-version' = '{version}', 'write.delete.mode' = '{write_mode}', "
        f"'write.update.mode' = '{write_mode}', 'write.merge.mode' = '{write_mode}')"
    ).collect()
    session.sql(f"INSERT INTO {table} VALUES {TARGET_SEED}").collect()


def merge_frame(session: Any, functions: Any, key: str, table: str) -> None:
    text, verb = FRAME_CELLS[key]
    short = table.rsplit(".", 1)[1]
    if verb == "expr":
        source = session.table(SOURCE).select("id", functions.expr(text).alias("v"))
    elif verb == "order":
        source = session.table(SOURCE).orderBy(text).limit(2).select("id")
        source = source.withColumn("v", functions.lit(1).cast("bigint"))
    else:
        source = session.sql(text.format(s=SOURCE))
    writer = source.alias("s").mergeInto(table, functions.expr(f"{short}.id = s.id"))
    if verb == "delete":
        writer.whenMatched().delete().merge()
    else:
        writer.whenMatched().update({"v": functions.col("s.v")}).merge()


def read_rows(session: Any, table: str) -> list[list[Any]]:
    rows = session.sql(f"SELECT id, v FROM {table} ORDER BY id").collect()
    return [[row[0], row[1]] for row in rows]


def run_cell(session: Any, functions: Any, key: str, layout: str, mode: str) -> dict[str, Any]:
    table = table_name(key, layout, mode)
    default = session.conf.get(ANSI_KEY)
    session.conf.set(ANSI_KEY, "true" if MODES[mode] else "false")
    try:
        fresh_target(session, table, layout)
        if key in SQL_CELLS:
            session.sql(SQL_CELLS[key].format(t=table, s=SOURCE)).collect()
        else:
            merge_frame(session, functions, key, table)
        return {"ok": True, "rows": read_rows(session, table)}
    except Exception as error:
        return {"ok": False, "error": str(error).split("\n")[0][:200]}
    finally:
        session.conf.set(ANSI_KEY, default)


def seed_source(session: Any) -> None:
    session.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.db").collect()
    session.sql(f"DROP TABLE IF EXISTS {SOURCE}").collect()
    session.sql(f"CREATE TABLE {SOURCE} (id INT, k INT, x DOUBLE) USING iceberg").collect()
    session.sql(f"INSERT INTO {SOURCE} VALUES {SEED}").collect()


def all_cells(session: Any, functions: Any) -> dict[str, Any]:
    seed_source(session)
    return {
        f"{key}.{layout}.{mode}": run_cell(session, functions, key, layout, mode)
        for key in CELLS
        for layout in LAYOUTS
        for mode in MODES
    }
