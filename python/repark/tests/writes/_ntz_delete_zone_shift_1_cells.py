from __future__ import annotations

from typing import Any

CATALOG = "nz"
ZONE_KEY = "spark.sql.session.timeZone"
ANSI_KEY = "spark.sql.ansi.enabled"
NEW_YORK = "America/New_York"
LOS_ANGELES = "America/Los_Angeles"
TOKYO = "Asia/Tokyo"
WALL = "2024-01-15 12:00:00"
CAST = f"CAST('{WALL}' AS TIMESTAMP_NTZ)"
ROWS = (
    (0, "2024-01-15 03:00:00"),
    (1, "2024-01-15 07:00:00"),
    (2, "2024-01-15 11:59:59"),
    (3, "2024-01-15 12:00:00"),
    (4, "2024-01-15 12:00:01"),
    (5, "2024-01-15 17:00:00"),
    (6, "2024-01-15 20:00:00"),
    (7, "2024-01-16 02:00:00"),
)
GAP_ROWS = (
    (0, "2024-03-10 01:30:00"),
    (1, "2024-03-10 02:30:00"),
    (2, "2024-03-10 03:30:00"),
    (3, "2024-03-10 04:30:00"),
)
LAYOUTS = {
    "cow": ("", "copy-on-write"),
    "mor": ("", "merge-on-read"),
    "days": (" PARTITIONED BY (days(ntz))", "copy-on-write"),
    "hours": (" PARTITIONED BY (hours(ntz))", "copy-on-write"),
}
CELLS: dict[str, tuple[str, str, str, str]] = {
    "op.lt": (NEW_YORK, "cow", "delete", f"ntz < {CAST}"),
    "op.le": (NEW_YORK, "cow", "delete", f"ntz <= {CAST}"),
    "op.eq": (NEW_YORK, "cow", "delete", f"ntz = {CAST}"),
    "op.ge": (NEW_YORK, "cow", "delete", f"ntz >= {CAST}"),
    "op.gt": (NEW_YORK, "cow", "delete", f"ntz > {CAST}"),
    "form.colon": (NEW_YORK, "cow", "delete", f"ntz <= '{WALL}'::TIMESTAMP_NTZ"),
    "form.dateplus": (
        NEW_YORK,
        "cow",
        "delete",
        "ntz <= CAST(DATE '2024-01-15' AS TIMESTAMP_NTZ) + INTERVAL 12 HOURS",
    ),
    "form.minus": (
        NEW_YORK,
        "cow",
        "delete",
        "ntz = CAST('2024-01-15 13:00:00' AS TIMESTAMP_NTZ) - INTERVAL 1 HOURS",
    ),
    "form.try_cast": (NEW_YORK, "cow", "delete", f"ntz = TRY_CAST('{WALL}' AS TIMESTAMP_NTZ)"),
    "zone.los_angeles": (LOS_ANGELES, "cow", "delete", f"ntz >= {CAST}"),
    "zone.tokyo": (TOKYO, "cow", "delete", f"ntz < {CAST}"),
    "shape.and": (NEW_YORK, "cow", "delete", f"id >= 2 AND ntz <= {CAST}"),
    "shape.or": (NEW_YORK, "cow", "delete", f"ntz = {CAST} OR id = 7"),
    "layout.mor": (NEW_YORK, "mor", "delete", f"ntz <= {CAST}"),
    "layout.days": (NEW_YORK, "days", "delete", f"ntz >= {CAST}"),
    "layout.hours": (NEW_YORK, "hours", "delete", f"ntz < {CAST}"),
    "control.typed": (NEW_YORK, "cow", "delete", f"ntz <= TIMESTAMP_NTZ '{WALL}'"),
    "control.between": (NEW_YORK, "cow", "delete", f"ntz BETWEEN {CAST} AND {CAST}"),
    "control.update": (NEW_YORK, "cow", "update", f"ntz = {CAST}"),
    "control.utc": ("UTC", "cow", "delete", f"ntz <= {CAST}"),
    "control.typed_gap": (
        NEW_YORK,
        "cow",
        "delete_gap",
        "ntz = TIMESTAMP_NTZ '2024-03-10 02:30:00'",
    ),
}


def values_sql(rows: tuple[tuple[int, str], ...]) -> str:
    return ", ".join(f"({i}, TIMESTAMP_NTZ '{wall}', 0)" for i, wall in rows)


def statement(verb: str, table: str, predicate: str) -> str:
    if verb == "update":
        return f"UPDATE {table} SET v = 1 WHERE {predicate}"
    return f"DELETE FROM {table} WHERE {predicate}"


def run_cell(session: Any, key: str, ansi: bool) -> dict[str, Any]:
    zone, layout, verb, predicate = CELLS[key]
    partition, mode = LAYOUTS[layout]
    table = f"{CATALOG}.db.t_{key.replace('.', '_')}_{'on' if ansi else 'off'}"
    rows = GAP_ROWS if verb == "delete_gap" else ROWS
    defaults = (session.conf.get(ZONE_KEY), session.conf.get(ANSI_KEY))
    session.conf.set(ZONE_KEY, zone)
    session.conf.set(ANSI_KEY, "true" if ansi else "false")
    try:
        session.sql(
            f"CREATE TABLE {table} (id INT, ntz TIMESTAMP_NTZ, v INT) USING iceberg{partition} "
            f"TBLPROPERTIES ('format-version' = '2', 'write.delete.mode' = '{mode}', "
            f"'write.update.mode' = '{mode}')"
        ).collect()
        session.sql(f"INSERT INTO {table} VALUES {values_sql(rows)}").collect()
        session.sql(statement(verb, table, predicate)).collect()
        left = session.sql(f"SELECT id, v FROM {table} ORDER BY id").collect()
        return {"ok": True, "rows": [[row[0], row[1]] for row in left]}
    except Exception as error:
        return {"ok": False, "error": str(error).split("\n")[0][:200]}
    finally:
        session.conf.set(ZONE_KEY, defaults[0])
        session.conf.set(ANSI_KEY, defaults[1])


def all_cells(session: Any) -> dict[str, Any]:
    session.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.db").collect()
    return {
        f"{key}.{'on' if ansi else 'off'}": run_cell(session, key, ansi)
        for key in CELLS
        for ansi in (True, False)
    }
