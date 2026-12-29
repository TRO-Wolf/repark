from __future__ import annotations

import re
from typing import Any, NamedTuple

ZONES: dict[str, str] = {"ny": "America/New_York", "tk": "Asia/Tokyo", "utc": "UTC"}
ANSI: dict[str, str] = {"on": "true", "off": "false"}
BUILDS: dict[str, str] = {"ltz": "TIMESTAMP_LTZ", "ntz": "TIMESTAMP_NTZ"}
TYPES: dict[str, str] = {
    "LTZ": "TIMESTAMP_LTZ",
    "NTZ": "TIMESTAMP_NTZ",
    "TS": "TIMESTAMP",
    "DATE": "DATE",
    "STRING": "STRING",
}
SEEDS: dict[str, str] = {"DATE": "DATE'2000-01-01'", "STRING": "'seed'"}
WALLS: dict[str, str] = {
    "x2330": "2024-06-15 23:30:00",
    "x0730": "2024-06-15 07:30:00",
    "gap": "2024-03-10 02:30:00",
    "overlap": "2024-11-03 01:30:00",
    "pre1970": "1969-12-31 23:00:00",
    "far": "2199-12-31 23:30:00",
}
VALUE_KEYS: tuple[str, ...] = (*WALLS, "null")
PAIRS: tuple[tuple[str, str], ...] = (("LTZ", "DATE"), ("LTZ", "STRING"), ("NTZ", "STRING"))
LITERAL_PAIRS: tuple[tuple[str, str], ...] = (*PAIRS, ("TS", "DATE"), ("TS", "STRING"))
LITERAL_VALUES: tuple[str, ...] = ("x2330", "x0730")
MOVED_BATCH: tuple[str, ...] = (
    "ow_values",
    "ow_sel_col",
    "ow_sel_view",
    "ow_collist",
    "ow_static",
    "ow_dynamic",
    "df_ii_ow",
    "df_wt_owp",
    "ii_byname",
    "mg_ins_star",
    "mg_ins_vals",
    "mg_ins_values",
    "mg_upd_star",
    "mg_upd_set",
)
CONTROL_BATCH: tuple[str, ...] = ("ii_values", "ii_sel_col", "ctas_cast", "upd_col")
MOVED_LITERAL: tuple[str, ...] = ("ow_sel_lit", "mg_ins_lit", "upd_lit")
CONTROL_LITERAL: tuple[str, ...] = ("ii_sel_lit", "upd_lit_all")
GAP_DOORS: tuple[str, ...] = (
    "ii_values",
    "ii_sel_values",
    "ii_sel_lit",
    "ow_sel_lit",
    "mg_ins_lit",
    "upd_lit",
)
LITERAL_DOORS: frozenset[str] = frozenset({*MOVED_LITERAL, *CONTROL_LITERAL})
SOURCE_FREE: frozenset[str] = frozenset(
    {"ow_values", "ii_values", "ii_sel_values", "mg_ins_values", *LITERAL_DOORS}
)
ALL_IDS: tuple[int, ...] = tuple(range(len(VALUE_KEYS) + 1))


class Cell(NamedTuple):
    zone: str
    ansi: str
    build: str
    door: str
    source: str
    target: str
    value: str | None
    card_line: bool


def cell_key(cell: Cell) -> str:
    key = f"{cell.zone}-{cell.ansi}-{cell.build}/{cell.door}/{cell.source}-{cell.target}"
    return key if cell.value is None else f"{key}/{cell.value}"


def build_cells() -> dict[str, Cell]:
    cells: list[Cell] = []
    for zone in ZONES:
        for ansi in ANSI:
            for source, target in PAIRS:
                for door in (*MOVED_BATCH, *CONTROL_BATCH):
                    cells.append(Cell(zone, ansi, "ltz", door, source, target, None, False))
            for source, target in LITERAL_PAIRS:
                for door in (*MOVED_LITERAL, *CONTROL_LITERAL):
                    for value in LITERAL_VALUES:
                        cells.append(Cell(zone, ansi, "ltz", door, source, target, value, False))
    for ansi in ANSI:
        for door in GAP_DOORS:
            cells.append(Cell("ny", ansi, "ntz", door, "LTZ", "STRING", "gap", False))
    return {cell_key(cell): cell for cell in cells}


def namespace(cell: Cell) -> str:
    return f"ice.c_{cell.zone}_{cell.ansi}_{cell.build}"


def table_name(cell: Cell) -> str:
    name = f"t_{cell.door}_{cell.source}_{cell.target}".lower()
    if cell.value is not None:
        name = f"{name}_{cell.value}"
    return f"{namespace(cell)}.{name}"


def literal(source: str, value: str) -> str:
    if value == "null":
        return f"CAST(NULL AS {TYPES[source]})"
    return f"{TYPES[source]}'{WALLS[value]}'"


def row_id(value: str) -> int:
    return VALUE_KEYS.index(value) + 1


def values_rows(source: str) -> str:
    return ", ".join(f"({row_id(key)}, {literal(source, key)})" for key in VALUE_KEYS)


def tag(error: Exception) -> str:
    text = str(error)
    found = re.search(r"\[([A-Z][A-Z0-9_.]+)\]", text)
    if found:
        return found.group(1)
    return type(error).__name__


def apply_session(session: Any, cell: Cell) -> None:
    session.conf.set("spark.sql.session.timeZone", ZONES[cell.zone])
    session.conf.set("spark.sql.ansi.enabled", ANSI[cell.ansi])
    session.conf.set("spark.sql.sources.partitionOverwriteMode", "static")


def source_table(cell: Cell) -> str:
    return f"{namespace(cell)}.src_{cell.source.lower()}"


def ensure_sources(session: Any, cell: Cell, made: set[str]) -> None:
    space = namespace(cell)
    if space not in made:
        session.sql(f"CREATE NAMESPACE IF NOT EXISTS {space}").collect()
        made.add(space)
    if cell.door in SOURCE_FREE:
        return
    source = source_table(cell)
    if source in made:
        return
    session.sql(f"CREATE TABLE {source} (id INT, c {TYPES[cell.source]}) USING iceberg").collect()
    session.sql(f"INSERT INTO {source} VALUES {values_rows(cell.source)}").collect()
    session.table(source).selectExpr("id", "c AS d").createOrReplaceTempView(view_name(cell))
    made.add(source)


def view_name(cell: Cell) -> str:
    return f"v_{cell.zone}_{cell.ansi}_{cell.build}_{cell.source.lower()}"


def create_target(session: Any, cell: Cell, layout: str) -> None:
    table = table_name(cell)
    kind = TYPES[cell.target]
    seed = SEEDS[cell.target]
    if layout == "partitioned":
        session.sql(
            f"CREATE TABLE {table} (id INT, d {kind}, p INT) USING iceberg PARTITIONED BY (p)"
        ).collect()
        session.sql(f"INSERT INTO {table} VALUES (0, {seed}, 1)").collect()
        return
    if layout == "with_source":
        session.sql(
            f"CREATE TABLE {table} (id INT, d {kind}, c {TYPES[cell.source]}) USING iceberg"
        ).collect()
        rows = ", ".join(
            f"({row_id(key)}, {seed}, {literal(cell.source, key)})" for key in VALUE_KEYS
        )
        session.sql(
            f"INSERT INTO {table} VALUES (0, {seed}, CAST(NULL AS {TYPES[cell.source]})), {rows}"
        ).collect()
        return
    session.sql(f"CREATE TABLE {table} (id INT, d {kind}) USING iceberg").collect()
    ids = ALL_IDS if layout == "all_ids" else (0,)
    rows = ", ".join(f"({identity}, {seed})" for identity in ids)
    session.sql(f"INSERT INTO {table} VALUES {rows}").collect()


def batch_statement(cell: Cell) -> str:
    table = table_name(cell)
    source = source_table(cell)
    view = view_name(cell)
    rows = values_rows(cell.source)
    using_values = f"(SELECT * FROM VALUES {rows} AS v(id, d))"
    statements = {
        "ii_values": f"INSERT INTO {table} VALUES {rows}",
        "ii_sel_values": f"INSERT INTO {table} SELECT * FROM VALUES {rows} AS v(id, d)",
        "ii_sel_col": f"INSERT INTO {table} SELECT id, c FROM {source}",
        "ii_byname": f"INSERT INTO {table} BY NAME SELECT c AS d, id FROM {source}",
        "ow_values": f"INSERT OVERWRITE {table} VALUES {rows}",
        "ow_sel_col": f"INSERT OVERWRITE {table} SELECT id, c FROM {source}",
        "ow_sel_view": f"INSERT OVERWRITE {table} SELECT id, d FROM {view}",
        "ow_collist": f"INSERT OVERWRITE {table} (d, id) SELECT c, id FROM {source}",
        "ow_static": f"INSERT OVERWRITE {table} PARTITION (p = 1) SELECT id, c FROM {source}",
        "ow_dynamic": f"INSERT OVERWRITE {table} SELECT id, c, 1 FROM {source}",
        "mg_ins_star": (
            f"MERGE INTO {table} t USING (SELECT id, c AS d FROM {source}) s ON t.id = s.id "
            "WHEN NOT MATCHED THEN INSERT *"
        ),
        "mg_ins_vals": (
            f"MERGE INTO {table} t USING {source} s ON t.id = s.id "
            "WHEN NOT MATCHED THEN INSERT (id, d) VALUES (s.id, s.c)"
        ),
        "mg_ins_values": (
            f"MERGE INTO {table} t USING {using_values} s ON t.id = s.id "
            "WHEN NOT MATCHED THEN INSERT *"
        ),
        "mg_upd_star": (
            f"MERGE INTO {table} t USING (SELECT id, c AS d FROM {source}) s ON t.id = s.id "
            "WHEN MATCHED THEN UPDATE SET *"
        ),
        "mg_upd_set": (
            f"MERGE INTO {table} t USING {source} s ON t.id = s.id "
            "WHEN MATCHED THEN UPDATE SET d = s.c"
        ),
        "upd_col": f"UPDATE {table} SET d = c",
        "ctas_cast": (
            f"CREATE TABLE {table} USING iceberg AS "
            f"SELECT id, CAST(c AS {TYPES[cell.target]}) AS d FROM {source}"
        ),
    }
    return statements[cell.door]


def literal_statement(cell: Cell) -> str:
    table = table_name(cell)
    value = cell.value or "null"
    item = literal(cell.source, value)
    identity = row_id(value)
    statements = {
        "ii_sel_lit": f"INSERT INTO {table} SELECT {identity}, {item}",
        "ow_sel_lit": f"INSERT OVERWRITE {table} SELECT {identity}, {item}",
        "mg_ins_lit": (
            f"MERGE INTO {table} t USING (SELECT {identity} AS id, {item} AS d) s "
            "ON t.id = s.id WHEN NOT MATCHED THEN INSERT *"
        ),
        "upd_lit": f"UPDATE {table} SET d = {item} WHERE id = 0",
        "upd_lit_all": f"UPDATE {table} SET d = {item}",
    }
    return statements[cell.door]


def layout_for(cell: Cell) -> str | None:
    if cell.door == "ctas_cast":
        return None
    if cell.door in ("ow_static", "ow_dynamic"):
        return "partitioned"
    if cell.door == "upd_col":
        return "with_source"
    if cell.door in ("mg_upd_star", "mg_upd_set", "upd_lit_all"):
        return "all_ids"
    return "seed"


def write(session: Any, cell: Cell) -> None:
    if cell.door == "df_ii_ow":
        frame = session.table(source_table(cell)).selectExpr("id", "c AS d")
        frame.write.insertInto(table_name(cell), overwrite=True)
        return
    if cell.door == "df_wt_owp":
        frame = session.table(source_table(cell)).selectExpr("id", "c AS d")
        frame.writeTo(table_name(cell)).overwritePartitions()
        return
    if cell.door == "ow_dynamic":
        session.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    try:
        if cell.door in LITERAL_DOORS:
            session.sql(literal_statement(cell)).collect()
        else:
            session.sql(batch_statement(cell)).collect()
    finally:
        session.conf.set("spark.sql.sources.partitionOverwriteMode", "static")


def read_back(session: Any, cell: Cell) -> dict[str, Any]:
    zone = ZONES[cell.zone]
    session.conf.set("spark.sql.session.timeZone", "UTC")
    try:
        table = table_name(cell)
        kinds = [f.dataType.simpleString() for f in session.table(table).schema.fields]
        rows = session.sql(f"SELECT id, CAST(d AS STRING) FROM {table} ORDER BY id").collect()
        return {"type": kinds[1], "rows": [[row[0], row[1]] for row in rows]}
    finally:
        session.conf.set("spark.sql.session.timeZone", zone)


def cells_of_build(build: str) -> dict[str, Cell]:
    return {key: cell for key, cell in build_cells().items() if cell.build == build}


def run_cell(session: Any, cell: Cell, made: set[str]) -> dict[str, Any]:
    apply_session(session, cell)
    ensure_sources(session, cell, made)
    layout = layout_for(cell)
    if layout is not None:
        create_target(session, cell, layout)
    try:
        write(session, cell)
    except Exception as error:
        return {"ok": False, "err": tag(error)}
    return {"ok": True, **read_back(session, cell)}
