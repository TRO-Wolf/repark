from __future__ import annotations

import math
from collections.abc import Callable
from decimal import Decimal
from typing import Any

SOURCES = (
    ("n", "INT"),
    ("d", "DECIMAL(10,2)"),
    ("e", "DECIMAL(20,6)"),
    ("f", "FLOAT"),
    ("g", "DOUBLE"),
    ("i", "INT"),
    ("l", "BIGINT"),
    ("s", "STRING"),
)
TARGETS = (
    ("tf", "FLOAT"),
    ("tg", "DOUBLE"),
    ("td", "DECIMAL(10,2)"),
    ("ti", "INT"),
    ("tl", "BIGINT"),
    ("ts", "STRING"),
)
NAMES = tuple(name for name, _ in SOURCES + TARGETS)
COLUMNS = ", ".join(f"{name} {kind}" for name, kind in SOURCES + TARGETS)
SEED = (
    "(1, 1.50, 2.5, 1.5, 1.5, 2, 3, '1.5')",
    "(2, -0.30, 0.125, -0.25, 0.3, -7, 40, '0.30')",
    "(3, NULL, -4.000001, 2.5, -2.0, 5, -6, '7.25')",
    "(4, NULL, NULL, NULL, NULL, NULL, NULL, NULL)",
)
EDGE = (
    "(1, 99999999.99, 1.5, 3.3e38, 1.0e300, 2147483647, 9223372036854775807, '1e300')",
    "(2, 1.50, 2.5, 1.5, 1.5, 2, 3, '1.5')",
)
FAMILIES = {
    "decimal and FLOAT in arithmetic": (
        "f * 1.1",
        "f + d",
        "f - 0.5",
        "f / 2.5",
        "f % 0.7",
        "e * f",
        "abs(f * 1.1)",
        "CASE WHEN f > 0.1 THEN f * 1.1 ELSE f END",
    ),
    "pow of a decimal": ("pow(d, 2)", "power(abs(e), 0.5)"),
    "mod and pmod beside FLOAT or DOUBLE": ("mod(d, f)", "pmod(e, g)"),
    "decimal and STRING unified": (
        "coalesce(d, s)",
        "CASE WHEN n > 2 THEN s ELSE d END",
        "if(n > 2, s, e)",
        "element_at(array(d, s), 1)",
    ),
    "nullif of a decimal and STRING": ("nullif(d, s)",),
    "try_* of a decimal and an integer": (
        "try_add(i, 1.5)",
        "try_subtract(l, d)",
        "try_multiply(d, i)",
        "try_divide(i, e)",
        "try_mod(d, i)",
    ),
}
EXPRESSIONS = tuple(text for texts in FAMILIES.values() for text in texts)
LITERALS = {
    "f * 1.1": "CAST(1.5 AS FLOAT) * 1.1",
    "pow(d, 2)": "pow(1.50, 2)",
    "try_add(i, 1.5)": "try_add(2, 1.5)",
    "coalesce(d, s)": "coalesce(CAST(NULL AS DECIMAL(10,2)), '7.25')",
    "CASE WHEN n > 2 THEN s ELSE d END": "CASE WHEN 3 > 2 THEN '7.25' ELSE 1.50 END",
    "try_divide(i, e)": "try_divide(2, CAST(2.5 AS DECIMAL(20,6)))",
}
SAMPLE = (
    ("f * 1.1", "tf"),
    ("pow(d, 2)", "td"),
    ("try_add(i, 1.5)", "ti"),
    ("coalesce(d, s)", "ts"),
    ("CASE WHEN n > 2 THEN s ELSE d END", "ts"),
    ("try_divide(i, e)", "ts"),
)
REGRESSION = (
    "UPDATE {t} SET f = f * 1.1",
    "UPDATE {t} SET f = f + 0.5",
    "UPDATE {t} SET f = f - 0.5",
    "UPDATE {t} SET f = f / 2.5",
    "UPDATE {t} SET f = f % 0.7",
    "UPDATE {t} SET f = f * d",
    "UPDATE {t} SET f = abs(f * 1.1)",
    "UPDATE {t} SET f = CASE WHEN f > 0.1 THEN f * 1.1 ELSE f END",
    "UPDATE {t} SET n = n, f = f * 1.1",
    "UPDATE {t} SET g = g * 1.1, f = f * 1.1",
    "UPDATE {t} SET f = f * 1.1 WHERE true",
    "UPDATE {t} SET f = f * 1.1 WHERE n = 1",
    "UPDATE {t} SET f = f * 1.1 WHERE n > 0",
    "UPDATE {t} SET f = f * 1.1 WHERE f * 1.1 > 0.1",
    "INSERT INTO {t} (n, f) SELECT n + 10, f * 1.1 FROM {t} WHERE n < 10",
    "INSERT INTO {t} (n, f) SELECT n + 20, f + d FROM {t} WHERE n < 10",
    "INSERT INTO {t} SELECT n + 30, d, e, f * 1.1, g, i, l, s, tf, tg, td, ti, tl, ts "
    "FROM {t} WHERE n < 10",
    "INSERT INTO {t} (n, f) SELECT 40, CAST(1.5 AS FLOAT) * 1.1",
    "INSERT OVERWRITE {t} SELECT n, d, e, f * 1.1, g, i, l, s, tf, tg, td, ti, tl, ts FROM {t}",
    "MERGE INTO {t} t USING (SELECT 1 AS k) src ON t.n = src.k "
    "WHEN MATCHED THEN UPDATE SET f = t.f * 1.1",
)
VARIANTS = {
    "v2 copy-on-write": ("2", "copy-on-write", ""),
    "v2 merge-on-read": ("2", "merge-on-read", ""),
    "v3 copy-on-write": ("3", "copy-on-write", ""),
    "v3 merge-on-read": ("3", "merge-on-read", ""),
    "v2 copy-on-write partitioned": ("2", "copy-on-write", "PARTITIONED BY (bucket(2, n)) "),
}
TYPE_DOORS = {
    "update": "UPDATE {t} SET {c} = {x}",
    "insert select": "INSERT INTO {t} (n, {c}) SELECT n + {k}, {x} FROM {t} WHERE n < 10",
}
STORE_DOORS = {
    "update where": "UPDATE {t} SET {c} = {x} WHERE n > 0",
    "merge update": (
        "MERGE INTO {t} t USING (SELECT n AS k FROM {t} WHERE n < 10) src ON t.n = src.k "
        "WHEN MATCHED THEN UPDATE SET {c} = {x}"
    ),
    "merge insert": (
        "MERGE INTO {t} t USING (SELECT n + {k} AS n, d, e, f, g, i, l, s FROM {t} "
        "WHERE n < 10) src ON t.n = src.n WHEN NOT MATCHED THEN INSERT (n, {c}) VALUES (src.n, {x})"
    ),
}
STATEMENT_DOORS = {
    "insert values": "INSERT INTO {t} (n, {c}) VALUES ({k}, {v})",
    "insert positional": "INSERT INTO {t} SELECT {p} FROM {t} WHERE n < 10",
    "insert by name": "INSERT INTO {t} BY NAME SELECT {b} FROM {t} WHERE n < 10",
    "insert overwrite": "INSERT OVERWRITE {t} SELECT {q} FROM {t}",
    "replace where": "INSERT INTO {t} REPLACE WHERE n > 0 SELECT {q} FROM {t}",
}
EDGE_STATEMENTS = (
    "UPDATE {t} SET ti = try_add(i, 1.5)",
    "UPDATE {t} SET ti = try_add(i, 1.5) WHERE n > 0",
    "INSERT INTO {t} (n, ti) SELECT n + 10, try_add(i, 1.5) FROM {t} WHERE n < 10",
    "UPDATE {t} SET tf = f * 1.1",
    "UPDATE {t} SET tl = f * 1.1",
    "UPDATE {t} SET td = f * 1.1",
    "INSERT INTO {t} (n, td) SELECT n + 20, f * 1.1 FROM {t} WHERE n < 10",
    "UPDATE {t} SET ti = pow(d, 2)",
)
ORIGINS = ("F.expr", "selectExpr", "session.sql")
WRITERS = (
    "writeTo.append",
    "writeTo.overwrite",
    "writeTo.overwritePartitions",
    "writeTo.create",
    "writeTo.replace",
    "writeTo.createOrReplace",
    "insertInto",
    "insertInto overwrite",
    "saveAsTable append",
    "saveAsTable overwrite",
    "saveAsTable new",
)


def shown(value: Any) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, float):
        return "NaN" if math.isnan(value) else repr(value)
    if isinstance(value, Decimal):
        return f"dec:{value}"
    return f"{type(value).__name__}:{value}"


def error_class(error: Exception) -> str:
    for name in ("getCondition", "getErrorClass"):
        method = getattr(error, name, None)
        if method is None:
            continue
        try:
            found = method()
        except Exception:
            found = None
        if found:
            return str(found)
    text = str(error)
    for marker in (
        "CAST_OVERFLOW_IN_TABLE_INSERT",
        "CANNOT_SAFELY_CAST",
        "CAST_OVERFLOW",
        "NUMERIC_VALUE_OUT_OF_RANGE",
    ):
        if marker in text:
            return marker
    return type(error).__name__


def table_ddl(table: str, variant: str) -> str:
    version, mode, partition = VARIANTS[variant]
    properties = ", ".join(
        f"'{key}'='{value}'"
        for key, value in (
            ("format-version", version),
            ("write.update.mode", mode),
            ("write.delete.mode", mode),
            ("write.merge.mode", mode),
        )
    )
    return f"CREATE TABLE {table} ({COLUMNS}) USING iceberg {partition}TBLPROPERTIES ({properties})"


def fresh(session: Any, table: str, variant: str, rows: tuple[str, ...] = SEED) -> None:
    session.sql(f"DROP TABLE IF EXISTS {table}").collect()
    session.sql(table_ddl(table, variant)).collect()
    sources = ", ".join(name for name, _ in SOURCES)
    session.sql(f"INSERT INTO {table} ({sources}) VALUES {', '.join(rows)}").collect()


def column_state(session: Any, table: str, column: str, low: int, high: int) -> dict[str, Any]:
    frame = session.sql(
        f"SELECT n, {column} FROM {table} WHERE n >= {low} AND n < {high} ORDER BY n"
    )
    kind = frame.schema.fields[1].dataType.simpleString()
    return {"type": kind, "rows": [[shown(item) for item in row] for row in frame.collect()]}


def table_state(session: Any, table: str) -> dict[str, Any]:
    frame = session.sql(f"SELECT * FROM {table} ORDER BY n")
    kinds = [f"{field.name} {field.dataType.simpleString()}" for field in frame.schema.fields]
    return {"types": kinds, "rows": [[shown(item) for item in row] for row in frame.collect()]}


def attempt(run: Callable[[], Any], read: Callable[[], dict[str, Any]]) -> dict[str, Any]:
    try:
        run()
    except Exception as error:
        return {"error": error_class(error), "after": read()}
    return read()


def query_state(session: Any, sql: str) -> dict[str, Any]:
    try:
        frame = session.sql(sql)
        kind = frame.schema.fields[1].dataType.simpleString()
        return {"type": kind, "rows": [[shown(item) for item in row] for row in frame.collect()]}
    except Exception as error:
        return {"error": error_class(error), "after": {}}


def statement(session: Any, text: str) -> Callable[[], Any]:
    return lambda: session.sql(text).collect()


def type_pairs(variant: str) -> list[tuple[str, str, str]]:
    if variant == "v2 copy-on-write":
        return [
            (door, text, column)
            for door in (*TYPE_DOORS, *STORE_DOORS)
            for text in EXPRESSIONS
            for column in (NAMES[8:] if door in TYPE_DOORS else rotated(text))
        ]
    return [
        (door, text, column)
        for door in TYPE_DOORS
        for text in EXPRESSIONS
        for column in rotated(text)
    ]


def rotated(text: str) -> tuple[str, str]:
    return ("tf", NAMES[9 + EXPRESSIONS.index(text) % 5])


def measure_types(
    session: Any, catalog: str, variant: str, cells: dict[str, Any], tables: dict[str, Any]
) -> None:
    slug = variant.replace(" ", "_").replace("-", "_")
    by_door: dict[str, list[tuple[str, str]]] = {}
    for door, text, column in type_pairs(variant):
        by_door.setdefault(door, []).append((text, column))
    for door, pairs in by_door.items():
        table = f"{catalog}.ns.{slug}_{door.replace(' ', '_')}"
        fresh(session, table, variant)
        for index, (text, column) in enumerate(pairs):
            offset = 100 + 10 * index
            template = TYPE_DOORS.get(door) or STORE_DOORS[door]
            sql = template.format(t=table, c=column, x=text, k=offset)
            inserts = "insert" in door
            low, high = (offset, offset + 10) if inserts else (0, 10)
            cells[f"{variant}|{door}|{column}|{text}"] = attempt(
                statement(session, sql),
                lambda table=table, column=column, low=low, high=high: column_state(
                    session, table, column, low, high
                ),
            )
        tables[f"{variant}|{door}"] = (table, table_state(session, table))


def measure_regression(
    session: Any, catalog: str, variant: str, cells: dict[str, Any], tables: dict[str, Any]
) -> None:
    slug = variant.replace(" ", "_").replace("-", "_")
    table = f"{catalog}.ns.{slug}_regression"
    for index, template in enumerate(REGRESSION):
        fresh(session, table, variant)
        sql = template.format(t=table)
        cells[f"{variant}|regression|{template}"] = attempt(
            statement(session, sql), lambda: table_state(session, table)
        )
        if index == len(REGRESSION) - 1:
            tables[f"{variant}|regression"] = (table, table_state(session, table))


def positional(column: str, text: str, offset: int) -> str:
    return ", ".join(
        f"n + {offset}" if name == "n" else (text if name == column else name) for name in NAMES
    )


def by_name(column: str, text: str, offset: int) -> str:
    return ", ".join(
        f"n + {offset} AS n" if name == "n" else (f"{text} AS {name}" if name == column else name)
        for name in reversed(NAMES)
    )


def overwritten(column: str, text: str) -> str:
    return ", ".join(text if name == column else name for name in NAMES)


def measure_statement_doors(
    session: Any, catalog: str, cells: dict[str, Any], tables: dict[str, Any]
) -> None:
    variant = "v2 copy-on-write"
    for door, template in STATEMENT_DOORS.items():
        table = f"{catalog}.ns.door_{door.replace(' ', '_')}"
        for index, (text, column) in enumerate(SAMPLE):
            offset = 100 + 10 * index
            if door in ("insert overwrite", "replace where") or index == 0:
                fresh(session, table, variant)
            sql = template.format(
                t=table,
                c=column,
                x=text,
                k=offset,
                v=LITERALS[text],
                p=positional(column, text, offset),
                b=by_name(column, text, offset),
                q=overwritten(column, text),
            )
            low, high = (
                (0, 10) if door in ("insert overwrite", "replace where") else (offset, offset + 10)
            )
            cells[f"{variant}|{door}|{column}|{text}"] = attempt(
                statement(session, sql),
                lambda table=table, column=column, low=low, high=high: column_state(
                    session, table, column, low, high
                ),
            )
        tables[f"{variant}|{door}"] = (table, table_state(session, table))
    created = f"{catalog}.ns.door_ctas"
    source = f"{catalog}.ns.door_ctas_source"
    fresh(session, source, variant)
    for text in EXPRESSIONS:
        for door, sql in (
            (
                "ctas",
                f"CREATE TABLE {created} USING iceberg AS SELECT n, {text} AS c FROM {source}",
            ),
            (
                "rtas",
                f"REPLACE TABLE {created} USING iceberg AS SELECT n, {text} AS c FROM {source}",
            ),
        ):
            session.sql(f"DROP TABLE IF EXISTS {created}").collect()
            if door == "rtas":
                session.sql(f"CREATE TABLE {created} (n INT, c FLOAT) USING iceberg").collect()
            cells[f"{variant}|{door}|c|{text}"] = attempt(
                statement(session, sql), lambda: column_state(session, created, "c", 0, 10)
            )
    tables[f"{variant}|ctas"] = (created, table_state(session, created))
    for text in EXPRESSIONS:
        cells[f"{variant}|cast to text|c|{text}"] = query_state(
            session, f"SELECT n, CAST({text} AS STRING) AS c FROM {source} ORDER BY n"
        )


def frame_of(
    session: Any, functions: Any, source: str, origin: str, column: str, text: str, offset: int
) -> Any:
    names = [name for name in NAMES if name != "n"]
    if origin == "session.sql":
        listed = ", ".join(f"{text} AS {name}" if name == column else name for name in names)
        return session.sql(f"SELECT n + {offset} AS n, {listed} FROM {source} WHERE n < 10")
    base = session.table(source).filter("n < 10")
    if origin == "selectExpr":
        return base.selectExpr(
            f"n + {offset} AS n",
            *[f"{text} AS {name}" if name == column else name for name in names],
        )
    return base.select(
        (functions.col("n") + offset).alias("n"),
        *[
            functions.expr(text).alias(name) if name == column else functions.col(name)
            for name in names
        ],
    )


def write(frame: Any, writer: str, table: str, functions: Any) -> None:
    if writer == "writeTo.append":
        frame.writeTo(table).append()
    elif writer == "writeTo.overwrite":
        frame.writeTo(table).overwrite(functions.col("n") > 100)
    elif writer == "writeTo.overwritePartitions":
        frame.writeTo(table).overwritePartitions()
    elif writer in ("writeTo.create", "saveAsTable new"):
        if writer == "writeTo.create":
            frame.writeTo(table).using("iceberg").create()
        else:
            frame.write.format("iceberg").saveAsTable(table)
    elif writer == "writeTo.replace":
        frame.writeTo(table).using("iceberg").replace()
    elif writer == "writeTo.createOrReplace":
        frame.writeTo(table).using("iceberg").createOrReplace()
    elif writer == "insertInto":
        frame.write.insertInto(table)
    elif writer == "insertInto overwrite":
        frame.write.insertInto(table, overwrite=True)
    elif writer == "saveAsTable append":
        frame.write.format("iceberg").mode("append").saveAsTable(table)
    else:
        frame.write.format("iceberg").mode("overwrite").saveAsTable(table)


def writer_table(catalog: str, writer: str, origin: str) -> str:
    slug = f"{writer.replace('.', '_').replace(' ', '_')}_{origin.replace('.', '_')}"
    return f"{catalog}.ns.writer_{slug}".lower()


def measure_writers(
    session: Any, functions: Any, catalog: str, cells: dict[str, Any], tables: dict[str, Any]
) -> None:
    variant = "v2 copy-on-write"
    source = f"{catalog}.ns.writer_source"
    fresh(session, source, variant)
    for writer in WRITERS:
        for origin in ORIGINS:
            table = writer_table(catalog, writer, origin)
            for index, (text, column) in enumerate(SAMPLE):
                offset = 100 + 10 * index
                if writer in ("writeTo.create", "saveAsTable new"):
                    session.sql(f"DROP TABLE IF EXISTS {table}").collect()
                else:
                    fresh(session, table, variant)
                frame = frame_of(session, functions, source, origin, column, text, offset)
                cells[f"{variant}|{writer}|{origin}|{column}|{text}"] = attempt(
                    lambda frame=frame, writer=writer, table=table: write(
                        frame, writer, table, functions
                    ),
                    lambda table=table, column=column: column_state(
                        session, table, column, 0, 1000
                    ),
                )
            tables[f"{variant}|{writer}|{origin}"] = (table, table_state(session, table))


def measure_edges(
    session: Any, catalog: str, cells: dict[str, Any], tables: dict[str, Any]
) -> None:
    for variant in ("v2 copy-on-write", "v2 merge-on-read"):
        slug = variant.replace(" ", "_").replace("-", "_")
        table = f"{catalog}.ns.{slug}_edge"
        for template in EDGE_STATEMENTS:
            fresh(session, table, variant, EDGE)
            cells[f"{variant}|edge|{template}"] = attempt(
                statement(session, template.format(t=table)),
                lambda table=table: table_state(session, table),
            )
        tables[f"{variant}|edge"] = (table, table_state(session, table))


def measure(
    session: Any, functions: Any, catalog: str, parts: tuple[str, ...]
) -> tuple[dict[str, Any], dict[str, Any]]:
    session.sql(f"CREATE NAMESPACE IF NOT EXISTS {catalog}.ns").collect()
    cells: dict[str, Any] = {}
    tables: dict[str, Any] = {}
    for part in parts:
        if part in VARIANTS:
            measure_types(session, catalog, part, cells, tables)
            measure_regression(session, catalog, part, cells, tables)
        elif part == "statements":
            measure_statement_doors(session, catalog, cells, tables)
        elif part == "writers":
            measure_writers(session, functions, catalog, cells, tables)
        else:
            measure_edges(session, catalog, cells, tables)
    return cells, {key: state for key, (_, state) in tables.items()}


PARTS = (*VARIANTS, "statements", "writers", "edges")


def table_names(catalog: str, parts: tuple[str, ...]) -> dict[str, str]:
    names: dict[str, str] = {}
    for part in parts:
        if part in VARIANTS:
            slug = part.replace(" ", "_").replace("-", "_")
            doors = (*TYPE_DOORS, *STORE_DOORS) if part == "v2 copy-on-write" else tuple(TYPE_DOORS)
            for door in doors:
                names[f"{part}|{door}"] = f"{catalog}.ns.{slug}_{door.replace(' ', '_')}"
            names[f"{part}|regression"] = f"{catalog}.ns.{slug}_regression"
        elif part == "statements":
            for door in STATEMENT_DOORS:
                names[f"v2 copy-on-write|{door}"] = f"{catalog}.ns.door_{door.replace(' ', '_')}"
            names["v2 copy-on-write|ctas"] = f"{catalog}.ns.door_ctas"
        elif part == "writers":
            for writer in WRITERS:
                for origin in ORIGINS:
                    names[f"v2 copy-on-write|{writer}|{origin}"] = writer_table(
                        catalog, writer, origin
                    )
        else:
            for variant in ("v2 copy-on-write", "v2 merge-on-read"):
                slug = variant.replace(" ", "_").replace("-", "_")
                names[f"{variant}|edge"] = f"{catalog}.ns.{slug}_edge"
    return names
