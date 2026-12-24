from __future__ import annotations

import json
import math
import re
import struct
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from decimal import Decimal
from functools import partial
from pathlib import Path
from typing import Any, NamedTuple

import pyarrow as pa
import pyarrow.parquet as pq

ANSI_MODES: tuple[str, ...] = ("true", "false")
CATALOG = "sw3numcat"
BIG = "9223372036854775808"
SMALL = "-9223372036854775809"
NAN = float("nan")
INF = float("inf")
SIGN_SET_NAN: float = struct.unpack(">d", bytes.fromhex("fff8000000000001"))[0]
CAUSE = "cause"
CONTROL = "control"
BOTH_CAUSE: tuple[tuple[str, str], ...] = (("true", CAUSE), ("false", CAUSE))
BOTH_CONTROL: tuple[tuple[str, str], ...] = (("true", CONTROL), ("false", CONTROL))
OFF_CAUSE: tuple[tuple[str, str], ...] = (("false", CAUSE),)
OFF_CONTROL: tuple[tuple[str, str], ...] = (("false", CONTROL),)
NULL_FIELDS: tuple[tuple[str, str], ...] = (("spark.sql.jsonGenerator.ignoreNullFields", "false"),)
A_SCHEMA = "id INT, l BIGINT, i INT, s SMALLINT, b TINYINT"
A_TYPES = ("INT", "BIGINT", "INT", "SMALLINT", "TINYINT")
A_DATA: list[tuple[int | None, ...]] = [
    (1, None, None, None, None),
    (2, 5, 5, 5, 5),
    (3, -7, -7, -7, -7),
    (4, None, 9, None, 9),
    (5, 9223372036854775807, 2147483647, 32767, 127),
    (6, -9223372036854775808, -2147483648, -32768, -128),
    (7, 0, 0, 0, None),
]
A_ROWS = ", ".join(
    "("
    + ", ".join(
        f"CAST({'NULL' if value is None else value} AS {kind})"
        for value, kind in zip(row, A_TYPES, strict=True)
    )
    + ")"
    for row in A_DATA
)
FORMATS: dict[str, str] = {
    "v2cow": "'format-version'='2'",
    "v2mor": "'format-version'='2','write.delete.mode'='merge-on-read',"
    "'write.update.mode'='merge-on-read','write.merge.mode'='merge-on-read'",
    "v3mor": "'format-version'='3','write.delete.mode'='merge-on-read',"
    "'write.update.mode'='merge-on-read','write.merge.mode'='merge-on-read'",
}
TEXTS = [
    "0x1p3",
    " 0.8",
    "1d",
    "1f",
    "1.5D",
    "+5",
    "1e2",
    " 12 ",
    "Infinity",
    "-Infinity",
    "NaN",
    "inf",
    "0x10",
    "",
    " ",
    "12abc",
    "0x1.8p1",
    "1.0e",
    "\t2.5\n",
    None,
]


class Context(NamedTuple):
    session: Any
    functions: Any
    frames: dict[str, Any]
    names: dict[str, str]


class Cell(NamedTuple):
    key: str
    cause: str
    roles: tuple[tuple[str, str], ...]
    build: Callable[[Context], Any]
    settings: tuple[tuple[str, str], ...] = ()


def role(cell: Cell, ansi: str) -> str | None:
    return dict(cell.roles).get(ansi)


def _doubles(**columns: list[Any]) -> pa.Table:
    size = len(next(iter(columns.values())))
    arrays = {"id": pa.array(range(size), pa.int32())}
    arrays.update({name: pa.array(values, pa.float64()) for name, values in columns.items()})
    return pa.table(arrays)


def _arrays(values: list[list[float] | None]) -> pa.Table:
    return pa.table(
        {
            "id": pa.array(range(len(values)), pa.int32()),
            "xs": pa.array(values, pa.list_(pa.float64())),
        }
    )


def tables() -> dict[str, pa.Table]:
    a_types = (pa.int32(), pa.int64(), pa.int32(), pa.int16(), pa.int8())
    a_names = ("id", "l", "i", "s", "b")
    return {
        "pa": pa.table(
            {
                name: pa.array([row[index] for row in A_DATA], kind)
                for index, (name, kind) in enumerate(zip(a_names, a_types, strict=True))
            }
        ),
        "u": _doubles(x=[NAN, -INF, -2.0, -1.0, -0.5, -0.0, 0.0, 5e-324, 1.0, 2.675, INF, None]),
        "p": _doubles(
            x=[0.0, -0.0, 0.0, -0.0, -0.0, 0.0, -0.0, 0.0, 1.0, 1.0, -1.0, NAN, 1.0, None, INF],
            y=[-1.0, -1.0, 1.0, 1.0, -0.0, -0.0, 0.0, 0.0, -0.0, 0.0, -0.0, -0.0, None, -0.0, -0.0],
        ),
        "pn": _doubles(
            x=[1.0, -1.0, 1.0, -1.0, NAN, None, INF, 3.0],
            y=[2.0, 2.0, -2.0, -2.0, 1.0, 1.0, -INF, None],
        ),
        "z": _doubles(x=[-0.0, 0.0, 1.0, NAN, None, -0.0], y=[0.0, -0.0, -0.0, 0.0, 0.0, None]),
        "wb": _doubles(x=[NAN, -INF, -0.0, 0.0, 0.25, 0.999, 1.0, 1.5, INF, None]),
        "wbf": _doubles(x=[NAN, -0.0, 0.0, 0.25, 0.999, 1.0, 1.5, -3.0, None]),
        "dz": _doubles(
            x=[1.0, -1.0, 0.0, NAN, INF, None, 2.5],
            y=[-0.0, -0.0, -0.0, -0.0, -0.0, -0.0, 2.0],
        ),
        "dp": _doubles(
            x=[1.0, -1.0, 0.0, NAN, INF, None, 2.5],
            y=[0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 2.0],
        ),
        "nn": _doubles(x=[SIGN_SET_NAN, 1.0, 3.0]),
        "np": _doubles(x=[NAN, 1.0, 3.0]),
        "nna": _arrays([[SIGN_SET_NAN, 1.0, 3.0], [3.0, SIGN_SET_NAN, 1.0], None]),
        "npa": _arrays([[NAN, 1.0, 3.0], [3.0, NAN, 1.0], None]),
        "fsum": _doubles(v=[0.1, 0.2, 0.3, 1e16, 1.0, None, 3.3]),
        "fz": _doubles(v=[NAN, -0.0, 0.0, 1.0, None, INF, 2.5, 1e300, -2.5, 1.5]),
        "fi": pa.table(
            {
                "id": pa.array(range(8), pa.int32()),
                "v": pa.array([1, 2, 3, 4, 5, None, 7, 0], pa.int32()),
            }
        ),
        "st": pa.table(
            {
                "id": pa.array(range(len(TEXTS)), pa.int32()),
                "t": pa.array(TEXTS, pa.string()),
            }
        ),
    }


def prepare(session: Any, functions: Any, root: Path, ansi: str) -> Context:
    session.conf.set("spark.sql.ansi.enabled", ansi)
    prefix = f"sw3{ansi[0]}"
    folder = root / f"inputs-{ansi}"
    folder.mkdir(parents=True, exist_ok=True)
    namespace = f"{CATALOG}.sw3_{ansi}"
    names = {"p_": prefix, "ns": namespace, "t": f"{namespace}.t"}
    frames: dict[str, Any] = {}
    for name, table in tables().items():
        path = folder / f"{name}.parquet"
        pq.write_table(table, path)
        frame = session.read.parquet(str(path))
        frame.createOrReplaceTempView(f"{prefix}_{name}")
        frames[name] = frame
        names[name] = f"{prefix}_{name}"
    session.sql(f"CREATE NAMESPACE IF NOT EXISTS {namespace}").collect()
    session.sql(f"CREATE TABLE {names['t']} ({A_SCHEMA}) USING iceberg").collect()
    session.sql(f"INSERT INTO {names['t']} VALUES {A_ROWS}").collect()
    frames["a"] = session.table(names["t"])
    return Context(session, functions, frames, names)


def render(value: Any) -> Any:
    if isinstance(value, float):
        return "nan" if math.isnan(value) else value.hex()
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, dict):
        return sorted([render(key), render(item)] for key, item in value.items())
    if isinstance(value, (list, tuple)):
        return [render(item) for item in value]
    return value


def condition(error: Exception) -> str:
    found = re.search(r"\[([A-Z][A-Z0-9_]+(?:\.[A-Z0-9_]+)*)\]", str(error))
    return found.group(1) if found else "-"


@contextmanager
def _settings(session: Any, settings: tuple[tuple[str, str], ...]) -> Iterator[None]:
    for name, value in settings:
        session.conf.set(name, value)
    try:
        yield
    finally:
        for name, _ in settings:
            session.conf.unset(name)


def answer(context: Context, cell: Cell) -> dict[str, Any]:
    with _settings(context.session, cell.settings):
        try:
            frame = cell.build(context)
            schema = [
                [field.name, field.dataType.simpleString(), field.nullable]
                for field in frame.schema.fields
            ]
            rows = sorted((render(list(row)) for row in frame.collect()), key=json.dumps)
        except Exception as error:
            return {"error": condition(error)}
    return {"schema": schema, "rows": rows}


def run_sql(text: str, context: Context) -> Any:
    return context.session.sql(text.format(**context.names))


def select_column(frame: str, make: Callable[[Any], Any], context: Context) -> Any:
    return context.frames[frame].select("id", make(context.functions).alias("v"))


def select_expr(frame: str, text: str, context: Context) -> Any:
    return context.frames[frame].select("id", context.functions.expr(text).alias("v"))


def aggregate(frame: str, make: Callable[[Any], Any], context: Context) -> Any:
    return context.frames[frame].agg(make(context.functions).alias("v"))


def store(
    name: str, schema: str, statements: tuple[str, ...], properties: str, context: Context
) -> Any:
    table = f"{context.names['ns']}.{name}"
    created = f"CREATE TABLE {table} ({schema}) USING iceberg"
    if properties:
        created = f"{created} TBLPROPERTIES ({properties})"
    context.session.sql(created).collect()
    for statement in statements:
        context.session.sql(statement.format(d=table, **context.names)).collect()
    return context.session.table(table)


def sql_cells(cause: str, rows: list[tuple[str, tuple[tuple[str, str], ...], str]]) -> list[Cell]:
    return [Cell(key, cause, roles, partial(run_sql, text)) for key, roles, text in rows]
