from __future__ import annotations

import argparse
import datetime
import json
import math
import re
import sys
from collections.abc import Callable
from decimal import Decimal
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

FIXTURE = Path(__file__).with_name("spark_range_frame_gap_1_spark_oracle.json")
ANSI_MODES = ("true", "false")
ZONES = ("America/New_York", "Asia/Kolkata")
CATALOG = "rangegap"
KEYS = [1, 10, 11, 12, 30, 31, 50, 51, None, 1, 10, 11, 30, 31]
GROUPS = [1, 1, 1, 1, 1, 1, 1, 1, 2, 2, 2, 2, 2, 2]
VALUES = [3, 40, -7, 12, 25, 8, -2, 30, 4, 6, None, 13, 21, 17]
YS = [2.0, 7.5, -1.0, 4.0, 9.0, 0.5, 3.0, 6.0, -2.5, 8.0, 1.5, 5.0, -3.0, 2.5]
DAY = datetime.date(2020, 1, 1)
UTC = datetime.UTC
INSTANTS = [
    datetime.datetime(2026, 3, 6, 5, 0, tzinfo=UTC),
    datetime.datetime(2026, 3, 7, 5, 0, tzinfo=UTC),
    datetime.datetime(2026, 3, 7, 6, 30, tzinfo=UTC),
    datetime.datetime(2026, 3, 8, 5, 0, tzinfo=UTC),
    datetime.datetime(2026, 3, 8, 6, 30, tzinfo=UTC),
    datetime.datetime(2026, 3, 8, 7, 30, tzinfo=UTC),
    datetime.datetime(2026, 3, 9, 4, 0, tzinfo=UTC),
    datetime.datetime(2026, 3, 9, 5, 0, tzinfo=UTC),
    datetime.datetime(2026, 3, 12, 4, 0, tzinfo=UTC),
    datetime.datetime(2026, 3, 12, 5, 30, tzinfo=UTC),
    None,
    datetime.datetime(2026, 3, 8, 6, 0, tzinfo=UTC),
    datetime.datetime(2026, 3, 8, 7, 0, tzinfo=UTC),
    datetime.datetime(2026, 3, 10, 7, 0, tzinfo=UTC),
]
ZONE_GROUPS = [1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 2, 2, 2, 2]
ZONE_VALUES = [1.0, 2.0, 4.0, 8.0, 16.0, 32.0, 64.0, 128.0, 256.0, 512.0, 5.0, None, 3.0, 7.0]
ZONE_DAYS = [1, 2, 2, 4, 5, 5, 9, 10, 14, 15, None, 2, 3, 7]
BIG_KEYS = [1, 2, 3, 10]
BIG_DECIMALS = [Decimal(6 * 10**37)] * 3 + [Decimal(5)]
BIG_LONGS = [9 * 10**18] * 3 + [5]
INFINITY = float("inf")
EDGE_GROUPS = [1, 1, 1, 1, 1, 2, 2, 2, 2, 3, 3, 3, 3, 3]
EDGE_KEYS = [1, 2, 3, 4, 5, 1, 2, 3, 4, 1, 2, 3, 4, 5]
EDGE_VALUES = [1.0, INFINITY, 2.0, 3.0, 4.0, 1e308, 1e308, 1.0, 5.0, INFINITY, None, None, 5.0, 7.0]
RESIDUE_VALUES = [1048576.0, 0.3, None, None, 0.001, 0.002, None, None]
TIES = [0.0, -0.0, 1.0, -0.0, 0.0, None]

Build = Callable[[Any], Any]


def pin_table() -> pa.Table:
    return pa.table(
        {
            "id": pa.array(range(1, len(KEYS) + 1), pa.int32()),
            "g": pa.array(GROUPS, pa.int32()),
            "v": pa.array(KEYS, pa.int64()),
            "i": pa.array(VALUES, pa.int32()),
            "l": pa.array([None if n is None else n * 1000000007 for n in VALUES], pa.int64()),
            "x": pa.array([None if n is None else float(n) for n in VALUES], pa.float64()),
            "y": pa.array(YS, pa.float64()),
            "dec": pa.array(
                [None if n is None else Decimal(n) + Decimal("0.25") for n in VALUES],
                pa.decimal128(10, 2),
            ),
            "s": pa.array([None if n is None else f"k{n + 50:03d}" for n in VALUES], pa.string()),
            "dd": pa.array(
                [None if n is None else DAY + datetime.timedelta(days=n + 50) for n in VALUES],
                pa.date32(),
            ),
            "b": pa.array([None if n is None else n % 3 == 0 for n in VALUES], pa.bool_()),
        }
    )


def zoned_table() -> pa.Table:
    return pa.table(
        {
            "id": pa.array(range(1, len(INSTANTS) + 1), pa.int32()),
            "g": pa.array(ZONE_GROUPS, pa.int32()),
            "ts": pa.array(INSTANTS, pa.timestamp("us", tz="UTC")),
            "d": pa.array(
                [None if n is None else datetime.date(2026, 3, n) for n in ZONE_DAYS],
                pa.date32(),
            ),
            "x": pa.array(ZONE_VALUES, pa.float64()),
        }
    )


def big_table() -> pa.Table:
    return pa.table(
        {
            "id": pa.array(range(1, len(BIG_KEYS) + 1), pa.int32()),
            "v": pa.array(BIG_KEYS, pa.int32()),
            "z": pa.array(BIG_DECIMALS, pa.decimal128(38, 0)),
            "l": pa.array(BIG_LONGS, pa.int64()),
        }
    )


def edge_table() -> pa.Table:
    return pa.table(
        {
            "id": pa.array(range(1, len(EDGE_KEYS) + 1), pa.int32()),
            "g": pa.array(EDGE_GROUPS, pa.int32()),
            "v": pa.array(EDGE_KEYS, pa.int32()),
            "x": pa.array(EDGE_VALUES, pa.float64()),
        }
    )


def ties_table() -> pa.Table:
    return pa.table(
        {
            "id": pa.array(range(1, len(TIES) + 1), pa.int32()),
            "v": pa.array(range(1, len(TIES) + 1), pa.int64()),
            "x": pa.array(TIES, pa.float64()),
        }
    )


def residue_table() -> pa.Table:
    return pa.table(
        {
            "id": pa.array(range(1, len(RESIDUE_VALUES) + 1), pa.int32()),
            "v": pa.array(range(1, len(RESIDUE_VALUES) + 1), pa.int32()),
            "x": pa.array(RESIDUE_VALUES, pa.float64()),
        }
    )


TABLES: dict[str, Callable[[], pa.Table]] = {
    "pin": pin_table,
    "big": big_table,
    "edge": edge_table,
    "residue": residue_table,
    "ties": ties_table,
}
FUNCTIONS: dict[str, tuple[str, Build | None]] = {
    "sum.int": ("sum(i)", lambda f: f.sum("i")),
    "sum.bigint": ("sum(l)", lambda f: f.sum("l")),
    "sum.double": ("sum(x)", lambda f: f.sum("x")),
    "sum.decimal": ("sum(dec)", lambda f: f.sum("dec")),
    "count.double": ("count(x)", lambda f: f.count("x")),
    "count.star": ("count(*)", lambda f: f.count(f.lit(1))),
    "count.string": ("count(s)", lambda f: f.count("s")),
    "avg.int": ("avg(i)", lambda f: f.avg("i")),
    "avg.double": ("avg(x)", lambda f: f.avg("x")),
    "avg.decimal": ("avg(dec)", lambda f: f.avg("dec")),
    "mean.double": ("mean(x)", lambda f: f.mean("x")),
    "min.int": ("min(i)", lambda f: f.min("i")),
    "min.double": ("min(x)", lambda f: f.min("x")),
    "min.decimal": ("min(dec)", lambda f: f.min("dec")),
    "min.string": ("min(s)", lambda f: f.min("s")),
    "min.date": ("min(dd)", lambda f: f.min("dd")),
    "max.int": ("max(i)", lambda f: f.max("i")),
    "max.double": ("max(x)", lambda f: f.max("x")),
    "max.decimal": ("max(dec)", lambda f: f.max("dec")),
    "max.string": ("max(s)", lambda f: f.max("s")),
    "max.date": ("max(dd)", lambda f: f.max("dd")),
    "sum.dt_interval": ("sum(make_dt_interval(i, 0, 0, 0))", None),
    "try_avg.double": ("try_avg(x)", lambda f: f.try_avg("x")),
    "var_samp": ("var_samp(x)", lambda f: f.var_samp("x")),
    "var_pop": ("var_pop(x)", lambda f: f.var_pop("x")),
    "stddev": ("stddev(x)", lambda f: f.stddev("x")),
    "stddev_samp": ("stddev_samp(x)", lambda f: f.stddev_samp("x")),
    "stddev_pop": ("stddev_pop(x)", lambda f: f.stddev_pop("x")),
    "regr_count": ("regr_count(y, x)", lambda f: f.regr_count("y", "x")),
    "regr_avgx": ("regr_avgx(y, x)", lambda f: f.regr_avgx("y", "x")),
    "regr_avgy": ("regr_avgy(y, x)", lambda f: f.regr_avgy("y", "x")),
    "regr_sxx": ("regr_sxx(y, x)", lambda f: f.regr_sxx("y", "x")),
    "regr_syy": ("regr_syy(y, x)", lambda f: f.regr_syy("y", "x")),
    "regr_sxy": ("regr_sxy(y, x)", lambda f: f.regr_sxy("y", "x")),
    "regr_slope": ("regr_slope(y, x)", lambda f: f.regr_slope("y", "x")),
    "regr_intercept": ("regr_intercept(y, x)", lambda f: f.regr_intercept("y", "x")),
    "regr_r2": ("regr_r2(y, x)", lambda f: f.regr_r2("y", "x")),
    "array_agg": ("array_agg(x)", lambda f: f.array_agg("x")),
    "count_if": ("count_if(x > 5)", lambda f: f.count_if(f.col("x") > 5)),
    "bit_xor.int": ("bit_xor(i)", lambda f: f.bit_xor("i")),
    "bit_xor.bigint": ("bit_xor(l)", lambda f: f.bit_xor("l")),
    "corr": ("corr(x, y)", lambda f: f.corr("x", "y")),
    "collect_list.control": ("collect_list(x)", lambda f: f.collect_list("x")),
    "sum_distinct.int": ("sum(DISTINCT i)", None),
    "count_distinct.double": ("count(DISTINCT x)", None),
}
DISTINCT_TWINS = {
    "sum_distinct.int": "sum.int",
    "count_distinct.double": "count.double",
}
NATIVE_FUNCTIONS = (
    "sum.int",
    "sum.double",
    "count.double",
    "count.star",
    "avg.double",
    "min.int",
    "min.double",
    "min.string",
    "min.date",
    "max.int",
    "max.double",
    "max.string",
    "var_pop",
    "stddev_pop",
    "regr_sxx",
    "bit_xor.int",
    "corr",
    "regr_count",
    "sum_distinct.int",
    "count_distinct.double",
)
FRAMES = {
    "before": ("RANGE BETWEEN 2 PRECEDING AND 1 PRECEDING", (-2, -1)),
    "after": ("RANGE BETWEEN 1 FOLLOWING AND 2 FOLLOWING", (1, 2)),
}
ORDERS: dict[str, tuple[str, Build]] = {
    "asc": ("ASC NULLS FIRST", lambda f: f.col("v").asc_nulls_first()),
    "desc": ("DESC NULLS LAST", lambda f: f.col("v").desc_nulls_last()),
}
SMALLEST = {
    "known/sum-before": "SELECT i, sum(x) OVER (ORDER BY i RANGE BETWEEN 2 PRECEDING AND 1 "
    "PRECEDING) AS r FROM VALUES (1, 1), (2, 2), (10, 4), (11, 8), (20, 16), (21, 32) AS t(i, x) "
    "ORDER BY i",
    "known/sum-after": "SELECT i, sum(x) OVER (ORDER BY i RANGE BETWEEN 1 FOLLOWING AND 2 "
    "FOLLOWING) AS r FROM VALUES (1, 1), (10, 2), (11, 4), (20, 8), (21, 16), (22, 32) AS t(i, x) "
    "ORDER BY i",
    "known/null-key-row": "SELECT i, sum(x) OVER (ORDER BY k DESC NULLS FIRST RANGE BETWEEN 2 "
    "PRECEDING AND 1 PRECEDING) AS r FROM VALUES (1, CAST(NULL AS INT), 7.0D), (2, 5, 9.0D), "
    "(3, 4, 4.0D), (4, 3, 2.0D) AS t(i, k, x) ORDER BY i",
    "known/double-key": "SELECT i, count(d) OVER (ORDER BY d RANGE BETWEEN 2.5 PRECEDING AND 0.5 "
    "PRECEDING) AS r FROM VALUES (1, 0.5D), (2, 1.5D), (3, 2.5D), (4, 4.0D), (5, 7.0D), "
    "(6, 9.0D) AS t(i, d) ORDER BY i",
}
ZONED = {
    "ts-hours-before": "sum(x) OVER (PARTITION BY g ORDER BY ts RANGE BETWEEN INTERVAL 2 HOURS "
    "PRECEDING AND INTERVAL 1 HOURS PRECEDING)",
    "ts-hours-after": "count(x) OVER (PARTITION BY g ORDER BY ts RANGE BETWEEN INTERVAL 1 HOURS "
    "FOLLOWING AND INTERVAL 2 HOURS FOLLOWING)",
    "ts-days-before": "sum(x) OVER (PARTITION BY g ORDER BY ts RANGE BETWEEN INTERVAL 2 DAYS "
    "PRECEDING AND INTERVAL 1 DAYS PRECEDING)",
    "ts-days-refill": "max(x) OVER (PARTITION BY g ORDER BY ts DESC RANGE BETWEEN INTERVAL 3 DAYS "
    "PRECEDING AND INTERVAL 1 DAYS PRECEDING)",
    "date-days-before": "sum(x) OVER (PARTITION BY g ORDER BY d RANGE BETWEEN INTERVAL 2 DAYS "
    "PRECEDING AND INTERVAL 1 DAYS PRECEDING)",
    "date-days-after": "min(x) OVER (PARTITION BY g ORDER BY d RANGE BETWEEN INTERVAL 1 DAYS "
    "FOLLOWING AND INTERVAL 3 DAYS FOLLOWING)",
}
WRITE_SELECT = (
    "SELECT id, sum(x) OVER (PARTITION BY g ORDER BY v ASC NULLS FIRST RANGE BETWEEN 2 PRECEDING "
    "AND 1 PRECEDING) AS s, min(x) OVER (PARTITION BY g ORDER BY v ASC NULLS FIRST RANGE BETWEEN "
    "1 FOLLOWING AND 2 FOLLOWING) AS m FROM pin"
)
WRITES = ("insert", "ctas", "merge")
BESIDE = "OVER (ORDER BY v RANGE BETWEEN 2 PRECEDING AND 1 PRECEDING)"
OVERFLOWS = {"decimal-sum": "sum(z)", "decimal-avg": "avg(z)", "bigint-sum": "sum(l)"}
EDGES = {
    "infinity-sum": ("sum(x)", 1),
    "infinity-avg": ("avg(x)", 1),
    "infinity-var_pop": ("var_pop(x)", 1),
    "large-sum": ("sum(x)", 2),
    "infinity-nulls-stay-sum": ("sum(x)", 3),
}
REVERSED = {
    "sum-before": ("sum(x)", "before"),
    "sum-after": ("sum(x)", "after"),
    "min-before": ("min(x)", "before"),
    "min-after": ("min(x)", "after"),
}
REVERSED_TIES = {
    "max-tie-before": ("max(x)", "before"),
    "min-tie-before": ("min(x)", "before"),
}
STORES = {
    "overflow-decimal": (
        "(v INT, s DECIMAL(38,0), a DECIMAL(38,4))",
        f"SELECT v, sum(z) {BESIDE} AS s, avg(z) {BESIDE} AS a FROM big",
    ),
    "overflow-bigint": ("(v INT, s BIGINT)", f"SELECT v, sum(l) {BESIDE} AS s FROM big"),
    "infinity": (
        "(v INT, s DOUBLE, a DOUBLE, p DOUBLE)",
        f"SELECT v, sum(x) {BESIDE} AS s, avg(x) {BESIDE} AS a, var_pop(x) {BESIDE} AS p "
        "FROM edge WHERE g = 1",
    ),
    "large": ("(v INT, s DOUBLE)", f"SELECT v, sum(x) {BESIDE} AS s FROM edge WHERE g = 2"),
}
VALUED = "x IS NOT NULL"
RESIDUES: dict[str, tuple[str, str | None]] = {
    "sum": ("sum(x)", None),
    "avg": ("avg(x)", None),
    "mean": ("mean(x)", None),
    "try_avg": ("try_avg(x)", None),
    "sum-filter": (f"sum(x) FILTER (WHERE {VALUED})", f"sum(CASE WHEN {VALUED} THEN x END)"),
    "avg-filter": (f"avg(x) FILTER (WHERE {VALUED})", f"avg(CASE WHEN {VALUED} THEN x END)"),
}
NATIVE_RESIDUES = ("sum", "avg", "mean", "sum-filter", "avg-filter")
RESIDUE_COLUMNS = "(v INT, s DOUBLE, a DOUBLE)"
RESIDUE_WRITES = ("residue-insert", "residue-ctas", "residue-merge", "residue-insert-filter")


def window_sql(fid: str, frame_id: str, order_id: str) -> str:
    call = FUNCTIONS[fid][0]
    window = f"PARTITION BY g ORDER BY v {ORDERS[order_id][0]} {FRAMES[frame_id][0]}"
    return f"SELECT id, {call} OVER ({window}) AS r FROM pin ORDER BY id"


def overflow_sql(name: str) -> str:
    return f"SELECT v, {OVERFLOWS[name]} {BESIDE} AS r FROM big ORDER BY v"


def edge_sql(name: str) -> str:
    call, group = EDGES[name]
    return f"SELECT v, {call} {BESIDE} AS r FROM edge WHERE g = {group} ORDER BY v"


def reversed_sql(name: str) -> str:
    tied = name in REVERSED_TIES
    call, frame_id = (REVERSED_TIES if tied else REVERSED)[name]
    window = f"ORDER BY v ASC NULLS FIRST {FRAMES[frame_id][0]}"
    value = f"CAST({call} OVER ({window}) AS STRING)" if tied else f"{call} OVER ({window})"
    table = "ties" if tied else "pin"
    source = f"(SELECT id, v, x FROM {table} ORDER BY v DESC NULLS LAST LIMIT 100) AS sd"
    return f"SELECT id, {value} AS r FROM {source}"


def residue_sql(call: str) -> str:
    return f"SELECT v, {call} {BESIDE} AS r FROM residue ORDER BY v"


def residue_call(name: str, spark: bool) -> str:
    call, twin = RESIDUES[name]
    return twin if spark and twin is not None else call


def residue_select(spark: bool, filtered: bool) -> str:
    sums, averages = ("sum-filter", "avg-filter") if filtered else ("sum", "avg")
    return (
        f"SELECT v, {residue_call(sums, spark)} {BESIDE} AS s, "
        f"{residue_call(averages, spark)} {BESIDE} AS a FROM residue"
    )


def cells() -> list[dict[str, Any]]:
    found: list[dict[str, Any]] = []
    for fid, (_call, build) in FUNCTIONS.items():
        for frame_id in FRAMES:
            for order_id in ORDERS:
                key = f"{fid}/{frame_id}/{order_id}"
                found.append({"key": f"sql/{key}", "sql": window_sql(fid, frame_id, order_id)})
                if build is not None:
                    found.append({"key": f"df/{key}", "df": (build, frame_id, order_id)})
    for key, sql in SMALLEST.items():
        found.append({"key": f"smallest/{key}", "sql": sql})
    for name in OVERFLOWS:
        found.append({"key": f"sql/overflow/{name}", "sql": overflow_sql(name)})
    for name in EDGES:
        found.append({"key": f"sql/edge/{name}", "sql": edge_sql(name)})
    for name in (*REVERSED, *REVERSED_TIES):
        found.append({"key": f"sql/reverse/{name}", "sql": f"{reversed_sql(name)} ORDER BY id"})
    for name, (call, twin) in RESIDUES.items():
        cell = {"key": f"sql/residue/{name}", "sql": residue_sql(call)}
        if twin is not None:
            cell["spark_sql"] = residue_sql(twin)
        found.append(cell)
    return found


def native_cells() -> list[dict[str, Any]]:
    windows = [
        {"key": f"native/{fid}/{frame_id}/{order_id}", "sql": window_sql(fid, frame_id, order_id)}
        for fid in NATIVE_FUNCTIONS
        for frame_id in FRAMES
        for order_id in ORDERS
    ]
    edges = [{"key": f"native/edge/{name}", "sql": edge_sql(name)} for name in EDGES]
    reverses = [
        {"key": f"native/reverse/{name}", "sql": f"{reversed_sql(name)} ORDER BY id"}
        for name in REVERSED
    ]
    residues = [
        {"key": f"native/residue/{name}", "sql": residue_sql(RESIDUES[name][0])}
        for name in NATIVE_RESIDUES
    ]
    return windows + edges + reverses + residues


def render(value: Any) -> Any:
    if isinstance(value, float) and not math.isfinite(value):
        return f"double:{value!r}"
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, datetime.datetime | datetime.date):
        return value.isoformat()
    if isinstance(value, datetime.timedelta):
        return f"interval-seconds:{value.total_seconds()!r}"
    if hasattr(value, "asDict"):
        return {k: render(v) for k, v in value.asDict(recursive=False).items()}
    if isinstance(value, list | tuple):
        return [render(item) for item in value]
    return value


def outcome(error: Exception) -> str:
    condition = re.search(r"\[([A-Z][A-Z0-9_]+)\]", str(error))
    first = str(error).splitlines()[0][:120] if str(error) else ""
    return f"{type(error).__name__}:{condition.group(1) if condition else first}"


def rendered(rows: list[list[Any]]) -> dict[str, Any]:
    return {
        "rows": [render(row) for row in rows],
        "types": sorted({type(row[-1]).__name__ for row in rows if row}),
    }


def answer(build: Callable[[], Any]) -> dict[str, Any]:
    try:
        rows = [list(row) for row in build().collect()]
    except Exception as error:
        return {"error": outcome(error)}
    return rendered(rows)


def dataframe(functions: Any, window: Any, frame: Any, spec: tuple[Build, str, str]) -> Any:
    build, frame_id, order_id = spec
    low, high = FRAMES[frame_id][1]
    over = window.partitionBy("g").orderBy(ORDERS[order_id][1](functions)).rangeBetween(low, high)
    return frame.select("id", build(functions).over(over).alias("r")).orderBy("id")


def stored(session: Any, namespace: str, write: str) -> dict[str, Any]:
    target = f"{namespace}.{write}"
    columns = "(id INT, s DOUBLE, m DOUBLE) USING iceberg"
    if write == "insert":
        statements = [f"CREATE TABLE {target} {columns}", f"INSERT INTO {target} {WRITE_SELECT}"]
    elif write == "ctas":
        statements = [f"CREATE TABLE {target} USING iceberg AS {WRITE_SELECT}"]
    else:
        statements = [
            f"CREATE TABLE {target} {columns}",
            f"MERGE INTO {target} AS t USING ({WRITE_SELECT}) AS src ON t.id = src.id "
            "WHEN NOT MATCHED THEN INSERT (id, s, m) VALUES (src.id, src.s, src.m)",
        ]
    for statement in statements:
        try:
            session.sql(statement).collect()
        except Exception as error:
            return {"error": outcome(error)}
    return answer(lambda: session.sql(f"SELECT * FROM {target} ORDER BY id"))


def inserted(session: Any, namespace: str, name: str) -> dict[str, Any]:
    columns, select = STORES[name]
    target = f"{namespace}.{name.replace('-', '_')}"
    for statement in (
        f"CREATE TABLE {target} {columns} USING iceberg",
        f"INSERT INTO {target} {select}",
    ):
        try:
            session.sql(statement).collect()
        except Exception as error:
            return {"error": outcome(error)}
    return answer(lambda: session.sql(f"SELECT * FROM {target} ORDER BY v"))


def residue_stored(session: Any, namespace: str, name: str, spark: bool) -> dict[str, Any]:
    target = f"{namespace}.{name.replace('-', '_')}"
    select = residue_select(spark, name.endswith("-filter"))
    create = f"CREATE TABLE {target} {RESIDUE_COLUMNS} USING iceberg"
    if name == "residue-ctas":
        statements = [f"CREATE TABLE {target} USING iceberg AS {select}"]
    elif name == "residue-merge":
        statements = [
            create,
            f"INSERT INTO {target} VALUES (6, -1.0, -1.0), (7, -1.0, -1.0)",
            f"MERGE INTO {target} AS t USING ({select}) AS src ON t.v = src.v "
            "WHEN MATCHED THEN UPDATE SET s = src.s, a = src.a "
            "WHEN NOT MATCHED THEN INSERT (v, s, a) VALUES (src.v, src.s, src.a)",
        ]
    else:
        statements = [create, f"INSERT INTO {target} {select}"]
    for statement in statements:
        try:
            session.sql(statement).collect()
        except Exception as error:
            return {"error": outcome(error)}
    return answer(lambda: session.sql(f"SELECT * FROM {target} ORDER BY v"))


def measure(
    session: Any, functions: Any, window: Any, root: Path, ansi: str, spark: bool = False
) -> dict[str, Any]:
    session.conf.set("spark.sql.ansi.enabled", ansi)
    session.conf.set("spark.sql.session.timeZone", "UTC")
    views: dict[str, Any] = {}
    for name, table in TABLES.items():
        path = root / f"{name}-{ansi}.parquet"
        pq.write_table(table(), path)
        views[name] = session.read.parquet(str(path))
        views[name].createOrReplaceTempView(name)
    frame = views["pin"]
    found: dict[str, Any] = {}
    for cell in cells():
        if "sql" in cell:
            sql = cell.get("spark_sql", cell["sql"]) if spark else cell["sql"]
            found[cell["key"]] = answer(lambda s=sql: session.sql(s))
        else:
            found[cell["key"]] = answer(lambda c=cell: dataframe(functions, window, frame, c["df"]))
    namespace = f"{CATALOG}.gap_{ansi}"
    session.sql(f"CREATE NAMESPACE IF NOT EXISTS {namespace}").collect()
    for write in WRITES:
        found[f"write/{write}"] = stored(session, namespace, write)
    for name in STORES:
        found[f"write/{name}"] = inserted(session, namespace, name)
    for name in RESIDUE_WRITES:
        found[f"write/{name}"] = residue_stored(session, namespace, name, spark)
    zoned = root / f"zoned-{ansi}.parquet"
    pq.write_table(zoned_table(), zoned)
    for zone in ZONES:
        session.conf.set("spark.sql.session.timeZone", zone)
        session.read.parquet(str(zoned)).createOrReplaceTempView("zoned")
        for name, call in ZONED.items():
            sql = f"SELECT id, {call} AS r FROM zoned ORDER BY id"
            found[f"zone/{zone}/{name}"] = answer(lambda s=sql: session.sql(s))
    session.conf.set("spark.sql.session.timeZone", "UTC")
    return found


def record(path: Path, scratch: Path, jar: str) -> None:
    from pyspark.sql import SparkSession, functions
    from pyspark.sql.window import Window

    session = (
        SparkSession.builder.master("local[1]")
        .config("spark.ui.enabled", "false")
        .config("spark.jars", jar)
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config(f"spark.sql.catalog.{CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{CATALOG}.type", "hadoop")
        .config(f"spark.sql.catalog.{CATALOG}.warehouse", str(scratch / "warehouse"))
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("OFF")
    document = {
        "spark": session.version,
        "recorded": "2026-12-31",
        "settings": {
            "spark.sql.session.timeZone": ["UTC", *ZONES],
            "spark.sql.ansi.enabled": list(ANSI_MODES),
        },
        "modes": {
            ansi: measure(session, functions, Window, scratch, ansi, spark=True)
            for ansi in ANSI_MODES
        },
    }
    session.stop()
    path.write_text(json.dumps(document, indent=1, sort_keys=True) + "\n", encoding="utf-8")


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--out", type=Path, default=FIXTURE)
    parser.add_argument("--scratch", type=Path, required=True)
    parser.add_argument("--jar", required=True)
    arguments = parser.parse_args(argv)
    arguments.scratch.mkdir(parents=True, exist_ok=True)
    record(arguments.out, arguments.scratch, arguments.jar)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
