from __future__ import annotations

import datetime as dt
import shutil
from decimal import Decimal
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

CATALOG = "pe"
OLD_CATALOG = "po"
FIXTURE_ROOT = Path("/tmp/repark-pre-epoch-day-partition-1")
FIXTURE_TABLES = ("old_ts", "old_ntz")
TYPES = {"ts": "TIMESTAMP", "ntz": "TIMESTAMP_NTZ"}
ROWS = (
    (1, "1969-12-30 23:59:59.5"),
    (2, "1969-12-30 23:59:59.000001"),
    (3, "1969-12-30 23:59:59.999999"),
    (4, "1969-12-30 23:59:59"),
    (5, "1969-12-31 00:00:00"),
    (6, "1969-12-31 00:00:00.5"),
    (7, "1970-01-02 12:00:00"),
    (8, "1968-12-31 23:59:59.5"),
)
PREDICATES = {
    "between_day": "ts BETWEEN {t}'1969-12-30 00:00:00' AND {t}'1969-12-30 23:59:59.999999'",
    "eq_frac5": "ts = {t}'1969-12-30 23:59:59.5'",
    "eq_frac000001": "ts = {t}'1969-12-30 23:59:59.000001'",
    "ge_frac5": "ts >= {t}'1969-12-30 23:59:59.5'",
    "gt_frac4": "ts > {t}'1969-12-30 23:59:59.4'",
    "ge_next_midnight": "ts >= {t}'1969-12-31 00:00:00'",
    "lt_next_midnight": "ts < {t}'1969-12-31 00:00:00'",
    "le_frac5": "ts <= {t}'1969-12-30 23:59:59.5'",
    "in_two": "ts IN ({t}'1969-12-30 23:59:59.5', {t}'1969-12-30 23:59:59.000001')",
    "ne_frac5": "ts <> {t}'1969-12-30 23:59:59.5'",
    "castdate": "CAST(ts AS DATE) = DATE'1969-12-30'",
}
DML_ROWS = ((1, "1969-12-30 12:00:00"), (2, "1969-12-30 23:59:59.5"), (3, "1969-12-31 12:00:00"))
TEN_POW_38 = 10**38
DECIMAL_SOURCES = {
    "38_0": ((38, 0), TEN_POW_38),
    "38_38": ((38, 38), TEN_POW_38),
    "10_2": ((10, 2), 123456789012),
    "18_4": ((18, 4), 10**18 + 5),
}


def literal(kind: str) -> str:
    return "TIMESTAMP_NTZ" if kind == "ntz" else "TIMESTAMP"


def values_sql(kind: str, rows: tuple[tuple[int, str], ...]) -> str:
    return ", ".join(f"({i}, {literal(kind)}'{text}')" for i, text in rows)


def create_sql(table: str, kind: str) -> str:
    return (
        f"CREATE TABLE {CATALOG}.db.{table} (id INT, ts {TYPES[kind]}) USING iceberg "
        "PARTITIONED BY (days(ts)) TBLPROPERTIES ('format-version' = '2')"
    )


def norm(value: Any) -> Any:
    if isinstance(value, Decimal):
        return format(value, "f")
    if isinstance(value, (dt.date, dt.datetime)):
        return value.isoformat()
    if isinstance(value, (list, tuple)):
        return [norm(item) for item in value]
    return value


def rows_of(session: Any, sql: str) -> list[Any]:
    return sorted((norm(list(row)) for row in session.sql(sql).collect()), key=repr)


def attempt(action: Any) -> dict[str, Any]:
    try:
        return {"ok": True, "rows": norm(action())}
    except Exception as error:
        return {"ok": False, "error": str(error).split("\n")[0][:200]}


def stage_fixture(source: Path) -> dict[str, Path]:
    if FIXTURE_ROOT.exists():
        shutil.rmtree(FIXTURE_ROOT)
    shutil.copytree(source, FIXTURE_ROOT / "wh" / "db")
    latest = {}
    for table in FIXTURE_TABLES:
        metadata = sorted(
            (FIXTURE_ROOT / "wh" / "db" / table / "metadata").glob("v*.metadata.json"),
            key=lambda path: int(path.name[1:].split(".", 1)[0]),
        )
        latest[table] = metadata[-1]
    return latest


def write_decimal_sources(directory: Path) -> dict[str, Path]:
    directory.mkdir(parents=True, exist_ok=True)
    paths = {}
    for key, ((precision, scale), bad) in DECIMAL_SOURCES.items():
        data = b"".join(v.to_bytes(16, "little", signed=True) for v in (bad, 5))
        column = pa.Array.from_buffers(
            pa.decimal128(precision, scale), 2, [None, pa.py_buffer(data)]
        )
        path = directory / f"bad_{key}.parquet"
        pq.write_table(pa.table({"id": pa.array([1, 2], pa.int32()), "d": column}), path)
        paths[key] = path
    return paths


def partition_cells(session: Any) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for kind in TYPES:
        table = f"p_{kind}"
        session.sql(create_sql(table, kind)).collect()
        session.sql(f"INSERT INTO {CATALOG}.db.{table} VALUES {values_sql(kind, ROWS)}").collect()
        out[f"partition.{kind}"] = attempt(
            lambda t=table: rows_of(
                session,
                f"SELECT CAST(partition.ts_day AS STRING), record_count "
                f"FROM {CATALOG}.db.{t}.files",
            )
        )
        for name, predicate in PREDICATES.items():
            where = predicate.format(t=literal(kind))
            out[f"read_head.{kind}.{name}"] = attempt(
                lambda t=table, w=where: rows_of(
                    session, f"SELECT id FROM {CATALOG}.db.{t} WHERE {w}"
                )
            )
    return out


def old_value_cells(session: Any, latest: dict[str, Path], register: bool) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for kind, table in zip(TYPES, FIXTURE_TABLES, strict=True):
        if register:
            session.sql(
                f"CALL {OLD_CATALOG}.system.register_table(table => 'db.{table}', "
                f"metadata_file => '{latest[table]}')"
            ).collect()
        for name, predicate in PREDICATES.items():
            where = predicate.format(t=literal(kind))
            out[f"read_old.{kind}.{name}"] = attempt(
                lambda t=table, w=where: rows_of(
                    session, f"SELECT id FROM {OLD_CATALOG}.db.{t} WHERE {w}"
                )
            )
    for kind, table in zip(TYPES, FIXTURE_TABLES, strict=True):
        out[f"delete_old.{kind}"] = attempt(
            lambda t=table, k=kind: (
                session.sql(
                    f"DELETE FROM {OLD_CATALOG}.db.{t} "
                    f"WHERE ts >= {literal(k)}'1969-12-31 00:00:00'"
                ).collect(),
                rows_of(session, f"SELECT id FROM {OLD_CATALOG}.db.{t}"),
            )[1]
        )
    return out


def dml_cells(session: Any) -> dict[str, Any]:
    out: dict[str, Any] = {}
    six = "TIMESTAMP'1969-12-30 06:00:00'"
    actions = {
        "overwrite_partitions": lambda t: (
            session.sql(f"SELECT 9 AS id, {six} AS ts")
            .writeTo(f"{CATALOG}.db.{t}")
            .overwritePartitions()
        ),
        "insert_overwrite_dynamic": lambda t: session.sql(
            f"INSERT OVERWRITE {CATALOG}.db.{t} SELECT 9, {six}"
        ).collect(),
        "delete_day": lambda t: session.sql(
            f"DELETE FROM {CATALOG}.db.{t} WHERE ts >= TIMESTAMP'1969-12-30 00:00:00' "
            "AND ts < TIMESTAMP'1969-12-31 00:00:00'"
        ).collect(),
        "delete_from_next_midnight": lambda t: session.sql(
            f"DELETE FROM {CATALOG}.db.{t} WHERE ts >= TIMESTAMP'1969-12-31 00:00:00'"
        ).collect(),
    }
    session.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    try:
        for name, action in actions.items():
            table = f"dml_{name}"
            session.sql(create_sql(table, "ts")).collect()
            session.sql(
                f"INSERT INTO {CATALOG}.db.{table} VALUES {values_sql('ts', DML_ROWS)}"
            ).collect()
            out[f"dml.{name}"] = attempt(
                lambda t=table, a=action: (
                    a(t),
                    rows_of(session, f"SELECT id, CAST(ts AS STRING) FROM {CATALOG}.db.{t}"),
                )[1]
            )
    finally:
        session.conf.set("spark.sql.sources.partitionOverwriteMode", "static")
    return out


def decimal_cells(session: Any, sources: dict[str, Path]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    shapes = {
        "none": "'write.metadata.metrics.default' = 'none'",
        "counts": "'write.metadata.metrics.default' = 'counts'",
        "column_none": "'write.metadata.metrics.column.d' = 'none'",
    }
    for key, ((precision, scale), _) in DECIMAL_SOURCES.items():
        session.read.parquet(str(sources[key])).createOrReplaceTempView(f"src_{key}")
        for shape, props in shapes.items():
            table = f"dec_{key}_{shape}"
            session.sql(
                f"CREATE TABLE {CATALOG}.db.{table} (id INT, d DECIMAL({precision},{scale})) "
                f"USING iceberg TBLPROPERTIES ('format-version' = '2', {props})"
            ).collect()
            out[f"decimal.{key}.{shape}"] = attempt(
                lambda t=table, k=key: (
                    session.sql(
                        f"INSERT INTO {CATALOG}.db.{t} SELECT id, d FROM src_{k}"
                    ).collect(),
                    rows_of(session, f"SELECT count(*) FROM {CATALOG}.db.{t}"),
                    rows_of(session, f"SELECT id FROM {CATALOG}.db.{t} WHERE id <> 1"),
                )[1:]
            )
    ints = ", ".join(f"c{i} INT" for i in range(2, 101))
    session.sql(
        f"CREATE TABLE {CATALOG}.db.dec_wide (id INT, {ints}, d DECIMAL(38,0)) "
        "USING iceberg TBLPROPERTIES ('format-version' = '2')"
    ).collect()
    zeros = ", ".join("0" for _ in range(2, 101))
    out["decimal.38_0.column_101"] = attempt(
        lambda: (
            session.sql(
                f"INSERT INTO {CATALOG}.db.dec_wide SELECT id, {zeros}, d FROM src_38_0"
            ).collect(),
            rows_of(session, f"SELECT count(*) FROM {CATALOG}.db.dec_wide"),
        )[1]
    )
    maxima = {
        "38_0": ("DECIMAL(38,0)", "99999999999999999999999999999999999999"),
        "38_38": ("DECIMAL(38,38)", "0.99999999999999999999999999999999999999"),
        "19_4": ("DECIMAL(19,4)", "999999999999999.9999"),
        "10_2": ("DECIMAL(10,2)", "99999999.99"),
    }
    for key, (decimal_type, text) in maxima.items():
        table = f"dec_max_{key}"
        session.sql(
            f"CREATE TABLE {CATALOG}.db.{table} (id INT, d {decimal_type}) USING iceberg "
            "TBLPROPERTIES ('format-version' = '2', 'write.metadata.metrics.default' = 'none')"
        ).collect()
        out[f"decimal_max.{key}"] = attempt(
            lambda t=table, dtype=decimal_type, v=text: (
                session.sql(
                    f"INSERT INTO {CATALOG}.db.{t} VALUES (1, CAST('{v}' AS {dtype})), "
                    f"(2, CAST('-{v}' AS {dtype}))"
                ).collect(),
                rows_of(session, f"SELECT id, CAST(d AS STRING) FROM {CATALOG}.db.{t}"),
            )[1]
        )
    return out
