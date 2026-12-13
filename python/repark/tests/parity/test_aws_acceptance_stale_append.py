from __future__ import annotations

import json
import os
import re
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any, NamedTuple

import pytest
from _acceptance import (
    ACCEPTANCE_NAMESPACE,
    GLUE_WAREHOUSE,
    S3TABLES_CATALOG,
    SILVER_CATALOG,
    assert_glue_scratch_namespace_location,
    assert_real_buckets_configured,
    glue_catalog_config,
    mask_account_ids,
    run_table_prefix,
    s3tables_catalog_config,
    s3tables_spark_catalog_config,
)
from _flat_matrix_cells import record_line
from _oracle_pins import ICEBERG_SPARK_RUNTIME_GAV
from test_aws_acceptance_cross_read import _spark_session_for_catalog

from repark import ReparkSession

LOCAL_ENV = "REPARK_STALE_APPEND_LOCAL"
LOCAL = os.environ.get(LOCAL_ENV) == "1"
LIVE_AWS = os.environ.get("REPARK_AWS_ACCEPTANCE") == "1"
LOCAL_CATALOG = "stale_local"
KINDS: tuple[str, ...] = ("local",) if LOCAL else ("glue", "s3tables")
ENGINES = ("repark", "spark")
RECORDS_NAME = "stale_append.jsonl"
SUMMARY_NAME = "stale_append.md"
COLUMNS = "id BIGINT, data STRING, cat STRING"
SCHEMA = "id bigint, data string, cat string"
MERGE_ON_READ = (
    "'write.delete.mode'='merge-on-read', 'write.update.mode'='merge-on-read', "
    "'write.merge.mode'='merge-on-read'"
)
SEED: tuple[tuple[int, str, str], ...] = (
    (1, "a", "x"),
    (2, "b", "x"),
    (3, "c", "x"),
    (4, "d", "y"),
    (5, "e", "y"),
    (6, "f", "y"),
)
HISTORY: tuple[str, ...] = (
    "INSERT INTO {table} VALUES {seed}",
    "DELETE FROM {table} WHERE id IN (2, 5)",
    "UPDATE {table} SET data = 'u' WHERE id = 3",
)
FOREIGN_DELETE = "DELETE FROM {table} WHERE id = 4"
APPENDED: tuple[tuple[int, str, str], ...] = ((2, "n2", "x"), (7, "n7", "y"), (8, "n8", "x"))
COMMITTED = "COMMITTED"
REFUSED = "REFUSED"
NOT_RUN = "NOT_RUN"
OUTCOMES = frozenset({COMMITTED, REFUSED, NOT_RUN})
HEAD_CHARS = 300
TABLE_HEAD_CHARS = 120
PY4J_PREAMBLE = "An error occurred while calling"
BUCKET_URI = re.compile(r"\b(s3a?)://[^/\s'\"]+")
TABLE_BUCKET_ARN_TEXT = re.compile(r"arn:aws[a-z-]*:s3tables:[^\s'\"]+")

pytestmark = pytest.mark.skipif(
    not (LIVE_AWS or LOCAL),
    reason=(
        "real-AWS stale-append measurement: set REPARK_AWS_ACCEPTANCE=1 to run on Glue and "
        f"S3 Tables, or {LOCAL_ENV}=1 for the local hadoop catalog"
    ),
)


class Cell(NamedTuple):
    name: str
    version: int
    door: str
    partitioned: bool


CELLS: tuple[Cell, ...] = (
    Cell("5-v2-sql", 2, "sql", False),
    Cell("5-v2-df", 2, "df", False),
    Cell("5-v3-sql", 3, "sql", False),
    Cell("5-v3-df", 3, "df", True),
)


class Target(NamedTuple):
    kind: str
    catalog: str
    repark_config: dict[str, str]
    spark_config: dict[str, str]
    warehouse: Path | None


class SparkSides(NamedTuple):
    maker: Any
    deleter: Any
    control: Any


def hadoop_config(catalog: str, warehouse: Path) -> dict[str, str]:
    prefix = f"spark.sql.catalog.{catalog}"
    return {
        prefix: "org.apache.iceberg.spark.SparkCatalog",
        f"{prefix}.type": "hadoop",
        f"{prefix}.warehouse": str(warehouse),
    }


def values_sql(rows: tuple[tuple[int, str, str], ...]) -> str:
    return ", ".join(f"({key}, '{data}', '{cat}')" for key, data, cat in rows)


def create_sql(table: str, cell: Cell) -> str:
    partition = " PARTITIONED BY (cat)" if cell.partitioned else ""
    return (
        f"CREATE TABLE {table} ({COLUMNS}) USING iceberg{partition} "
        f"TBLPROPERTIES ('format-version'='{cell.version}', {MERGE_ON_READ})"
    )


def history_sql(table: str, cell: Cell) -> list[str]:
    seed = values_sql(SEED)
    return [create_sql(table, cell), *(text.format(table=table, seed=seed) for text in HISTORY)]


def append_statement(table: str, cell: Cell) -> str:
    if cell.door == "sql":
        return f"INSERT INTO {table} VALUES {values_sql(APPENDED)}"
    return f"createDataFrame(<the same three rows>, '{SCHEMA}').writeTo('{table}').append()"


def table_names(target: Target, cell: Cell, engine: str) -> tuple[str, str]:
    short = f"{run_table_prefix()}{target.kind}_{cell.name.replace('-', '_')}_{engine[0]}"
    return f"{target.catalog}.{ACCEPTANCE_NAMESPACE}.{short}", short


def masked(text: str) -> str:
    text = TABLE_BUCKET_ARN_TEXT.sub("<table-bucket-arn>", text)
    return mask_account_ids(BUCKET_URI.sub(r"\1://<bucket>", text))


def error_head(failure: BaseException) -> str:
    lines = [line.strip() for line in masked(str(failure)).splitlines()]
    useful = [
        line.removeprefix(": ").strip()
        for line in lines
        if line and not line.startswith(PY4J_PREAMBLE)
    ]
    return (useful[0] if useful else "")[:HEAD_CHARS]


def error_condition(failure: BaseException) -> str | None:
    for name in ("getCondition", "getErrorClass"):
        method = getattr(failure, name, None)
        if not callable(method):
            continue
        try:
            value = method()
        except Exception:
            continue
        if value:
            return str(value)
    return None


def failure_fields(failure: BaseException) -> dict[str, Any]:
    return {
        "error_class": type(failure).__name__,
        "error_condition": error_condition(failure),
        "error_head": error_head(failure),
    }


def probe(read: Callable[[], Any]) -> dict[str, Any]:
    try:
        return {"value": read(), "error": None}
    except Exception as failure:
        return {"value": None, "error": error_head(failure)}


def read_rows(session: Any, table: str) -> list[list[Any]]:
    rows = session.sql(f"SELECT id, data, cat FROM {table} ORDER BY id, data, cat").collect()
    return [[int(row[0]), row[1], row[2]] for row in rows]


def read_count(session: Any, table: str) -> int:
    return int(session.sql(f"SELECT count(*) FROM {table}").collect()[0][0])


def read_format_version(session: Any, table: str) -> str | None:
    rows = session.sql(f"SHOW TBLPROPERTIES {table}").collect()
    return next((str(row[1]) for row in rows if row[0] == "format-version"), None)


def session_read(session: Any, table: str) -> dict[str, Any]:
    return {
        "rows": probe(lambda: read_rows(session, table)),
        "count": probe(lambda: read_count(session, table)),
    }


def observe(reader: Any, table: str) -> dict[str, Any]:
    refreshed = probe(lambda: reader.catalog.refreshTable(table))
    return {
        "refresh_error": refreshed["error"],
        "rows": probe(lambda: read_rows(reader, table)),
        "count": probe(lambda: read_count(reader, table)),
        "snapshots": probe(lambda: read_count(reader, f"{table}.snapshots")),
        "metadata_files": probe(lambda: read_count(reader, f"{table}.metadata_log_entries")),
    }


def make_history(maker: Any, table: str, cell: Cell) -> dict[str, Any]:
    for statement in history_sql(table, cell):
        try:
            maker.sql(statement).collect()
        except Exception as failure:
            return {
                "ok": False,
                "failed_statement": statement,
                **failure_fields(failure),
                "format_version": probe(lambda: read_format_version(maker, table)),
            }
    return {"ok": True, "format_version": probe(lambda: read_format_version(maker, table))}


def newest_metadata(directory: Path) -> Path:
    files = list(directory.glob("v*.metadata.json"))
    return max(files, key=lambda path: int(path.name.split(".")[0][1:]))


def register_local(repark: ReparkSession, target: Target, short: str) -> str:
    assert target.warehouse is not None
    metadata = newest_metadata(target.warehouse / ACCEPTANCE_NAMESPACE / short / "metadata")
    repark.sql(
        f"CALL {target.catalog}.system.register_table("
        f"table => '{ACCEPTANCE_NAMESPACE}.{short}', metadata_file => '{metadata}')"
    ).collect()
    return metadata.name


def commit_step(run: Callable[[], Any]) -> dict[str, Any]:
    started = time.monotonic()
    try:
        run()
    except Exception as failure:
        outcome: dict[str, Any] = {"outcome": REFUSED, **failure_fields(failure)}
    else:
        outcome = {
            "outcome": COMMITTED,
            "error_class": None,
            "error_condition": None,
            "error_head": None,
        }
    return {**outcome, "seconds": round(time.monotonic() - started, 1)}


def append_rows(session: Any, table: str, cell: Cell) -> None:
    if cell.door == "sql":
        session.sql(f"INSERT INTO {table} VALUES {values_sql(APPENDED)}").collect()
        return
    session.createDataFrame(list(APPENDED), SCHEMA).writeTo(table).append()


def not_run(reason: str) -> dict[str, Any]:
    return {
        "outcome": NOT_RUN,
        "error_class": None,
        "error_condition": None,
        "error_head": reason,
        "seconds": None,
    }


def run_engine(
    engine: str, session: Any, sides: SparkSides, target: Target, cell: Cell
) -> dict[str, Any]:
    table, short = table_names(target, cell, engine)
    record: dict[str, Any] = {"table": short, "setup": make_history(sides.maker, table, cell)}
    if not record["setup"]["ok"]:
        record["foreign_delete"] = not_run("the history did not commit")
        record["append"] = not_run("the history did not commit")
        record["after"] = observe(sides.maker, table)
        return record
    if engine == "repark" and target.kind == "local":
        record["registered"] = probe(lambda: register_local(session, target, short))
    record["load"] = session_read(session, table)
    loaded = time.monotonic()
    record["foreign_delete"] = commit_step(
        lambda: sides.deleter.sql(FOREIGN_DELETE.format(table=table)).collect()
    )
    record["load_to_append_seconds"] = round(time.monotonic() - loaded, 1)
    record["append"] = commit_step(lambda: append_rows(session, table, cell))
    record["same_session_after"] = session_read(session, table)
    record["after"] = observe(sides.maker, table)
    return record


def run_cell(
    target: Target, cell: Cell, repark: ReparkSession, sides: SparkSides
) -> dict[str, Any]:
    table = f"{target.catalog}.{ACCEPTANCE_NAMESPACE}.<table>"
    fields: dict[str, Any] = {
        "leg": "stale-append",
        "catalog": target.kind,
        "cell": cell.name,
        "format_version": cell.version,
        "door": cell.door,
        "partitioned": cell.partitioned,
        "foreign_delete_statement": FOREIGN_DELETE.format(table=table),
        "append_statement": append_statement(table, cell),
    }
    try:
        fields["repark"] = run_engine("repark", repark, sides, target, cell)
        fields["spark"] = run_engine("spark", sides.control, sides, target, cell)
    except Exception as failure:
        fields["cell_error"] = f"{type(failure).__name__}: {error_head(failure)}"
    return fields


def read_records(path: Path) -> list[dict[str, Any]]:
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line]


def write_record(path: Path, fields: dict[str, Any]) -> None:
    with path.open("a", encoding="utf-8") as handle:
        handle.write(f"{record_line(**fields)}\n")
    path.with_name(SUMMARY_NAME).write_text(summary_markdown(read_records(path)), encoding="utf-8")


def cell_text(value: Any) -> str:
    text = "" if value is None else str(value)
    return text.replace("|", "\\|").replace("\n", " ")[:TABLE_HEAD_CHARS]


def rows_text(observed: dict[str, Any]) -> str:
    if observed.get("error"):
        return f"error: {observed['error']}"
    return " ".join(f"{row[0]}:{row[1]}" for row in observed.get("value") or [])


def probe_text(observed: dict[str, Any] | None) -> str:
    if not observed:
        return ""
    if observed.get("error"):
        return "error"
    return str(observed.get("value"))


def summary_row(record: dict[str, Any], engine: str) -> str:
    arm = record.get(engine) or {}
    append = arm.get("append") or {}
    delete = arm.get("foreign_delete") or {}
    after = arm.get("after") or {}
    detail = append.get("error_condition") or append.get("error_class") or ""
    head = append.get("error_head") or record.get("cell_error") or ""
    columns = (
        record.get("catalog"),
        record.get("cell"),
        engine,
        delete.get("outcome"),
        append.get("outcome"),
        f"{detail} {head}".strip(),
        rows_text(after.get("rows") or {}),
        probe_text(after.get("count")),
        probe_text(after.get("snapshots")),
        probe_text(after.get("metadata_files")),
    )
    return f"| {' | '.join(cell_text(column) for column in columns)} |"


def summary_markdown(records: list[dict[str, Any]]) -> str:
    lines = [
        "## stale-session append (STALE-HADOOP-APPEND-NO-REBASE-1)",
        "",
        "| catalog | cell | engine | foreign delete | append | error | rows after | count "
        "| snapshots | metadata files |",
        "|---|---|---|---|---|---|---|---|---|---|",
    ]
    lines.extend(summary_row(record, engine) for record in records for engine in ENGINES)
    return "".join(f"{line}\n" for line in lines)


def make_target(kind: str, warehouse: Path | None) -> Target:
    if kind == "local":
        assert warehouse is not None
        config = hadoop_config(LOCAL_CATALOG, warehouse)
        return Target(kind, LOCAL_CATALOG, config, config, warehouse)
    if kind == "glue":
        config = glue_catalog_config(SILVER_CATALOG, GLUE_WAREHOUSE)
        return Target(kind, SILVER_CATALOG, config, config, None)
    arn = os.environ.get("TABLE_BUCKET_ARN")
    if not arn:
        pytest.skip("S3 Tables stale-append cells need TABLE_BUCKET_ARN; absent, so skipped")
    return Target(
        kind,
        S3TABLES_CATALOG,
        s3tables_catalog_config(S3TABLES_CATALOG, arn),
        s3tables_spark_catalog_config(S3TABLES_CATALOG, arn),
        None,
    )


def local_spark(config: dict[str, str]) -> Any:
    from pyspark.sql import SparkSession

    jar = os.environ.get("SPARK_ICEBERG_JAR")
    builder = SparkSession.builder.master("local[2]").appName("stale-append-local-spark")
    builder = builder.config("spark.ui.enabled", "false")
    builder = builder.config("spark.sql.shuffle.partitions", "2")
    builder = builder.config(
        "spark.sql.extensions",
        "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
    )
    if jar:
        builder = builder.config("spark.jars", jar)
    else:
        builder = builder.config("spark.jars.packages", ICEBERG_SPARK_RUNTIME_GAV)
    for key, value in config.items():
        builder = builder.config(key, value)
    session = builder.getOrCreate()
    session.sparkContext.setLogLevel("ERROR")
    return session


def spark_sides(spark: Any, config: dict[str, str]) -> SparkSides:
    sessions = (spark, spark.newSession(), spark.newSession())
    for session in sessions:
        for key, value in config.items():
            session.conf.set(key, value)
    return SparkSides(*sessions)


def repark_session(target: Target) -> ReparkSession:
    builder = ReparkSession.builder.appName(f"stale-append-{target.kind}")
    for key, value in target.repark_config.items():
        builder = builder.config(key, value)
    session = builder.getOrCreate()
    if target.kind == "glue":
        assert_glue_scratch_namespace_location(session, GLUE_WAREHOUSE)
    if target.kind == "local":
        session.sql(
            f"CREATE NAMESPACE IF NOT EXISTS {target.catalog}.{ACCEPTANCE_NAMESPACE}"
        ).collect()
    return session


@pytest.fixture(scope="module")
def warehouse(tmp_path_factory: pytest.TempPathFactory) -> Path | None:
    return tmp_path_factory.mktemp("warehouse") if LOCAL else None


@pytest.fixture(scope="module")
def spark(warehouse: Path | None) -> Any:
    pytest.importorskip("pyspark")
    if LOCAL:
        assert warehouse is not None
        return local_spark(hadoop_config(LOCAL_CATALOG, warehouse))
    assert_real_buckets_configured()
    config = glue_catalog_config(SILVER_CATALOG, GLUE_WAREHOUSE)
    arn = os.environ.get("TABLE_BUCKET_ARN")
    if arn:
        config = {**config, **s3tables_spark_catalog_config(S3TABLES_CATALOG, arn)}
    return _spark_session_for_catalog(config, "stale-append-spark")


@pytest.fixture(scope="module")
def records_path(tmp_path_factory: pytest.TempPathFactory) -> Path:
    return tmp_path_factory.getbasetemp() / RECORDS_NAME


@pytest.mark.timeout(3600)
@pytest.mark.parametrize("kind", KINDS)
def test_stale_append_cells(
    kind: str, spark: Any, warehouse: Path | None, records_path: Path
) -> None:
    target = make_target(kind, warehouse)
    sides = spark_sides(spark, target.spark_config)
    if kind == "local":
        sides.maker.sql(f"CREATE NAMESPACE IF NOT EXISTS {target.catalog}.{ACCEPTANCE_NAMESPACE}")
    repark = repark_session(target)
    try:
        for cell in CELLS:
            write_record(records_path, run_cell(target, cell, repark, sides))
    finally:
        repark.stop()
    recorded = [record for record in read_records(records_path) if record["catalog"] == kind]
    print(summary_markdown(recorded))
    assert [record["cell"] for record in recorded] == [cell.name for cell in CELLS]
    for record in recorded:
        for engine in ENGINES:
            outcome = (record.get(engine) or {}).get("append", {}).get("outcome")
            assert outcome in OUTCOMES, (record["cell"], engine, record.get("cell_error"))
