from __future__ import annotations

import ast
import inspect
import json
import os
import re
import sys
import time
from collections.abc import Callable
from functools import partial
from pathlib import Path
from types import SimpleNamespace
from typing import Any, NamedTuple, NoReturn

import pytest
from _acceptance import (
    ACCEPTANCE_NAMESPACE,
    GLUE_WAREHOUSE,
    LEG_ENV,
    RUN_ATTEMPT_ENV,
    RUN_ID_ENV,
    S3TABLES_CATALOG,
    SILVER_CATALOG,
    acceptance_namespace_location,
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
CATALOG_KINDS: tuple[str, ...] = ("local", "glue", "s3tables")
KINDS: tuple[str, ...] = CATALOG_KINDS[:1] if LOCAL else CATALOG_KINDS[1:]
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
RAN = "RAN"
OUTCOMES = frozenset({COMMITTED, REFUSED, NOT_RUN})
NOT_PERMITTED = "not permitted"
METADATA_LOCATION_ACTION = "s3tables:GetTableMetadataLocation"
DENIAL_WORDS = ("not authorized", "AccessDenied", "Forbidden")
VISIBILITY = "0-visibility"
VISIBILITY_ROW: tuple[tuple[int, str, str], ...] = ((1, "a", "x"),)
VISIBILITY_READS = ("same_session", "same_session_after_refresh", "new_session")
HEAD_CHARS = 300
TABLE_HEAD_CHARS = 120
PY4J_PREAMBLE = "An error occurred while calling"
MASKS: tuple[tuple[re.Pattern[str], str], ...] = (
    (
        re.compile(r"arn(?::|%3A)aws[a-z-]*(?::|%3A)([a-z0-9-]+)(?::|%3A)[^\s'\"]*", re.IGNORECASE),
        r"<\1-arn>",
    ),
    (re.compile(r"assumed-role/[^\s'\"]+"), "assumed-role/<role>"),
    (re.compile(r"\bAROA[A-Z0-9]{12,}(?::[^\s'\"]+)?"), "<role-id>"),
    (
        re.compile(
            r"(?<![\w.-])[a-z0-9][a-z0-9.-]*(\.s3(?:express)?[.-](?:[a-z0-9-]+\.)*amazonaws\.com)"
        ),
        r"<bucket>\1",
    ),
    (re.compile(r"(\bbucket(?:[_-]?name)?\s*=\s*)[^\s&'\",;)]+", re.IGNORECASE), r"\1<bucket>"),
    (
        re.compile(
            r"(\\?[\"']bucket(?:[_-]?name)?\\?[\"']\s*:\s*\\?[\"'])[^\"'\\]*", re.IGNORECASE
        ),
        r"\1<bucket>",
    ),
    (
        re.compile(r"(?<![\w.-])(s3[.-](?:[a-z0-9-]+\.)*amazonaws\.com)/[^/\s'\"]+"),
        r"\1/<bucket>",
    ),
    (re.compile(r"\b(s3a?)://[^/\s'\"]+"), r"\1://<bucket>"),
    (re.compile(r"(\(Bucket:\s*)[^)\s'\"]+"), r"\1<bucket>"),
)

MEASURES = pytest.mark.skipif(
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
    for pattern, replacement in MASKS:
        text = pattern.sub(replacement, text)
    return mask_account_ids(text)


def masked_record(value: Any) -> Any:
    if isinstance(value, str):
        return masked(value)
    if isinstance(value, dict):
        return {key: masked_record(item) for key, item in value.items()}
    if isinstance(value, list | tuple):
        return [masked_record(item) for item in value]
    return value


def lacks_metadata_location(failure: BaseException) -> bool:
    text = str(failure)
    return METADATA_LOCATION_ACTION in text and any(word in text for word in DENIAL_WORDS)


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
        if lacks_metadata_location(failure):
            return {
                "value": None,
                "error": None,
                "outcome": NOT_PERMITTED,
                "needs": METADATA_LOCATION_ACTION,
            }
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


def commit_step(run: Callable[[], Any], success: str = COMMITTED) -> dict[str, Any]:
    started = time.monotonic()
    try:
        run()
    except Exception as failure:
        outcome: dict[str, Any] = {"outcome": REFUSED, **failure_fields(failure)}
    else:
        outcome = {
            "outcome": success,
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


def skipped(sides: SparkSides, table: str, reason: str) -> dict[str, Any]:
    return {
        "foreign_delete": not_run(reason),
        "append": not_run(reason),
        "after": observe(sides.maker, table),
    }


def run_engine(
    engine: str,
    open_reader: Callable[[], Any],
    sides: SparkSides,
    target: Target,
    cell: Cell,
) -> dict[str, Any]:
    table, short = table_names(target, cell, engine)
    record: dict[str, Any] = {"table": short, "setup": make_history(sides.maker, table, cell)}
    if not record["setup"]["ok"]:
        return {**record, **skipped(sides, table, "the history did not commit")}
    try:
        session = open_reader()
    except Exception as failure:
        record["open_error"] = failure_fields(failure)
        return {**record, **skipped(sides, table, "the session did not open")}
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


def open_session(target: Target, opened: list[ReparkSession]) -> ReparkSession:
    session = repark_session(target)
    opened.append(session)
    return session


def run_cell(target: Target, cell: Cell, sides: SparkSides) -> dict[str, Any]:
    table = f"{target.catalog}.{ACCEPTANCE_NAMESPACE}.<table>"
    fields: dict[str, Any] = {
        "leg": "stale-append",
        "catalog": target.kind,
        "cell": cell.name,
        "format_version": cell.version,
        "door": cell.door,
        "partitioned": cell.partitioned,
        "repark_session": "fresh, opened after the history, stopped at the cell's end",
        "foreign_delete_statement": FOREIGN_DELETE.format(table=table),
        "append_statement": append_statement(table, cell),
    }
    opened: list[ReparkSession] = []
    try:
        fields["repark"] = run_engine(
            "repark", lambda: open_session(target, opened), sides, target, cell
        )
        fields["spark"] = run_engine("spark", lambda: sides.control, sides, target, cell)
    except Exception as failure:
        fields["cell_error"] = f"{type(failure).__name__}: {error_head(failure)}"
    finally:
        for session in opened:
            session.stop()
    return fields


def visibility_table(target: Target) -> tuple[str, str]:
    short = f"{run_table_prefix()}{target.kind}_0_visibility"
    return f"{target.catalog}.{ACCEPTANCE_NAMESPACE}.{short}", short


def visibility_statements(table: str) -> tuple[str, str]:
    return (
        f"CREATE TABLE {table} ({COLUMNS}) USING iceberg TBLPROPERTIES ('format-version'='2')",
        f"INSERT INTO {table} VALUES {values_sql(VISIBILITY_ROW)}",
    )


def visibility_reads(first: ReparkSession, sides: SparkSides, table: str) -> dict[str, Any]:
    create, insert = visibility_statements(table)
    return {
        "create": commit_step(lambda: sides.maker.sql(create).collect()),
        "insert": commit_step(lambda: sides.maker.sql(insert).collect()),
        "spark_read": session_read(sides.maker, table),
        "same_session": session_read(first, table),
        "refresh": commit_step(lambda: first.sql(f"REFRESH TABLE {table}").collect(), RAN),
        "same_session_after_refresh": session_read(first, table),
    }


def fresh_session_read(target: Target, table: str) -> dict[str, Any]:
    session = repark_session(target)
    try:
        return session_read(session, table)
    finally:
        session.stop()


def run_visibility(target: Target, sides: SparkSides) -> dict[str, Any]:
    table, short = visibility_table(target)
    create, insert = visibility_statements(f"{target.catalog}.{ACCEPTANCE_NAMESPACE}.<table>")
    fields: dict[str, Any] = {
        "leg": "stale-append",
        "catalog": target.kind,
        "cell": VISIBILITY,
        "table": short,
        "repark_session": "opened before Spark creates the table; the new session after it stops",
        "create_statement": create,
        "insert_statement": insert,
    }
    first: ReparkSession | None = None
    try:
        first = repark_session(target)
        fields.update(visibility_reads(first, sides, table))
        first.stop()
        fields["new_session"] = fresh_session_read(target, table)
    except Exception as failure:
        fields["cell_error"] = f"{type(failure).__name__}: {error_head(failure)}"
    finally:
        if first is not None:
            first.stop()
    return fields


def read_records(path: Path) -> list[dict[str, Any]]:
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line]


def write_record(path: Path, fields: dict[str, Any]) -> None:
    with path.open("a", encoding="utf-8") as handle:
        handle.write(f"{record_line(**masked_record(fields))}\n")
    path.with_name(SUMMARY_NAME).write_text(summary_markdown(read_records(path)), encoding="utf-8")


def cell_text(value: Any) -> str:
    text = "" if value is None else str(value)
    return text.replace("|", "\\|").replace("\n", " ")[:TABLE_HEAD_CHARS]


def rows_text(observed: dict[str, Any]) -> str:
    if observed.get("outcome") == NOT_PERMITTED:
        return NOT_PERMITTED
    if observed.get("error"):
        return f"error: {observed['error']}"
    return " ".join(f"{row[0]}:{row[1]}" for row in observed.get("value") or [])


def probe_text(observed: dict[str, Any] | None) -> str:
    if not observed:
        return ""
    if observed.get("outcome") == NOT_PERMITTED:
        return NOT_PERMITTED
    if observed.get("error"):
        return "error"
    return str(observed.get("value"))


def step_text(step: dict[str, Any] | None) -> str:
    step = step or {}
    return f"{step.get('outcome') or ''} {step.get('error_head') or ''}".strip()


def read_text(observed: dict[str, Any] | None) -> str:
    return rows_text((observed or {}).get("rows") or {})


def visibility_row(record: dict[str, Any]) -> str:
    columns = (
        record.get("catalog"),
        step_text(record.get("create")),
        step_text(record.get("insert")),
        read_text(record.get("spark_read")),
        read_text(record.get("same_session")),
        step_text(record.get("refresh")),
        read_text(record.get("same_session_after_refresh")),
        read_text(record.get("new_session")),
        record.get("cell_error"),
    )
    return f"| {' | '.join(cell_text(column) for column in columns)} |"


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
    cells = [record for record in records if record.get("cell") != VISIBILITY]
    lines.extend(summary_row(record, engine) for record in cells for engine in ENGINES)
    lines.extend(
        [
            "",
            "## RePark reads a table Spark created after the session opened",
            "",
            "| catalog | create | insert | Spark read | same session | REFRESH TABLE "
            "| after refresh | new session | cell error |",
            "|---|---|---|---|---|---|---|---|---|",
        ]
    )
    lines.extend(visibility_row(record) for record in records if record.get("cell") == VISIBILITY)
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
    if target.kind != "local":
        return session
    try:
        session.sql(
            f"CREATE NAMESPACE IF NOT EXISTS {target.catalog}.{ACCEPTANCE_NAMESPACE}"
        ).collect()
    except Exception:
        session.stop()
        raise
    return session


def check_glue_namespace(target: Target) -> None:
    session = repark_session(target)
    try:
        assert_glue_scratch_namespace_location(session, GLUE_WAREHOUSE)
    finally:
        session.stop()


def run_catalog(target: Target, sides: SparkSides, records_path: Path) -> list[dict[str, Any]]:
    if target.kind == "local":
        sides.maker.sql(f"CREATE NAMESPACE IF NOT EXISTS {target.catalog}.{ACCEPTANCE_NAMESPACE}")
    if target.kind == "glue":
        check_glue_namespace(target)
    runs = [partial(run_visibility, target, sides)]
    runs.extend(partial(run_cell, target, cell, sides) for cell in CELLS)
    written: list[dict[str, Any]] = []
    for run in runs:
        written.append(run())
        write_record(records_path, written[-1])
    return written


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


@MEASURES
@pytest.mark.timeout(3600)
@pytest.mark.parametrize("kind", KINDS)
def test_stale_append_cells(
    kind: str, spark: Any, warehouse: Path | None, records_path: Path
) -> None:
    target = make_target(kind, warehouse)
    run_catalog(target, spark_sides(spark, target.spark_config), records_path)
    recorded = [record for record in read_records(records_path) if record["catalog"] == kind]
    print(summary_markdown(recorded))
    assert [record["cell"] for record in recorded] == [VISIBILITY, *(cell.name for cell in CELLS)]
    visibility, *cells = recorded
    for key in VISIBILITY_READS:
        assert key in visibility, (key, visibility.get("cell_error"))
    for record in cells:
        for engine in ENGINES:
            outcome = (record.get(engine) or {}).get("append", {}).get("outcome")
            assert outcome in OUTCOMES, (record["cell"], engine, record.get("cell_error"))


MASK_ACCOUNT = "123456789012"
MASK_ROLE = "stale-role-name"
MASK_ROLE_SESSION = "stale-flat-matrix"
MASK_ROLE_ID = "AROAEXAMPLEROLEID0001"
MASK_BUCKET = "stale-bucket-name"
MASK_FORMS: tuple[str, ...] = (
    f"Forbidden: User: arn:aws:sts::{MASK_ACCOUNT}:assumed-role/{MASK_ROLE}/{MASK_ROLE_SESSION} "
    f"is not authorized to perform: {METADATA_LOCATION_ACTION} on resource: "
    f"arn:aws:s3tables:us-east-1:{MASK_ACCOUNT}:bucket/{MASK_BUCKET} because no identity-based "
    "policy allows the s3tables action",
    f"Cannot assume arn:aws:iam::{MASK_ACCOUNT}:role/{MASK_ROLE}",
    f"AccessDeniedException: arn:aws:glue:us-east-1:{MASK_ACCOUNT}:table/scratch/t1 is denied",
    f"arn:aws-us-gov:glue:us-gov-west-1:{MASK_ACCOUNT}:database/scratch",
    f"the caller assumed-role/{MASK_ROLE}/{MASK_ROLE_SESSION} was refused",
    f"userId '{MASK_ROLE_ID}:{MASK_ROLE_SESSION}' was refused",
    f"Unable to execute HTTP request: {MASK_BUCKET}.s3.us-east-1.amazonaws.com",
    f"GET https://{MASK_BUCKET}.s3.amazonaws.com/silver/v1.metadata.json failed",
    f"PUT https://{MASK_BUCKET}.data.s3-us-west-2.amazonaws.com/key failed",
    f"GET https://s3.us-east-1.amazonaws.com/{MASK_BUCKET}/silver/key failed",
    f"Access Denied (Service: S3, Status Code: 403, Request ID: R1) (Bucket: {MASK_BUCKET})",
    f"s3://{MASK_BUCKET}/silver/t and s3a://{MASK_BUCKET}/silver/t",
    f"account {MASK_ACCOUNT} owns the catalog",
    "GET https://s3tables.us-east-1.amazonaws.com/iceberg/v1/arn%3Aaws%3As3tables%3Aus-east-1"
    f"%3A{MASK_ACCOUNT}%3Abucket%2F{MASK_BUCKET}/namespaces failed",
    f"GET /iceberg/v1/arn%3aaws%3as3tables%3aus-east-1%3a{MASK_ACCOUNT}%3abucket%2f{MASK_BUCKET}",
    f"PUT https://{MASK_BUCKET}--use1-az4--x-s3.s3express-use1-az4.us-east-1.amazonaws.com/k",
    f"NoSuchBucket: The specified bucket does not exist BucketName={MASK_BUCKET}",
    f'response {{"bucket": "{MASK_BUCKET}", "key": "silver/t"}}',
    f'response {{\\"bucketName\\":\\"{MASK_BUCKET}\\"}}',
)
MASKED_NAMES = (
    MASK_ACCOUNT,
    MASK_ROLE,
    MASK_ROLE_SESSION,
    MASK_ROLE_ID,
    MASK_BUCKET,
    "arn:",
    "arn%3",
)
MASK_TABLE_BUCKET_ARN = f"arn:aws:s3tables:us-east-1:{MASK_ACCOUNT}:bucket/{MASK_BUCKET}"
OTHER_FAILURES: tuple[tuple[str, str], ...] = (
    (
        "glue:GetTable",
        f"AccessDeniedException: User: arn:aws:sts::{MASK_ACCOUNT}:assumed-role/{MASK_ROLE}/"
        f"{MASK_ROLE_SESSION} is not authorized to perform: glue:GetTable on resource: "
        f"arn:aws:glue:us-east-1:{MASK_ACCOUNT}:table/scratch/t1",
    ),
    (
        "s3tables:GetTable",
        f"Forbidden: User: arn:aws:sts::{MASK_ACCOUNT}:assumed-role/{MASK_ROLE}/"
        f"{MASK_ROLE_SESSION} is not authorized to perform: s3tables:GetTable on resource: "
        f"{MASK_TABLE_BUCKET_ARN}/table/t1",
    ),
    (
        METADATA_LOCATION_ACTION,
        f"ThrottlingException: Rate exceeded calling {METADATA_LOCATION_ACTION} on "
        f"{MASK_TABLE_BUCKET_ARN}/table/t1",
    ),
)


STATEMENT_WORDS = frozenset(
    {
        *re.findall(r"\w+", COLUMNS.lower()),
        *("call", "count", "create", "delete", "exists", "from", "iceberg", "if", "in", "insert"),
        *("into", "metadata_file", "namespace", "not", "order", "by", "partitioned", "refresh"),
        *("select", "set", "show", "table", "tblproperties", "update", "using", "values", "where"),
    }
)
PROPERTY_KEYS = frozenset(re.findall(r"'([^']+)'=", MERGE_ON_READ))
METADATA_TABLES = ("snapshots", "metadata_log_entries")
QUOTED = re.compile(r"'[^']*'|\"[^\"]*\"")
NAME_PART = r"(?:`[^`]*`|[A-Za-z_]\w*)"
DOTTED_NAME = re.compile(rf"{NAME_PART}(?:\s*\.\s*{NAME_PART})+")
BARE_WORD = re.compile(NAME_PART)
NAME_MARK = " §1 "
LITERAL_MARK = " §2 "
NAMED_AFTER = re.compile(
    r"\b(?:TABLE|INTO|FROM|UPDATE|EXISTS|TBLPROPERTIES)\s+(?!§1|=>|\()(\S+)", re.IGNORECASE
)
FAKE_ROW = (0, "", "")
SENDS = frozenset(
    {
        *("sql", "writeTo", "refreshTable", "table", "read", "readStream", "register_table"),
        *("getDatabase", "getTable", "tableExists", "databaseExists", "listTables"),
        *("saveAsTable", "insertInto", "setCurrentCatalog", "setCurrentDatabase"),
    }
)
SEND_HELPERS = frozenset({"assert_glue_scratch_namespace_location", "register_table"})
MEASURE_ROOT = "run_catalog"
MEASURE_TEST = "test_stale_append_cells"
NAMES_TEST = "test_every_table_the_module_sends_sits_under_the_run_prefix"


def caller_line() -> int:
    frame = inspect.currentframe()
    for _ in range(3):
        frame = frame.f_back if frame else None
    while frame is not None and frame.f_code.co_filename != __file__:
        frame = frame.f_back
    return frame.f_lineno if frame else 0


def fake_frame() -> SimpleNamespace:
    return SimpleNamespace(collect=lambda: [FAKE_ROW])


class FakeSpark:
    def __init__(self, refuse: str = "") -> None:
        self.refuse = refuse
        self.statements: list[str] = []
        self.tables: list[str] = []
        self.namespaces: list[str] = []
        self.lines: set[int] = set()
        self.stopped = False
        self.catalog = SimpleNamespace(refreshTable=self.refresh_table, getDatabase=self.database)
        self.read = SimpleNamespace(table=self.read_table)
        self.table = self.read_table
        self.createDataFrame = self.data_frame

    def record(self, sent: list[str], name: str) -> None:
        sent.append(name)
        self.lines.add(caller_line())

    def sql(self, statement: str) -> SimpleNamespace:
        self.record(self.statements, statement)
        if self.refuse and statement.startswith(self.refuse):
            raise RuntimeError(f"refused: {statement}")
        return fake_frame()

    def refresh_table(self, table: str) -> None:
        self.record(self.tables, table)

    def read_table(self, table: str) -> SimpleNamespace:
        self.record(self.tables, table)
        return fake_frame()

    def database(self, name: str) -> SimpleNamespace:
        self.record(self.namespaces, name)
        return SimpleNamespace(locationUri=acceptance_namespace_location(GLUE_WAREHOUSE))

    def data_frame(self, rows: list[Any], schema: str) -> SimpleNamespace:
        return SimpleNamespace(writeTo=self.write_to)

    def write_to(self, table: str) -> SimpleNamespace:
        self.record(self.tables, table)
        return SimpleNamespace(append=list)

    def stop(self) -> None:
        self.stopped = True


class FakeReparkBuilder:
    def __init__(self, refuse: str = "") -> None:
        self.refuse = refuse
        self.sessions: list[FakeSpark] = []
        self.appName = self.named
        self.getOrCreate = self.open

    def named(self, name: str) -> FakeReparkBuilder:
        return self

    def config(self, key: str, value: str) -> FakeReparkBuilder:
        return self

    def open(self) -> FakeSpark:
        session = FakeSpark(self.refuse)
        self.sessions.append(session)
        return session


def fake_repark(monkeypatch: pytest.MonkeyPatch, refuse: str = "") -> FakeReparkBuilder:
    builder = FakeReparkBuilder(refuse)
    monkeypatch.setattr(sys.modules[__name__], "ReparkSession", SimpleNamespace(builder=builder))
    return builder


def fake_sides() -> SparkSides:
    return SparkSides(FakeSpark(), FakeSpark(), FakeSpark())


def normal_name(text: str) -> str:
    return ".".join(part.strip().strip("`") for part in text.split(".")).lower()


def scratch_namespace(target: Target) -> str:
    return f"{target.catalog}.{ACCEPTANCE_NAMESPACE}".lower()


def scratch_table(target: Target, name: str) -> bool:
    namespace, prefix = scratch_namespace(target), run_table_prefix().lower()
    suffix = "|".join(METADATA_TABLES)
    shape = rf"{re.escape(namespace)}\.{re.escape(prefix)}\w+(?:\.(?:{suffix}))?"
    return re.fullmatch(shape, normal_name(name)) is not None


def scratch_path(target: Target, text: str) -> bool:
    if target.warehouse is None or "://" in text or ".." in text.split("/"):
        return False
    return text.startswith(f"{target.warehouse}/{ACCEPTANCE_NAMESPACE}/{run_table_prefix()}")


def literal_check(target: Target, statement: str) -> tuple[list[str], list[str]]:
    named: list[str] = []
    wrong: list[str] = []
    for literal in QUOTED.findall(statement):
        text = literal[1:-1]
        if "/" in text:
            wrong.extend([] if scratch_path(target, text) else [literal])
        elif "." in text and text not in PROPERTY_KEYS:
            named.append(f"{target.catalog}.{text}")
            wrong.extend([] if scratch_table(target, named[-1]) else [literal])
    return named, wrong


def statement_check(target: Target, statement: str) -> tuple[list[str], list[str]]:
    named, wrong = literal_check(target, statement)
    procedure = normal_name(f"{target.catalog}.system.register_table") if target.warehouse else None
    rest = QUOTED.sub(LITERAL_MARK, statement)
    for found in DOTTED_NAME.findall(rest):
        name = normal_name(found)
        if name == procedure:
            continue
        named.append(name)
        if name != scratch_namespace(target) and not scratch_table(target, name):
            wrong.append(found)
    rest = DOTTED_NAME.sub(NAME_MARK, rest)
    wrong.extend(NAMED_AFTER.findall(rest))
    wrong.extend(
        word for word in BARE_WORD.findall(rest) if word.strip("`").lower() not in STATEMENT_WORDS
    )
    return named, wrong if named else [*wrong, statement]


def sent_check(target: Target, session: FakeSpark) -> tuple[list[str], list[str]]:
    named = [*session.tables, *session.namespaces]
    wrong = [name for name in session.tables if not scratch_table(target, name)]
    wrong.extend(
        name for name in session.namespaces if normal_name(name) != scratch_namespace(target)
    )
    for statement in session.statements:
        found, problems = statement_check(target, statement)
        named.extend(found)
        wrong.extend(problems)
    return named, wrong


def assert_sent_names(target: Target, arms: dict[str, list[FakeSpark]]) -> None:
    for arm, sessions in arms.items():
        assert sessions, arm
        for session in sessions:
            named, wrong = sent_check(target, session)
            assert named, (arm, session.statements)
            assert wrong == [], (arm, wrong)


def recorded_errors(value: Any) -> list[Any]:
    if isinstance(value, dict):
        found = [item for key, item in value.items() if "error" in key and item]
        return found + recorded_errors(list(value.values()))
    if isinstance(value, list | tuple):
        return [error for item in value for error in recorded_errors(item)]
    return []


def drive_fakes(
    kind: str, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> tuple[Target, list[dict[str, Any]], dict[str, list[FakeSpark]]]:
    target = scratch_target(kind, monkeypatch, tmp_path)
    for cell in CELLS:
        short = table_names(target, cell, "repark")[1]
        metadata = tmp_path / ACCEPTANCE_NAMESPACE / short / "metadata"
        metadata.mkdir(parents=True)
        (metadata / "v1.metadata.json").write_text("{}", encoding="utf-8")
    builder, sides = fake_repark(monkeypatch), fake_sides()
    written = run_catalog(target, sides, tmp_path / RECORDS_NAME)
    arms = {
        "repark": builder.sessions,
        "maker": [sides.maker],
        "deleter": [sides.deleter],
        "control": [sides.control],
    }
    return target, written, arms


def module_units() -> tuple[ast.Module, dict[str, ast.FunctionDef | ast.ClassDef]]:
    tree = ast.parse(Path(__file__).read_text(encoding="utf-8"))
    units = {
        node.name: node for node in tree.body if isinstance(node, ast.FunctionDef | ast.ClassDef)
    }
    return tree, units


def referenced(node: ast.AST, units: dict[str, ast.FunctionDef | ast.ClassDef]) -> set[str]:
    return {item.id for item in ast.walk(node) if isinstance(item, ast.Name) and item.id in units}


def driven_units(units: dict[str, ast.FunctionDef | ast.ClassDef], root: str) -> set[str]:
    driven: set[str] = set()
    todo = [root]
    while todo:
        name = todo.pop()
        if name not in driven:
            driven.add(name)
            todo.extend(referenced(units[name], units))
    return driven


def send_lines(node: ast.AST) -> set[int]:
    return {
        item.lineno
        for item in ast.walk(node)
        if (
            isinstance(item, ast.Attribute)
            and isinstance(item.ctx, ast.Load)
            and item.attr in SENDS
        )
        or (isinstance(item, ast.Name) and item.id in SEND_HELPERS)
    }


def scratch_target(kind: str, monkeypatch: pytest.MonkeyPatch, warehouse: Path) -> Target:
    monkeypatch.setenv(RUN_ID_ENV, "49115128185")
    monkeypatch.setenv(RUN_ATTEMPT_ENV, "2")
    monkeypatch.setenv(LEG_ENV, "sa")
    monkeypatch.setenv("TABLE_BUCKET_ARN", MASK_TABLE_BUCKET_ARN)
    return make_target(kind, warehouse)


def raise_failure(text: str) -> NoReturn:
    raise PermissionError(text)


def refuse_session(target: Target) -> NoReturn:
    raise RuntimeError(MASK_FORMS[0])


@pytest.mark.parametrize("kind", CATALOG_KINDS)
def test_every_table_the_module_sends_sits_under_the_run_prefix(
    kind: str, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    target, written, arms = drive_fakes(kind, monkeypatch, tmp_path)
    assert [fields["cell"] for fields in written] == [VISIBILITY, *(cell.name for cell in CELLS)]
    assert len(read_records(tmp_path / RECORDS_NAME)) == len(written)
    assert recorded_errors(written) == [], written
    assert len(arms["repark"]) == 2 + len(CELLS) + (kind == "glue"), arms["repark"]
    assert_sent_names(target, arms)
    assert all(session.stopped for session in arms["repark"]), written
    if kind == "local":
        registered = [fields["repark"]["registered"] for fields in written[1:]]
        assert registered == [{"value": "v1.metadata.json", "error": None}] * len(CELLS)


def test_every_send_sits_in_a_function_the_fakes_drive(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    tree, units = module_units()
    assert MEASURE_ROOT in driven_units(units, NAMES_TEST)
    assert MEASURE_ROOT in referenced(units[MEASURE_TEST], units)
    driven = driven_units(units, MEASURE_ROOT)
    outside = {name: send_lines(node) for name, node in units.items() if name not in driven}
    outside["<module>"] = {
        line for node in tree.body if node not in units.values() for line in send_lines(node)
    }
    assert {name: sorted(lines) for name, lines in outside.items() if lines} == {}
    ran: set[int] = set()
    for kind in CATALOG_KINDS:
        (tmp_path / kind).mkdir()
        arms = drive_fakes(kind, monkeypatch, tmp_path / kind)[2]
        ran.update(
            line for sessions in arms.values() for session in sessions for line in session.lines
        )
    sites = {line for name in driven for line in send_lines(units[name])}
    assert sorted(sites - ran) == [], sorted(ran)


@pytest.mark.parametrize(
    ("statement", "sent"),
    [
        ("ALTER TABLE {table} RENAME TO {namespace}.kept", "RENAME"),
        ("CREATE TABLE {table} (id BIGINT) USING iceberg LOCATION 's3://elsewhere/t'", "LOCATION"),
        ("MERGE INTO {table} t USING {catalog}.default.src s ON t.id = s.id", "default"),
        ("insert into {table} select * from `{catalog}`.`default`.`src`", "default"),
        ("SELECT id FROM {table} JOIN data", "JOIN"),
        ("INSERT INTO data VALUES (1)", "data"),
        ("ALTER TABLE {table} SET TBLPROPERTIES ('write.data.path'='/elsewhere')", "/elsewhere"),
        ("tables {catalog}.default.src", "default"),
        ("namespaces {catalog}.default", "default"),
        ("tables {table}_extra.snapshots.files", "files"),
    ],
)
def test_the_sent_names_check_fails_closed(
    statement: str, sent: str, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    target = scratch_target("local", monkeypatch, tmp_path)
    table = table_names(target, CELLS[0], "repark")[0]
    text = statement.format(
        table=table, namespace=scratch_namespace(target), catalog=target.catalog
    )
    session = FakeSpark()
    word, _, name = text.partition(" ")
    sent_by = {"tables": session.tables, "namespaces": session.namespaces}
    if word in sent_by:
        sent_by[word].append(name)
    else:
        session.statements.append(text)
    wrong = sent_check(target, session)[1]
    assert [problem for problem in wrong if sent in problem], wrong


def test_a_local_session_whose_namespace_fails_is_stopped(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    target = scratch_target("local", monkeypatch, tmp_path)
    builder = fake_repark(monkeypatch, "CREATE NAMESPACE")
    fields = run_cell(target, CELLS[0], fake_sides())
    assert fields["repark"]["open_error"]["error_class"] == "RuntimeError", fields
    assert fields["spark"]["append"]["outcome"] == COMMITTED, fields
    assert [session.stopped for session in builder.sessions] == [True]
    builder = fake_repark(monkeypatch, "CREATE NAMESPACE")
    fields = run_visibility(target, fake_sides())
    assert fields["cell_error"].startswith("RuntimeError"), fields
    assert [session.stopped for session in builder.sessions] == [True]


@pytest.mark.parametrize("kind", CATALOG_KINDS)
def test_every_table_this_module_creates_starts_with_the_run_prefix(
    kind: str, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    target = scratch_target(kind, monkeypatch, tmp_path)
    names = [visibility_table(target)]
    names.extend(table_names(target, cell, engine) for cell in CELLS for engine in ENGINES)
    prefix = run_table_prefix()
    for full, short in names:
        assert short.startswith(prefix), (kind, short, prefix)
        assert full.split(".") == [target.catalog, ACCEPTANCE_NAMESPACE, short], full
    assert len({short for _, short in names}) == 1 + len(CELLS) * len(ENGINES), names


@pytest.mark.parametrize("text", MASK_FORMS)
def test_the_mask_leaves_no_account_id_arn_role_or_bucket_name(text: str) -> None:
    hidden = masked(text)
    assert [name for name in MASKED_NAMES if name in hidden] == [], hidden


def test_every_recorded_text_is_masked() -> None:
    record = {"cell": VISIBILITY, "reads": [{"error": text} for text in MASK_FORMS], "n": 4}
    line = record_line(**masked_record(record))
    assert [name for name in MASKED_NAMES if name in line] == [], line
    assert json.loads(line)["n"] == 4


def test_a_missing_metadata_location_permission_is_its_own_outcome() -> None:
    observed = probe(lambda: raise_failure(MASK_FORMS[0]))
    assert observed == {
        "value": None,
        "error": None,
        "outcome": NOT_PERMITTED,
        "needs": METADATA_LOCATION_ACTION,
    }
    assert probe_text(observed) == NOT_PERMITTED


@pytest.mark.parametrize(("action", "text"), OTHER_FAILURES)
def test_another_denial_or_a_throttle_keeps_its_masked_text(action: str, text: str) -> None:
    observed = probe(lambda: raise_failure(text))
    assert observed == {"value": None, "error": error_head(PermissionError(text))}
    assert action in observed["error"], observed
    assert [name for name in MASKED_NAMES if name in observed["error"]] == [], observed
    assert probe_text(observed) != NOT_PERMITTED
    assert rows_text(observed) == f"error: {observed['error']}"


def test_a_repark_session_that_fails_to_open_keeps_the_spark_control(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setattr(sys.modules[__name__], "repark_session", refuse_session)
    sides = SparkSides(FakeSpark(), FakeSpark(), FakeSpark())
    target = make_target("glue", None)
    cell = CELLS[0]
    fields = run_cell(target, cell, sides)
    assert "cell_error" not in fields, fields
    repark_arm, spark_arm = fields["repark"], fields["spark"]
    assert repark_arm["table"] == table_names(target, cell, "repark")[1]
    assert repark_arm["setup"]["ok"] is True
    assert repark_arm["open_error"]["error_class"] == "RuntimeError"
    assert repark_arm["foreign_delete"]["outcome"] == NOT_RUN
    assert repark_arm["append"]["outcome"] == NOT_RUN
    spark_table = table_names(target, cell, "spark")[0]
    assert sides.deleter.statements == [FOREIGN_DELETE.format(table=spark_table)]
    assert spark_arm["foreign_delete"]["outcome"] == COMMITTED
    assert spark_arm["append"]["outcome"] == COMMITTED
    assert f"INSERT INTO {spark_table} VALUES {values_sql(APPENDED)}" in sides.control.statements
    records = tmp_path / RECORDS_NAME
    write_record(records, fields)
    [recorded] = read_records(records)
    assert recorded["repark"]["setup"]["ok"] is True
    assert recorded["spark"]["append"]["outcome"] == COMMITTED
    line = records.read_text(encoding="utf-8")
    assert [name for name in MASKED_NAMES if name in line] == [], line
    summary = (tmp_path / SUMMARY_NAME).read_text(encoding="utf-8")
    assert f"| glue | {cell.name} | spark | COMMITTED | COMMITTED |" in summary, summary
    assert f"| glue | {cell.name} | repark | {NOT_RUN} | {NOT_RUN} |" in summary, summary
