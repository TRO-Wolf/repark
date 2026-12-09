from __future__ import annotations

import hashlib
import importlib.util
import os
import re
from collections.abc import Callable
from functools import partial
from pathlib import Path
from typing import Any

from repark_parity.recorder.binding import binding_lines
from repark_parity.recorder.form import Request, line, request_lines, seal
from repark_parity.recorder.jvm import (
    column_lines,
    convert,
    describe,
    error_lines,
    extract,
    is_sorted,
    printed_forms,
)
from repark_parity.recorder.provenance import (
    ICEBERG_SETTINGS,
    effective_settings,
    provenance_lines,
    recorded_now,
)
from repark_parity.recorder.typing_kind import typing_lines
from repark_parity.recorder.values import (
    UnheldValueError,
    canonical_rows,
    type_text,
    value_text,
)
from repark_parity.scoreboard.engine import SPARK_VERSION, start

JAR_ENV = "SPARK_ICEBERG_JAR"
PINS = Path(__file__).resolve().parents[4] / "repark" / "tests" / "_oracle_pins.py"
EXTENSIONS = "spark.sql.extensions"
SUBMIT = "--driver-memory 2g --conf spark.driver.host=127.0.0.1 pyspark-shell"
PLAN_ID = re.compile(r"#\d+")
SPARK_ERRORS = ("pyspark.errors", "py4j.protocol")


class RecorderError(RuntimeError):
    """The recorder cannot start, or a cell left state behind that would leak into the next."""


def iceberg_runtime() -> str:
    """Return the pinned Iceberg runtime version once the jar's SHA-256 matches the pin."""
    spec = importlib.util.spec_from_file_location("_oracle_pins", PINS)
    if spec is None or spec.loader is None:
        raise RecorderError(f"cannot load the oracle pins from {PINS}")
    pins = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(pins)
    jar = Path(os.environ[JAR_ENV])
    found = hashlib.sha256(jar.read_bytes()).hexdigest()
    if found != pins.ICEBERG_SPARK_RUNTIME_JAR_SHA256:
        raise RecorderError(f"Iceberg runtime {jar.name} is not the pinned jar ({found})")
    return str(pins.ICEBERG_RUNTIME_VERSION)


def start_spark(work: Path, iceberg: bool) -> Any:
    """Start one pinned Spark process in a UTC JVM, with the Iceberg extension only when asked."""
    from pyspark import SparkConf, SparkContext

    for name in ("tmp", "home"):
        (work / name).mkdir(parents=True, exist_ok=True)
    os.environ.update(
        TZ="UTC",
        PYSPARK_SUBMIT_ARGS=SUBMIT,
        JAVA_TOOL_OPTIONS=f"-Duser.timezone=UTC -Djava.io.tmpdir={work / 'tmp'}",
    )
    conf = SparkConf().setMaster("local[1]").set("spark.ui.enabled", "false")
    conf.set("spark.jars", os.environ[JAR_ENV])
    if iceberg:
        conf.set(EXTENSIONS, dict(ICEBERG_SETTINGS)[EXTENSIONS])
    SparkContext(conf=conf)
    session, _, _ = start("spark", work)
    return session


def _default_in(fresh: Any, key: str) -> str | None:
    try:
        found = fresh.getConfString(key)
    except Exception:
        return None
    return None if found is None else str(found)


def _default_of(jvm: Any) -> Callable[[str], str | None]:
    return partial(_default_in, jvm.org.apache.spark.sql.internal.SQLConf())


def base_settings(session: Any) -> list[tuple[str, str]]:
    """Return the SQL settings the base session was started with."""
    every = session.conf.getAll
    return sorted((key, str(value)) for key, value in every.items() if key.startswith("spark.sql."))


def _first_line(exc: BaseException) -> str:
    return (str(exc).strip().split("\n") or [""])[0][:300]


def _is_spark_refusal(exc: BaseException) -> bool:
    return type(exc).__module__.startswith(SPARK_ERRORS)


def _refused(exc: BaseException, text: str) -> list[str]:
    if not _is_spark_refusal(exc):
        raise exc
    return [line("outcome", "refused"), *error_lines(exc, text)]


def _row_lines(session: Any, schema: Any, collected: Any, kept: bool) -> list[str]:
    kinds = [describe(field.dataType()) for field in schema.fields()]
    jvm = session._jvm
    converters = jvm.org.apache.spark.sql.catalyst.CatalystTypeConverters
    literal = jvm.org.apache.spark.sql.catalyst.expressions.Literal
    from py4j.java_gateway import get_field

    rows = []
    for row in collected:
        values = [
            value_text(kind, extract(row, at, kind, get_field)) for at, kind in enumerate(kinds)
        ]
        printed = str(literal.create(converters.convertToScala(row, schema), schema).sql())
        rows.append([*values, printed])
    lines = [*column_lines(schema), line("order", "kept" if kept else "sorted")]
    for row in canonical_rows(rows, kept):
        lines.append(line("row", *row[:-1]))
        lines.append(line("literal", row[-1]))
    return lines


def _collect(frame: Any) -> tuple[Any, Any]:
    jdf = frame._jdf
    return jdf.schema(), jdf.queryExecution().executedPlan().executeCollect()


def ask_verdict(session: Any, request: Request) -> list[str]:
    """Ask Spark's parser alone for its verdict and tree."""
    parser = session._jsparkSession.sessionState().sqlParser()
    text = request["question"]
    try:
        if request["entry"] == "statement":
            tree = parser.parsePlan(text)
        else:
            tree = parser.parseExpression(text)
    except Exception as exc:
        return _refused(exc, text)
    shown = str(tree.treeString()).rstrip("\n").split("\n")
    return [line("outcome", "answered"), *(line("tree", PLAN_ID.sub("#x", raw)) for raw in shown)]


def _analyzed(session: Any, text: str) -> Any:
    jsession = session._jsparkSession
    jvm = session._jvm
    parsed = jsession.sessionState().sqlParser().parsePlan(text)
    tracker = jvm.org.apache.spark.sql.catalyst.QueryPlanningTracker(jvm.scala.Option.apply(None))
    return jsession.sessionState().analyzer().executeAndCheck(parsed, tracker)


def ask_columns(session: Any, request: Request) -> list[str]:
    """Ask Spark's analyzer, with nothing executed, for the output columns or its refusal."""
    text = request["question"]
    try:
        analyzed = _analyzed(session, text)
    except Exception as exc:
        return _refused(exc, text)
    return [line("outcome", "answered"), *column_lines(analyzed.schema())]


def ask_binding(session: Any, request: Request) -> list[str]:
    """Ask Spark's analyzer, with nothing executed, what each name bound to, or its refusal."""
    text = request["question"]
    try:
        analyzed = _analyzed(session, text)
    except Exception as exc:
        return _refused(exc, text)
    tag = session._jvm.org.apache.spark.sql.catalyst.plans.logical.Project.hiddenOutputTag()
    return [line("outcome", "answered"), *binding_lines(analyzed, tag)]


def ask_rows(session: Any, request: Request) -> list[str]:
    """Run a query and return its columns and rows, sorted unless Spark's plan fixes the order."""
    text = request["question"]
    try:
        frame = session.sql(text)
        analyzed = frame._jdf.queryExecution().analyzed()
        schema, collected = _collect(frame)
    except Exception as exc:
        return _refused(exc, text)
    kept = is_sorted(analyzed, session._jvm)
    return [line("outcome", "answered"), *_row_lines(session, schema, collected, kept)]


def ask_table(session: Any, request: Request) -> list[str]:
    """Run a row change, then return the named table's columns and rows, after a refusal too."""
    text = request["question"]
    try:
        session.sql(text).collect()
        head = [line("outcome", "answered")]
    except Exception as exc:
        head = _refused(exc, text)
    schema, collected = _collect(session.sql(f"SELECT * FROM {request['read']}"))
    return [*head, *_row_lines(session, schema, collected, kept=False)]


def ask_printed(session: Any, request: Request) -> list[str]:
    """Ask Spark to print a type, or a literal folded by its optimizer, with its stored form."""
    text = request["question"]
    jsession = session._jsparkSession
    if request["entry"] == "type":
        try:
            jtype = jsession.sessionState().sqlParser().parseDataType(text)
        except Exception as exc:
            return _refused(exc, text)
        return [
            line("outcome", "answered"),
            line("type", type_text(describe(jtype))),
            line("printed", *printed_forms(jtype), str(jtype.typeName())),
        ]
    try:
        frame = session.sql(f"SELECT {text}")
        plan = frame._jdf.queryExecution().optimizedPlan()
    except Exception as exc:
        return _refused(exc, text)
    folded = plan.expressions().apply(0).child()
    from py4j.java_gateway import get_field

    kind = describe(folded.dataType())
    raw = folded.value()
    value = None if raw is None else convert(raw, kind, get_field)
    return [
        line("outcome", "answered"),
        line("value", value_text(kind, value)),
        line("literal", str(folded.sql())),
        line("printed", *printed_forms(folded.dataType()), str(folded.dataType().typeName())),
    ]


def ask_facts(session: Any, request: Request) -> list[str]:
    """Answer a named probe; the only probe is a setting's value, asked as `setting KEY`."""
    probe, _, key = request["question"].partition(" ")
    if probe != "setting" or not key:
        raise UnheldValueError(f"unknown probe {request['question']!r}")
    try:
        value = session.conf.get(key)
    except Exception as exc:
        return _refused(exc, request["question"])
    return [line("outcome", "answered"), line("fact", "value", str(value))]


def ask_typing(session: Any, request: Request) -> list[str]:
    """Ask Spark's analyzer alone for the type of every tuple of the population, in both modes."""
    analyze = partial(_analyzed, session)
    return [line("outcome", "answered"), *typing_lines(session, request, analyze)]


ASKERS: dict[str, Callable[[Any, Request], list[str]]] = {
    "verdict": ask_verdict,
    "columns": ask_columns,
    "rows": ask_rows,
    "table": ask_table,
    "printed": ask_printed,
    "facts": ask_facts,
    "binding": ask_binding,
    "typing": ask_typing,
}


def _clean(session: Any) -> None:
    session.sql("USE spark_catalog.default").collect()
    for item in session.catalog.listTables("default"):
        if item.isTemporary:
            continue
        what = "VIEW" if item.tableType == "VIEW" else "TABLE"
        session.sql(f"DROP {what} IF EXISTS spark_catalog.default.`{item.name}`").collect()
    for database in session.catalog.listDatabases():
        if database.name != "default":
            session.sql(f"DROP DATABASE IF EXISTS `{database.name}` CASCADE").collect()


def _check_clean(session: Any) -> None:
    left = [item.name for item in session.catalog.listTables("default") if not item.isTemporary]
    if left or [item.name for item in session.catalog.listDatabases() if item.name != "default"]:
        raise RecorderError(f"the default catalog is not empty before a cell: {left}")


def _unrecorded(reason: str) -> list[str]:
    return [line("outcome", "unrecorded"), line("reason", reason)]


def ask(base: Any, request: Request, warehouse: Path, iceberg: str | None) -> list[str]:
    """Answer one cell in a fresh session and catalog; its own failure becomes its answer."""
    session = base.newSession()
    session._jvm.org.apache.spark.sql.SparkSession.setActiveSession(session._jsparkSession)
    _check_clean(session)
    asked = base_settings(base)
    if request["catalog"] is not None:
        warehouse.mkdir(parents=True)
        place = {"spark.sql.catalog.ice.warehouse": str(warehouse)}
        for key, value in ICEBERG_SETTINGS:
            asked.append((key, value))
            if key != EXTENSIONS:
                session.conf.set(key, place.get(key, value))
    asked.extend(request["settings"])
    settings = effective_settings(asked, _default_of(session._jvm))
    for _, value in settings:
        if any(Path(part).is_absolute() for part in value.split(",")):
            raise RecorderError(f"cell {request['id']}: a setting names a machine path")
    head = provenance_lines(request, SPARK_VERSION, iceberg, settings, recorded_now())
    head += request_lines(request)
    try:
        for key, value in request["settings"]:
            session.conf.set(key, value)
    except Exception as exc:
        return seal(head, _unrecorded("setting: " + _first_line(exc)))
    try:
        for statement in request["setup"]:
            session.sql(statement).collect()
        body = ASKERS[request["kind"]](session, request)
    except UnheldValueError as exc:
        body = _unrecorded("unheld: " + str(exc))
    except Exception as exc:
        body = _unrecorded("failed: " + type(exc).__name__ + ": " + _first_line(exc))
    finally:
        _clean(session)
    return seal(head, body)


def record_cells(requests: list[Request], work: Path) -> dict[str, list[str]]:
    """Answer every request: one Spark process for the plain cells, one for the Iceberg cells."""
    answers: dict[str, list[str]] = {}
    groups = [(False, [r for r in requests if r["catalog"] is None])]
    groups.append((True, [r for r in requests if r["catalog"] is not None]))
    runtime = iceberg_runtime() if groups[1][1] else None
    for iceberg, chosen in groups:
        if not chosen:
            continue
        root = work / ("iceberg" if iceberg else "plain")
        base = start_spark(root, iceberg)
        try:
            for index, request in enumerate(chosen):
                warehouse = root / "catalogs" / str(index)
                answers[request["id"]] = ask(base, request, warehouse, runtime)
                print(f"cell {request['id']}", flush=True)
        finally:
            base.stop()
    return answers
