from __future__ import annotations

import json
import os
import re
from collections.abc import Callable, Iterator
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
    run_table_prefix,
    s3tables_catalog_config,
)
from _flat_matrix_cells import record_line
from test_aws_acceptance_stale_append import error_condition, masked

from repark import ReparkSession

LEG = "stand-in-assumptions"
RECORDS_NAME = "stand_in_assumptions.jsonl"
SUMMARY_NAME = "stand_in_assumptions.md"
STORED = Path(__file__).with_name("stand_in_assumptions.json")
LIVE_AWS = os.environ.get("REPARK_AWS_ACCEPTANCE") == "1"
COLUMNS = "id INT"
TEXT_CHARS = 500
DROP_STEM = "drop"
CAPITALS_STEM = "capitals_Mixed"
NOT_RUN = "not run"
SERVICE_CODE = re.compile(
    r"\bcode: (?:Some\()?\"([A-Za-z][\w.]*)\"|<Code>([A-Za-z][\w.]*)</Code>"
    r"|: ([A-Z][A-Za-z]*Exception): "
)
VOLATILE: tuple[tuple[re.Pattern[str], str], ...] = (
    (re.compile(r"headers: \{[^{}]*\}"), "headers: {}"),
    (re.compile(r", body: SdkBody \{.*?retryable: \w+ \}"), ""),
    (re.compile(r", extensions: Extensions \{ extensions_1x: \{[^{}]*\} \}"), ""),
    (re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}"), "<uuid>"),
    (re.compile(r"https?://[^/\s,'\"]+"), "<endpoint>"),
    (re.compile(r"[0-9a-z]+(?:-[0-9a-z]+)*--table-s3"), "<bucket>--table-s3"),
    (re.compile(r"(request_id\\?\"?:\s*\\?\"?)[\w+/=-]*", re.IGNORECASE), r"\1<id>"),
)

pytestmark = pytest.mark.skipif(
    not LIVE_AWS,
    reason=(
        "real-AWS stand-in assumption cells: set REPARK_AWS_ACCEPTANCE=1 to run them on "
        "S3 Tables and Glue; test_stand_in_assumptions_local.py runs them on the stand-in"
    ),
)


class Name(NamedTuple):
    label: str
    lead: str
    stem: str
    size: int | None


NAMES: tuple[Name, ...] = (
    Name("control", "", "names_control", None),
    Name("capital", "", "names_Capital", None),
    Name("hyphen", "", "names-hyphen", None),
    Name("space", "", "names space", None),
    Name("dot", "", "names.dot", None),
    Name("leading underscore", "_", "names_lead", None),
    Name("leading digit", "7", "names_lead", None),
    Name("trailing underscore", "", "names_trail_", None),
    Name("255 bytes", "", "names_long_", 255),
    Name("256 bytes", "", "names_long_", 256),
)


class Names(NamedTuple):
    catalog: str
    namespace: str
    prefix: str

    def table(self, name: str) -> str:
        return f"{self.catalog}.{self.namespace}.`{name}`"

    def space(self) -> str:
        return f"{self.catalog}.{self.namespace}"

    def mask(self, text: str) -> str:
        return text.replace(self.prefix, "<prefix>")


class Cell(NamedTuple):
    name: str
    catalog: str
    assumption: str
    run: Callable[[Any, Names], list[dict[str, Any]]]


def written(name: Name, prefix: str) -> str:
    text = f"{name.lead}{prefix}{name.stem}"
    if name.size is None:
        return text
    return f"{text}{'x' * (name.size - len(text.encode()))}"


def drop_name(prefix: str) -> str:
    return f"{prefix}{DROP_STEM}"


def capitals_name(prefix: str) -> str:
    return f"{prefix}{CAPITALS_STEM}"


def leg_tables(prefix: str) -> dict[str, list[str]]:
    return {
        "s3tables": [*(written(name, prefix) for name in NAMES), drop_name(prefix)],
        "glue": [capitals_name(prefix)],
    }


def scrubbed(text: str, names: Names) -> str:
    text = names.mask(text)
    for pattern, replacement in VOLATILE:
        text = pattern.sub(replacement, text)
    return masked(text)


def scrubbed_value(value: Any, names: Names) -> Any:
    if isinstance(value, str):
        return scrubbed(value, names)
    if isinstance(value, list | tuple):
        return [scrubbed_value(item, names) for item in value]
    return value


def service_error(text: str) -> str | None:
    found = SERVICE_CODE.search(text)
    return None if found is None else found.group(1) or found.group(2) or found.group(3)


def refusal(failure: BaseException, names: Names) -> dict[str, Any]:
    text = str(failure)
    lines = [line.strip() for line in text.splitlines() if line.strip()]
    return {
        "error_type": type(failure).__name__,
        "error_condition": error_condition(failure),
        "service_error": service_error(text),
        "error_text": scrubbed(lines[0] if lines else "", names)[:TEXT_CHARS],
    }


NO_REFUSAL = {
    "error_type": None,
    "error_condition": None,
    "service_error": None,
    "error_text": None,
}


def observe(
    names: Names,
    cell: str,
    step: str,
    statement: str,
    run: Callable[[], Any],
    **fields: Any,
) -> tuple[dict[str, Any], Any]:
    record = {"leg": LEG, "cell": cell, "step": step, "statement": scrubbed(statement, names)}
    record.update(fields)
    try:
        value = run()
    except Exception as failure:
        return {**record, "ok": False, "value": None, **refusal(failure, names)}, None
    return {**record, "ok": True, "value": scrubbed_value(value, names), **NO_REFUSAL}, value


def noted(
    names: Names,
    cell: str,
    step: str,
    statement: str,
    run: Callable[[], Any],
    **fields: Any,
) -> dict[str, Any]:
    return observe(names, cell, step, statement, run, **fields)[0]


def not_run(names: Names, cell: str, step: str, reason: str, **fields: Any) -> dict[str, Any]:
    record = {"leg": LEG, "cell": cell, "step": step, "statement": None, **fields}
    return {**record, "ok": None, "value": None, "skipped": reason, **NO_REFUSAL}


def done(session: Any, statement: str) -> None:
    session.sql(statement).collect()


def rows(session: Any, statement: str) -> list[list[Any]]:
    return [list(row) for row in session.sql(statement).collect()]


def listing(session: Any, names: Names) -> list[str]:
    found = session.sql(f"SHOW TABLES IN {names.space()}").collect()
    return sorted(str(row[1]) for row in found if names.prefix in str(row[1]).lower())


def described(session: Any, table: str) -> list[list[Any]]:
    return [[row[0], row[1]] for row in session.sql(f"DESCRIBE TABLE {table}").collect()]


def location_of(session: Any, table: str) -> str:
    found = session.sql(f"DESCRIBE TABLE EXTENDED {table}").collect()
    return next(str(row[1]) for row in found if row[0] == "Location")


def metadata_file_of(session: Any, table: str) -> str:
    statement = f"SELECT file FROM {table}.metadata_log_entries ORDER BY timestamp DESC LIMIT 1"
    return str(session.sql(statement).collect()[0][0])


def path_rows(session: Any, path: str) -> list[list[Any]]:
    return [list(row) for row in session.read.format("iceberg").load(path).collect()]


def path_read(path: str) -> str:
    return f"spark.read.format('iceberg').load('{path}').collect()"


def new_names(listed: list[str] | None, known: set[str]) -> list[str] | None:
    return None if listed is None else sorted(set(listed) - known)


def removed(
    session: Any, names: Names, cell: str, known: set[str], **fields: Any
) -> list[dict[str, Any]]:
    shown = f"SHOW TABLES IN {names.space()}"
    first, listed = observe(
        names, cell, "listed after the drop", shown, lambda: listing(session, names), **fields
    )
    records = [first]
    for name in new_names(listed, known) or []:
        drop = f"DROP TABLE {names.table(name)}"
        records.append(
            noted(
                names,
                cell,
                "drop by the listed name",
                drop,
                lambda s=drop: done(session, s),
                **fields,
            )
        )
    record, listed = observe(names, cell, "left", shown, lambda: listing(session, names), **fields)
    records.append(record)
    known.update(new_names(listed, known) or [])
    return records


def name_steps(session: Any, names: Names, name: Name, known: set[str]) -> list[dict[str, Any]]:
    text = written(name, names.prefix)
    table = names.table(text)
    fields = {"name": name.label, "table": names.mask(text), "bytes": len(text.encode())}
    create = f"CREATE TABLE {table} ({COLUMNS}) USING iceberg"
    made, _ = observe(names, "names", "create", create, lambda: done(session, create), **fields)
    shown = f"SHOW TABLES IN {names.space()}"
    show, listed = observe(names, "names", "show", shown, lambda: listing(session, names), **fields)
    fresh = new_names(listed, known)
    show["value"] = scrubbed_value(fresh, names)
    records = [made, show]
    if not made["ok"] and not fresh:
        return records
    insert = f"INSERT INTO {table} VALUES (1)"
    select = f"SELECT id FROM {table}"
    drop = f"DROP TABLE {table}"
    for step, statement, run in (
        ("insert", insert, lambda: done(session, insert)),
        ("select", select, lambda: rows(session, select)),
        ("drop", drop, lambda: done(session, drop)),
    ):
        records.append(noted(names, "names", step, statement, run, **fields))
    records.extend(removed(session, names, "names", known, **fields))
    return records


def names_cell(session: Any, names: Names) -> list[dict[str, Any]]:
    shown = f"SHOW TABLES IN {names.space()}"
    first, listed = observe(names, "names", "listed before", shown, lambda: listing(session, names))
    known = set(listed or [])
    records = [first]
    for name in NAMES:
        records.extend(name_steps(session, names, name, known))
    return records


def drop_cell(session: Any, names: Names) -> list[dict[str, Any]]:
    text = drop_name(names.prefix)
    table = names.table(text)
    fields = {"table": names.mask(text)}
    shown = f"SHOW TABLES IN {names.space()}"
    first, listed = observe(
        names, "drop", "listed before", shown, lambda: listing(session, names), **fields
    )
    known = set(listed or [])
    create = f"CREATE TABLE {table} ({COLUMNS}) USING iceberg"
    insert = f"INSERT INTO {table} VALUES (1)"
    records = [first]
    for step, statement in (("create", create), ("insert", insert)):
        records.append(
            noted(names, "drop", step, statement, lambda s=statement: done(session, s), **fields)
        )
    extended = f"DESCRIBE TABLE EXTENDED {table}"
    record, home = observe(
        names, "drop", "location", extended, lambda: location_of(session, table), **fields
    )
    records.append(record)
    log = f"SELECT file FROM {table}.metadata_log_entries ORDER BY timestamp DESC LIMIT 1"
    record, path = observe(
        names, "drop", "metadata file", log, lambda: metadata_file_of(session, table), **fields
    )
    records.append(record)
    records.extend(
        read_by_path(session, names, path, "read the metadata file before the drop", fields)
    )
    drop = f"DROP TABLE {table}"
    select = f"SELECT id FROM {table}"
    records.append(noted(names, "drop", "drop", drop, lambda: done(session, drop), **fields))
    records.append(
        noted(
            names, "drop", "select after the drop", select, lambda: rows(session, select), **fields
        )
    )
    records.extend(
        read_by_path(session, names, path, "read the metadata file after the drop", fields)
    )
    records.append(
        noted(names, "drop", "create again", create, lambda: done(session, create), **fields)
    )
    record, again = observe(
        names, "drop", "location again", extended, lambda: location_of(session, table), **fields
    )
    record["same_as_before"] = None if home is None or again is None else home == again
    records.append(record)
    records.append(noted(names, "drop", "drop again", drop, lambda: done(session, drop), **fields))
    records.extend(removed(session, names, "drop", known, **fields))
    return records


def read_by_path(
    session: Any, names: Names, path: str | None, step: str, fields: dict[str, Any]
) -> list[dict[str, Any]]:
    if path is None:
        return [not_run(names, "drop", step, "the metadata file is not known", **fields)]
    return [noted(names, "drop", step, path_read(path), lambda: path_rows(session, path), **fields)]


def capitals_cell(session: Any, names: Names) -> list[dict[str, Any]]:
    text = capitals_name(names.prefix)
    table = names.table(text)
    lower = names.table(text.lower())
    fields = {"table": names.mask(text)}
    shown = f"SHOW TABLES IN {names.space()}"
    first, listed = observe(
        names, "capitals", "listed before", shown, lambda: listing(session, names), **fields
    )
    known = set(listed or [])
    create = f"CREATE TABLE {table} ({COLUMNS}) USING iceberg"
    made, _ = observe(names, "capitals", "create", create, lambda: done(session, create), **fields)
    show, listed = observe(
        names, "capitals", "show", shown, lambda: listing(session, names), **fields
    )
    show["value"] = scrubbed_value(new_names(listed, known), names)
    records = [first, made, show]
    for spelling, target in (("as written", table), ("in lower case", lower)):
        select = f"SELECT id FROM {target}"
        records.append(
            noted(
                names,
                "capitals",
                f"select {spelling}",
                select,
                lambda s=select: rows(session, s),
                **fields,
            )
        )
        records.append(
            noted(
                names,
                "capitals",
                f"describe {spelling}",
                f"DESCRIBE TABLE {target}",
                lambda t=target: described(session, t),
                **fields,
            )
        )
    for spelling, target in (("as written", table), ("in lower case", lower)):
        drop = f"DROP TABLE {target}"
        records.append(
            noted(
                names,
                "capitals",
                f"drop {spelling}",
                drop,
                lambda s=drop: done(session, s),
                **fields,
            )
        )
    records.extend(removed(session, names, "capitals", known, **fields))
    return records


CELLS: tuple[Cell, ...] = (
    Cell(
        "names",
        "s3tables",
        "a table name is [a-z0-9][a-z0-9_]*, anything else is refused with BadRequestException",
        names_cell,
    ),
    Cell("drop", "s3tables", "when a table is deleted, its objects go with it", drop_cell),
    Cell("capitals", "glue", "every lookup folds the name to lower case", capitals_cell),
)


def catalog_name(kind: str) -> str:
    return S3TABLES_CATALOG if kind == "s3tables" else SILVER_CATALOG


def run_cell(cell: Cell, session: Any, names: Names) -> list[dict[str, Any]]:
    try:
        observed = cell.run(session, names)
    except Exception as failure:
        observed = [
            {
                "leg": LEG,
                "cell": cell.name,
                "step": "cell error",
                "ok": False,
                **refusal(failure, names),
            }
        ]
    return [{"catalog": cell.catalog, **record} for record in observed]


def failures(records: list[dict[str, Any]]) -> list[str]:
    found = []
    for record in records:
        where = f"{record.get('cell')} {record.get('name') or record.get('table')}"
        if record.get("step") == "cell error":
            found.append(f"{where}: the cell stopped: {record.get('error_text')}")
        elif record.get("step") == "left" and not record.get("ok"):
            found.append(f"{where}: what is left is not known: {record.get('error_text')}")
        elif record.get("step") == "left" and record.get("value"):
            found.append(f"{where}: could not remove {record['value']}")
    return found


def answer(record: dict[str, Any]) -> str:
    if record.get("ok") is None:
        return NOT_RUN
    if not record["ok"]:
        return f"refused: {record.get('service_error') or record.get('error_type')}"
    value = record.get("value")
    if record.get("step") in ("show", "left", "listed after the drop", "listed before"):
        return listed_answer(record.get("table"), value)
    if "same_as_before" in record:
        return f"same location as before: {record['same_as_before']}"
    return "ok" if value is None else f"ok {json.dumps(value, sort_keys=True)}"


def listed_answer(table: str | None, value: list[str] | None) -> str:
    if value is None:
        return "ok"
    if not value:
        return "none"
    if table is not None and value == [table]:
        return "as written"
    if table is not None and value == [table.lower()]:
        return "in lower case"
    return f"other: {', '.join(value)}"


def step_key(record: dict[str, Any]) -> tuple[str, str, str]:
    return (str(record.get("cell")), str(record.get("name") or ""), str(record.get("step")))


def answers(records: list[dict[str, Any]], cell: str) -> dict[tuple[str, str, str], str]:
    return {step_key(record): answer(record) for record in records if record.get("cell") == cell}


def names_headline(found: dict[tuple[str, str, str], str]) -> str:
    groups: dict[str, list[str]] = {}
    for name in NAMES:
        outcome = found.get(("names", name.label, "create"))
        if outcome is not None:
            groups.setdefault("takes" if outcome == "ok" else outcome, []).append(name.label)
    return "; ".join(f"{outcome}: {', '.join(labels)}" for outcome, labels in groups.items())


HEADLINE_STEPS = {
    "drop": (
        "select after the drop",
        "read the metadata file after the drop",
        "location again",
    ),
    "capitals": (
        "show",
        "select as written",
        "select in lower case",
        "describe as written",
        "describe in lower case",
        "drop as written",
        "drop in lower case",
    ),
}


def headline(cell: str, found: dict[tuple[str, str, str], str]) -> str:
    stopped = found.get((cell, "", "cell error"))
    if stopped is not None:
        return f"the cell stopped, {stopped}"
    if not found:
        return NOT_RUN
    if cell == "names":
        return names_headline(found)
    parts = [f"{step}: {found.get((cell, '', step), NOT_RUN)}" for step in HEADLINE_STEPS[cell]]
    return "; ".join(parts)


def cell_text(value: Any) -> str:
    return str(value).replace("|", "\\|").replace("\n", " ")


def summary_markdown(aws: list[dict[str, Any]], stand_in: list[dict[str, Any]]) -> str:
    rows_out, differing, missing = [], [], []
    details = []
    for cell in CELLS:
        ours, theirs = answers(stand_in, cell.name), answers(aws, cell.name)
        if not theirs:
            missing.append(cell.name)
            same = NOT_RUN
        else:
            same = "yes" if ours == theirs else "no"
            if same == "no":
                differing.append(cell.name)
        service = "S3 Tables" if cell.catalog == "s3tables" else "Glue"
        columns = (
            cell.name,
            service,
            cell.assumption,
            headline(cell.name, ours),
            headline(cell.name, theirs),
            same,
        )
        rows_out.append(f"| {' | '.join(cell_text(column) for column in columns)} |")
        if theirs:
            for key in sorted(set(ours) | set(theirs)):
                if ours.get(key) != theirs.get(key):
                    step = (*key, ours.get(key, NOT_RUN), theirs.get(key, NOT_RUN))
                    details.append(f"| {' | '.join(cell_text(column) for column in step)} |")
    lines = [
        first_line(differing, missing),
        "",
        "| assumption | service | the stand-in assumes | the stand-in answers "
        "| AWS answered | same |",
        "|---|---|---|---|---|---|",
        *rows_out,
        "",
    ]
    if details:
        lines.extend(
            ["| cell | name | step | the stand-in | AWS |", "|---|---|---|---|---|", *details]
        )
    else:
        lines.append("No step differs." if not missing else "No step that ran on AWS differs.")
    return "".join(f"{line}\n" for line in lines)


def first_line(differing: list[str], missing: list[str]) -> str:
    ran = len(CELLS) - len(missing)
    parts = []
    if differing:
        parts.append(
            f"AWS differs from the stand-in on {', '.join(differing)} "
            f"({len(differing)} of {ran} that ran)"
        )
    elif ran:
        parts.append(f"AWS answers as the stand-in on all {ran} that ran")
    if missing:
        parts.append(f"not run on AWS: {', '.join(missing)}")
    return f"## Stand-in assumptions: {'; '.join(parts)}"


def stored_records() -> list[dict[str, Any]]:
    return json.loads(STORED.read_text(encoding="utf-8"))["records"]


def read_records(path: Path) -> list[dict[str, Any]]:
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line]


def write_records(path: Path, records: list[dict[str, Any]]) -> str:
    with path.open("a", encoding="utf-8") as handle:
        handle.writelines(f"{record_line(**record)}\n" for record in records)
    summary = summary_markdown(read_records(path), stored_records())
    path.with_name(SUMMARY_NAME).write_text(summary, encoding="utf-8")
    return summary


def live_session() -> ReparkSession:
    builder = ReparkSession.builder.appName("stand-in-assumptions")
    config = glue_catalog_config(SILVER_CATALOG, GLUE_WAREHOUSE)
    arn = os.environ.get("TABLE_BUCKET_ARN")
    if arn:
        config = {**config, **s3tables_catalog_config(S3TABLES_CATALOG, arn)}
    for key, value in config.items():
        builder = builder.config(key, value)
    session = builder.getOrCreate()
    try:
        assert_glue_scratch_namespace_location(session, GLUE_WAREHOUSE)
    except Exception:
        session.stop()
        raise
    return session


@pytest.fixture(scope="module")
def session() -> Iterator[ReparkSession]:
    assert_real_buckets_configured()
    opened = live_session()
    try:
        yield opened
    finally:
        opened.stop()


@pytest.fixture(scope="module")
def records_path(tmp_path_factory: pytest.TempPathFactory) -> Path:
    return tmp_path_factory.getbasetemp() / RECORDS_NAME


@pytest.mark.timeout(1800)
@pytest.mark.parametrize("cell", CELLS, ids=[cell.name for cell in CELLS])
def test_a_stand_in_assumption_on_aws(
    cell: Cell, session: ReparkSession, records_path: Path
) -> None:
    if cell.catalog == "s3tables" and not os.environ.get("TABLE_BUCKET_ARN"):
        pytest.skip("the S3 Tables cells need TABLE_BUCKET_ARN; absent, so skipped")
    names = Names(catalog_name(cell.catalog), ACCEPTANCE_NAMESPACE, run_table_prefix())
    records = run_cell(cell, session, names)
    print(write_records(records_path, records))
    assert not failures(records), failures(records)
