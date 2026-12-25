from __future__ import annotations

import json
import os
import re
import time
import warnings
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
from _acceptance_sigv4 import amz_date
from _flat_matrix_cells import record_line
from _signed_get_table import (
    NoAnswerError,
    NotJsonError,
    Read,
    ServiceAnswerError,
    glue_version_id,
    s3tables_version_token,
)
from _stand_in_answers import (
    NOT_LEARNED,
    NOT_RUN,
    answers,
    bucket_answer,
    cell_text,
    lost,
    not_learned,
    sameness,
    service_error,
    steps_of,
)
from _stand_in_masks import NAME_END, NAME_START, scrubbed, scrubbed_value
from test_aws_acceptance_stale_append import error_condition

from repark import ReparkSession
from repark.errors import ParseException, PySparkException

LEG = "stand-in-assumptions"
RECORDS_NAME = "stand_in_assumptions.jsonl"
SUMMARY_NAME = "stand_in_assumptions.md"
STORED = Path(__file__).with_name("stand_in_assumptions.json")
LIVE_AWS = os.environ.get("REPARK_AWS_ACCEPTANCE") == "1"
COLUMNS = "id INT"
TEXT_CHARS = 500
DROP_STEM = "drop"
CAPITALS_STEM = "capitals_Mixed"
VERSIONS_STEM = "versions"
TOKENS_STEM = "tokens"
VERSION_FIELDS = {"glue": "VersionId", "s3tables": "versionToken"}
ABSENT_INFIX = "-absent-"
BUCKET_NAME_MAX = 63
NO_ARN = "not-an-arn"
REFUSED_CATALOG = "si_refused"
ABSENT_CATALOG = "si_absent"
NO_ARN_CATALOG = "si_no_arn"
ABSENT_STEP = "register at the absent bucket"
LOOKUP_STEP = "look up the namespace"
NO_ARN_STEP = "register with no ARN"
USE_STEP = "use the catalog with no ARN"
SHORT_NUMBER = re.compile(r"[0-9]{1,9}")
OWN_REFUSALS = ("repark config error", "unknown catalog `")
CREATE = f"CREATE TABLE {{table}} ({COLUMNS}) USING iceberg"
DROP = "DROP TABLE {table}"
VERSION_STEPS: tuple[tuple[str, str, int | None], ...] = (
    ("create", CREATE, 0),
    ("insert 1", "INSERT INTO {table} VALUES (1)", 0),
    ("insert 2", "INSERT INTO {table} VALUES (2)", 0),
    ("drop", DROP, None),
    ("create again", CREATE, 1),
    ("insert again", "INSERT INTO {table} VALUES (1)", 1),
    ("drop again", DROP, None),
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
    settings: tuple[tuple[str, str], ...] = ()
    pause: Callable[[float], None] = time.sleep
    clock: Callable[[], str] = amz_date

    def table(self, name: str) -> str:
        return f"{self.catalog}.{self.namespace}.`{name}`"

    def space(self) -> str:
        return f"{self.catalog}.{self.namespace}"

    def mask(self, text: str) -> str:
        arn = self.table_bucket()
        if arn is not None:
            changed = absent_name(arn, self.prefix)
            labels = {
                changed: "<absent-bucket>",
                bucket_of(arn): "<bucket>",
                changed.partition(ABSENT_INFIX)[0]: "<bucket>",
            }
            for name, label in labels.items():
                shape = rf"{NAME_START}{re.escape(name)}{NAME_END}"
                text = re.sub(shape, label, text, flags=re.IGNORECASE)
        return text.replace(self.prefix, "<prefix>")

    def setting(self, key: str) -> str | None:
        return dict(self.settings).get(f"spark.sql.catalog.{self.catalog}.{key}")

    def table_bucket(self) -> str | None:
        arn = self.setting("table_bucket_arn") or self.setting("warehouse") or ""
        return arn if arn.startswith("arn:") and ":bucket/" in arn else None

    def absent_bucket(self) -> str | None:
        arn = self.table_bucket()
        if arn is None:
            return None
        return f"{arn.rpartition(':bucket/')[0]}:bucket/{absent_name(arn, self.prefix)}"

    def clone(self, catalog: str, arn: str) -> dict[str, str]:
        own, real = f"spark.sql.catalog.{self.catalog}", self.table_bucket()
        return {
            f"spark.sql.catalog.{catalog}{key[len(own) :]}": arn if value == real else value
            for key, value in self.settings
            if key == own or key.startswith(f"{own}.")
        }


class Cell(NamedTuple):
    name: str
    catalog: str
    assumption: str
    run: Callable[[Any, Names], list[dict[str, Any]]]


def bucket_of(arn: str) -> str:
    return arn.rpartition(":bucket/")[2]


def absent_name(arn: str, prefix: str) -> str:
    tail = f"{ABSENT_INFIX}{prefix.split('_')[1]}"
    return f"{bucket_of(arn)[: BUCKET_NAME_MAX - len(tail)].rstrip('-')}{tail}"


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
        "s3tables": [
            *(written(name, prefix) for name in NAMES),
            drop_name(prefix),
            f"{prefix}{TOKENS_STEM}",
        ],
        "glue": [capitals_name(prefix), f"{prefix}{VERSIONS_STEM}"],
    }


def answered_by(failure: BaseException, code: str | None) -> str | None:
    if code is not None:
        return "service"
    if not isinstance(failure, PySparkException):
        return "nobody"
    if isinstance(failure, ParseException) or any(mark in str(failure) for mark in OWN_REFUSALS):
        return "repark"
    return None


def refusal(failure: BaseException, names: Names) -> dict[str, Any]:
    text = str(failure)
    lines = [line.strip() for line in text.splitlines() if line.strip()]
    code = getattr(failure, "service_error", None) or service_error(text)
    return {
        "error_type": type(failure).__name__,
        "error_condition": error_condition(failure),
        "service_error": code,
        "answered_by": answered_by(failure, code),
        "error_text": scrubbed(lines[0] if lines else "", names)[:TEXT_CHARS],
    }


NO_REFUSAL = {
    "error_type": None,
    "error_condition": None,
    "service_error": None,
    "answered_by": None,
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


def listing(session: Any, names: Names, space: str | None = None) -> list[str]:
    found = session.sql(f"SHOW TABLES IN {space or names.space()}").collect()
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


def table_version(names: Names, kind: str, name: str, after_create: bool) -> Read:
    timing = {"after_create": after_create, "pause": names.pause, "clock": names.clock}
    if kind == "glue":
        return glue_version_id(names.setting("uri"), names.namespace, name, **timing)
    arn = names.table_bucket() or ""
    own = names.setting("endpoint_url")
    return s3tables_version_token(own, arn, names.namespace, name, **timing)


def unread(failure: BaseException, names: Names) -> dict[str, Any]:
    found = refusal(failure, names)
    if isinstance(failure, NoAnswerError):
        return {**found, "answered_by": "no answer"}
    if isinstance(failure, ServiceAnswerError | NotJsonError):
        return {**found, "answered_by": "service"}
    text = f"the read was not sent: {found['error_text']}"[:TEXT_CHARS]
    return {**found, "answered_by": "not sent", "error_text": text}


def version_read(
    names: Names, cell: str, step: str, kind: str, name: str, after_create: bool, **fields: Any
) -> tuple[dict[str, Any], str | None]:
    statement = scrubbed(f"{kind}:GetTable {names.namespace}.{name}", names)
    record = {"leg": LEG, "cell": cell, "step": step, "statement": statement, **fields}
    try:
        found = table_version(names, kind, name, after_create)
    except Exception as failure:
        failed = {**record, "ok": False, "value": None, "attempts": getattr(failure, "attempts", 1)}
        return {**failed, **unread(failure, names)}, None
    if found.value is None:
        missing = {"answered_by": "service", "error_text": f"no {VERSION_FIELDS[kind]}"}
        lost = {**record, "ok": False, "value": None, "attempts": found.attempts}
        return {**lost, **NO_REFUSAL, **missing}, None
    learned = {**record, "ok": True, "value": found.value, "attempts": found.attempts}
    return {**learned, **NO_REFUSAL}, found.value


def shown_version(value: str | None, kind: str, labels: dict[str, str], place: int) -> str | None:
    if value is None:
        return None
    if kind == "glue" and SHORT_NUMBER.fullmatch(value):
        return value
    word = "id" if kind == "glue" else "token"
    return labels.setdefault(value, f"{word} {place}")


def equal(one: Any, other: Any) -> bool | None:
    return None if one is None or other is None else bool(one == other)


def shares(first: list[Any], second: list[Any]) -> bool | None:
    known = {value for value in first if value is not None}
    if known & {value for value in second if value is not None}:
        return True
    return None if None in (*first, *second) else False


def distinct(values: list[Any]) -> bool | None:
    known = [value for value in values if value is not None]
    if len(set(known)) < len(known):
        return False
    return None if None in values else True


def compared(cell: str, kind: str, seen: list[list[Any]], **fields: Any) -> dict[str, Any]:
    first, second = seen
    if kind == "glue":
        found = {
            "second_starts_as_first": equal(first[0], second[0]),
            "second_shares_an_id": shares(first, second),
        }
    else:
        found = {
            "first_all_distinct": distinct(first),
            "second_all_distinct": distinct(second),
            "second_shares_a_token": shares(first, second),
        }
    record = {"leg": LEG, "cell": cell, "step": "compared", "statement": None, **fields}
    return {**record, "ok": None, "value": None, "compared": found, **NO_REFUSAL}


def lineage_cell(
    session: Any, names: Names, cell: str, stem: str, kind: str
) -> list[dict[str, Any]]:
    text = f"{names.prefix}{stem}"
    table = names.table(text)
    fields = {"table": names.mask(text)}
    shown = f"SHOW TABLES IN {names.space()}"
    first, listed = observe(
        names, cell, "listed before", shown, lambda: listing(session, names), **fields
    )
    known = set(listed or [])
    records = [first]
    word = "id" if kind == "glue" else "token"
    seen: list[list[Any]] = [[], []]
    labels: dict[str, str] = {}
    for step, template, lineage in VERSION_STEPS:
        statement = template.format(table=table)
        records.append(
            noted(names, cell, step, statement, lambda s=statement: done(session, s), **fields)
        )
        if lineage is None:
            continue
        after_create = template == CREATE and records[-1]["ok"] is True
        read = f"{word} after {step}"
        record, value = version_read(names, cell, read, kind, text, after_create, **fields)
        record["value"] = shown_version(value, kind, labels, len(seen[0]) + len(seen[1]) + 1)
        seen[lineage].append(value)
        records.append(record)
    records.append(compared(cell, kind, seen, **fields))
    records.extend(removed(session, names, cell, known, **fields))
    return records


def versions_cell(session: Any, names: Names) -> list[dict[str, Any]]:
    return lineage_cell(session, names, "versions", VERSIONS_STEM, "glue")


def tokens_cell(session: Any, names: Names) -> list[dict[str, Any]]:
    return lineage_cell(session, names, "tokens", TOKENS_STEM, "s3tables")


def registered(session: Any, block: dict[str, str]) -> list[str]:
    if ReparkSession.getActiveSession() is not session:
        raise RuntimeError("the session of the cell is not the active one; nothing is registered")
    builder = ReparkSession.builder
    for key, value in block.items():
        builder = builder.config(key, value)
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        builder.getOrCreate()
    return [
        str(warning.message)
        for warning in caught
        if not issubclass(warning.category, ResourceWarning)
    ]


def spaces(session: Any, names: Names, catalog: str = REFUSED_CATALOG) -> list[str]:
    found = session.sql(f"SHOW NAMESPACES IN {catalog}").collect()
    return sorted(str(row[0]) for row in found if str(row[0]) == names.namespace)


def registration(
    session: Any, names: Names, cell: str, catalog: str, arn: str | None, step: str
) -> dict[str, Any]:
    if arn is None:
        return not_run(names, cell, step, "the table bucket ARN is not known", meant=True)
    statement = f"register the catalog `{catalog}` at the table bucket ARN {arn}"
    block = names.clone(catalog, arn)
    record, notices = observe(
        names, cell, step, statement, lambda: registered(session, block), meant=True
    )
    return {**record, "value": None, "notices": scrubbed_value(notices or [], names)}


def meant(
    names: Names, cell: str, step: str, statement: str, run: Callable[[], Any]
) -> dict[str, Any]:
    return noted(names, cell, step, statement, run, meant=True)


def refused_cell(session: Any, names: Names) -> list[dict[str, Any]]:
    shown = f"SHOW NAMESPACES IN {REFUSED_CATALOG}"
    absent = names.absent_bucket()
    return [
        registration(session, names, "refused", REFUSED_CATALOG, absent, ABSENT_STEP),
        meant(names, "refused", "list the namespaces", shown, lambda: spaces(session, names)),
    ]


def absent_cell(session: Any, names: Names) -> list[dict[str, Any]]:
    space = f"{ABSENT_CATALOG}.{names.namespace}"
    tables, shown = f"SHOW TABLES IN {space}", f"SHOW NAMESPACES IN {NO_ARN_CATALOG}"
    absent = names.absent_bucket()
    return [
        registration(session, names, "absent", ABSENT_CATALOG, absent, ABSENT_STEP),
        meant(names, "absent", LOOKUP_STEP, tables, lambda: listing(session, names, space)),
        registration(session, names, "absent", NO_ARN_CATALOG, NO_ARN, NO_ARN_STEP),
        meant(names, "absent", USE_STEP, shown, lambda: spaces(session, names, NO_ARN_CATALOG)),
    ]


CELLS: tuple[Cell, ...] = (
    Cell(
        "names",
        "s3tables",
        "a table name is [a-z0-9][a-z0-9_]*, anything else is refused with BadRequestException",
        names_cell,
    ),
    Cell("drop", "s3tables", "when a table is deleted, its objects go with it", drop_cell),
    Cell("capitals", "glue", "every lookup folds the name to lower case", capitals_cell),
    Cell(
        "versions",
        "glue",
        "a table dropped and created again under its name starts again at VersionId 0, "
        "and each commit adds 1",
        versions_cell,
    ),
    Cell(
        "tokens",
        "s3tables",
        "each commit gives a new version token, and a table created again never carries "
        "a token of the dropped one",
        tokens_cell,
    ),
    Cell(
        "refused",
        "s3tables",
        "every table bucket ARN names its one bucket, so the namespaces of another are "
        "listed; a refusal by the policy is AccessDeniedException",
        refused_cell,
    ),
    Cell(
        "absent",
        "s3tables",
        "every table bucket ARN names its one bucket, so no bucket is absent; RePark refuses "
        "a string that is no ARN before any request",
        absent_cell,
    ),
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


def stray(record: dict[str, Any]) -> bool:
    by = record.get("answered_by")
    return record.get("ok") is False and (
        by == "nobody" or (by == "repark" and not record.get("meant"))
    )


def reached(record: dict[str, Any]) -> bool:
    if "attempts" in record:
        return False
    answered = record.get("ok") is True and record.get("statement") is not None
    return answered or record.get("answered_by") == "service"


def failures(records: list[dict[str, Any]]) -> list[str]:
    found = []
    for record in records:
        where = f"{record.get('cell')} {record.get('name') or record.get('table') or ''}".strip()
        step = record.get("step")
        if step == "cell error":
            found.append(f"{where}: the cell stopped: {record.get('error_text')}")
            continue
        if step == "left" and not record.get("ok"):
            found.append(f"{where}: what is left is not known: {record.get('error_text')}")
        elif step == "left" and record.get("value"):
            found.append(f"{where}: could not remove {record['value']}")
        if stray(record):
            found.append(f"{where}: {step}: no request left this process: {record['error_text']}")
    for cell in dict.fromkeys(str(record.get("cell")) for record in records):
        if not any(reached(record) for record in records if record.get("cell") == cell):
            found.append(f"{cell}: no step reached the service")
    return found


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
    "versions": (
        *(f"id after {step}" for step, _, lineage in VERSION_STEPS if lineage is not None),
        "compared",
    ),
    "tokens": (
        *(f"token after {step}" for step, _, lineage in VERSION_STEPS if lineage is not None),
        "compared",
    ),
    "refused": (ABSENT_STEP, "list the namespaces"),
    "absent": (ABSENT_STEP, LOOKUP_STEP, NO_ARN_STEP, USE_STEP),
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
    if not_learned(cell, found):
        parts.insert(0, f"{NOT_LEARNED}: {not_learned(cell, found)}")
    if cell in ("refused", "absent"):
        bucket = bucket_answer(found.get((cell, "", ABSENT_STEP), NOT_RUN))
        parts.insert(0, f"the bucket that does not exist: {bucket}")
    return "; ".join(parts)


def summary_markdown(aws: list[dict[str, Any]], stand_in: list[dict[str, Any]]) -> str:
    rows_out, differing, unknown, missing = [], [], [], []
    details = []
    for cell in CELLS:
        ours, theirs = answers(stand_in, cell.name), answers(aws, cell.name)
        if not theirs:
            missing.append(cell.name)
            same = NOT_RUN
        else:
            mine, found = steps_of(stand_in, cell.name), steps_of(aws, cell.name)
            same = sameness(mine, found)
            if same == "no":
                differing.append(cell.name)
            if any(lost(record) for record in found.values()):
                unknown.append(cell.name)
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
        first_line(differing, unknown, missing),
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


def first_line(differing: list[str], unknown: list[str], missing: list[str]) -> str:
    ran = len(CELLS) - len(missing)
    agreeing = ran - len(set(differing) | set(unknown))
    parts = []
    if differing:
        parts.append(
            f"AWS differs from the stand-in on {', '.join(differing)} "
            f"({len(differing)} of {ran} that ran)"
        )
    elif ran and agreeing == ran:
        parts.append(f"AWS answers as the stand-in on all {ran} that ran")
    elif agreeing:
        parts.append(f"AWS answers as the stand-in on {agreeing} of {ran} that ran")
    if unknown:
        parts.append(f"{NOT_LEARNED} on AWS: {', '.join(unknown)}")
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


def live_config() -> dict[str, str]:
    config = glue_catalog_config(SILVER_CATALOG, GLUE_WAREHOUSE)
    arn = os.environ.get("TABLE_BUCKET_ARN")
    if arn:
        config = {**config, **s3tables_catalog_config(S3TABLES_CATALOG, arn)}
    return config


def live_session() -> ReparkSession:
    builder = ReparkSession.builder.appName("stand-in-assumptions")
    for key, value in live_config().items():
        builder = builder.config(key, value)
    session = builder.getOrCreate()
    try:
        assert_glue_scratch_namespace_location(session, GLUE_WAREHOUSE)
    except Exception:
        session.stop()
        raise
    return session


@pytest.fixture(autouse=True)
def _isolate_active_session() -> Iterator[None]:
    yield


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
    settings = tuple(live_config().items())
    names = Names(catalog_name(cell.catalog), ACCEPTANCE_NAMESPACE, run_table_prefix(), settings)
    records = run_cell(cell, session, names)
    print(write_records(records_path, records))
    assert not failures(records), failures(records)
