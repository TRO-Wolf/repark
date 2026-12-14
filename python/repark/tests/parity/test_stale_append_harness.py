from __future__ import annotations

import ast
import inspect
import json
import re
from collections.abc import Iterator
from pathlib import Path
from typing import Any, NoReturn

import pytest
import test_aws_acceptance_stale_append as leg
from _acceptance import (
    ACCEPTANCE_NAMESPACE,
    GLUE_WAREHOUSE,
    LEG_ENV,
    RUN_ATTEMPT_ENV,
    RUN_ID_ENV,
    acceptance_namespace_location,
    run_table_prefix,
)
from _flat_matrix_cells import record_line
from test_aws_acceptance_stale_append import (
    APPENDED,
    CATALOG_KINDS,
    CELLS,
    COLUMNS,
    COMMITTED,
    ENGINES,
    FOREIGN_DELETE,
    MERGE_ON_READ,
    METADATA_LOCATION_ACTION,
    NOT_PERMITTED,
    NOT_RUN,
    RECORDS_NAME,
    SUMMARY_NAME,
    VISIBILITY,
    SparkSides,
    Target,
    error_head,
    make_target,
    masked,
    masked_record,
    probe,
    probe_text,
    read_records,
    rows_text,
    run_catalog,
    run_cell,
    run_visibility,
    table_names,
    values_sql,
    visibility_table,
    write_record,
)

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
LEG_FILE = Path(leg.__file__)
MEASURE_ROOT = run_catalog.__name__
MEASURE_TEST = leg.test_stale_append_cells.__name__
UNDEFINED: list[str] = []
FORMS: dict[str, dict[str, bool]] = {
    "aws": {"LIVE_AWS": True, "LOCAL": False},
    "local": {"LIVE_AWS": False, "LOCAL": True},
}
DRIVES: tuple[tuple[str, str], ...] = (
    *((kind, "aws") for kind in CATALOG_KINDS),
    ("local", "local"),
)
OUTSIDE_CALLS: dict[str, frozenset[str]] = {
    "<module>": frozenset(
        {"Cell", "frozenset", "os.environ.get", "pytest.mark.skipif", "re.compile"}
    ),
    "hadoop_config": frozenset({"str"}),
    "make_target": frozenset(
        {
            *("Target", "hadoop_config", "os.environ.get", "pytest.skip"),
            *("glue_catalog_config", "s3tables_catalog_config", "s3tables_spark_catalog_config"),
        }
    ),
    "local_spark": frozenset(
        {
            *("SparkSession.builder.master", "SparkSession.builder.master().appName"),
            *("builder.config", "builder.getOrCreate", "config.items", "os.environ.get"),
            "session.sparkContext.setLogLevel",
        }
    ),
    "spark_sides": frozenset(
        {"SparkSides", "config.items", "session.conf.set", "spark.newSession"}
    ),
    "warehouse": frozenset({"pytest.fixture", "tmp_path_factory.mktemp"}),
    "spark": frozenset(
        {
            *("_spark_session_for_catalog", "assert_real_buckets_configured", "hadoop_config"),
            *("glue_catalog_config", "s3tables_spark_catalog_config", "local_spark"),
            *("os.environ.get", "pytest.fixture", "pytest.importorskip"),
        }
    ),
    "records_path": frozenset({"pytest.fixture", "tmp_path_factory.getbasetemp"}),
    MEASURE_TEST: frozenset(
        {
            *("pytest.mark.parametrize", "pytest.mark.timeout", "print"),
            *("make_target", "spark_sides", "run_catalog", "read_records", "summary_markdown"),
            *("record.get", "visibility.get"),
            *("(record.get(engine) or {}).get", "(record.get(engine) or {}).get().get"),
        }
    ),
}


class Closed:
    def __init__(self, **fields: Any) -> None:
        vars(self).update(fields)

    def __getattr__(self, name: str) -> NoReturn:
        UNDEFINED.append(f"{type(self).__name__}.{name}")
        raise AttributeError(name)


@pytest.fixture(autouse=True)
def closed_fakes() -> Iterator[None]:
    UNDEFINED.clear()
    yield
    assert UNDEFINED == [], UNDEFINED


def caller_line() -> int:
    frame = inspect.currentframe()
    for _ in range(3):
        frame = frame.f_back if frame else None
    while frame is not None and frame.f_code.co_filename != leg.__file__:
        frame = frame.f_back
    return frame.f_lineno if frame else 0


def fake_frame() -> Closed:
    return Closed(collect=lambda: [FAKE_ROW])


class FakeSpark(Closed):
    def __init__(self, refuse: str = "") -> None:
        self.refuse = refuse
        self.statements: list[str] = []
        self.tables: list[str] = []
        self.namespaces: list[str] = []
        self.lines: set[int] = set()
        self.stopped = False
        self.catalog = Closed(refreshTable=self.refresh_table, getDatabase=self.database)
        self.read = Closed(table=self.read_table)
        self.table = self.read_table
        self.createDataFrame = self.data_frame

    def record(self, sent: list[str], name: str) -> None:
        sent.append(name)
        self.lines.add(caller_line())

    def sql(self, statement: str) -> Closed:
        self.record(self.statements, statement)
        if self.refuse and statement.startswith(self.refuse):
            raise RuntimeError(f"refused: {statement}")
        return fake_frame()

    def refresh_table(self, table: str) -> None:
        self.record(self.tables, table)

    def read_table(self, table: str) -> Closed:
        self.record(self.tables, table)
        return fake_frame()

    def database(self, name: str) -> Closed:
        self.record(self.namespaces, name)
        return Closed(locationUri=acceptance_namespace_location(GLUE_WAREHOUSE))

    def data_frame(self, rows: list[Any], schema: str) -> Closed:
        return Closed(writeTo=self.write_to)

    def write_to(self, table: str) -> Closed:
        self.record(self.tables, table)
        return Closed(append=list)

    def stop(self) -> None:
        self.stopped = True


class FakeReparkBuilder(Closed):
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
    monkeypatch.setattr(leg, "ReparkSession", Closed(builder=builder))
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
    kind: str, form: str, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> tuple[Target, list[dict[str, Any]], dict[str, list[FakeSpark]]]:
    for name, value in FORMS[form].items():
        monkeypatch.setattr(leg, name, value)
    target = scratch_target(kind, monkeypatch, tmp_path)
    for cell in CELLS:
        short = table_names(target, cell, "repark")[1]
        metadata = tmp_path / ACCEPTANCE_NAMESPACE / short / "metadata"
        metadata.mkdir(parents=True)
        (metadata / "v1.metadata.json").write_text("{}", encoding="utf-8")
    builder, sides = fake_repark(monkeypatch), fake_sides()
    written = run_catalog(target, sides, tmp_path / RECORDS_NAME)
    assert UNDEFINED == [], (kind, form, UNDEFINED)
    arms = {
        "repark": builder.sessions,
        "maker": [sides.maker],
        "deleter": [sides.deleter],
        "control": [sides.control],
    }
    return target, written, arms


def module_units(path: Path) -> tuple[ast.Module, dict[str, ast.FunctionDef | ast.ClassDef]]:
    tree = ast.parse(path.read_text(encoding="utf-8"))
    units = {
        node.name: node for node in tree.body if isinstance(node, ast.FunctionDef | ast.ClassDef)
    }
    return tree, units


def referenced(node: ast.AST, units: dict[str, ast.FunctionDef | ast.ClassDef]) -> set[str]:
    names = [item for item in ast.walk(node) if isinstance(item, ast.Name)]
    bound = {item.arg for item in ast.walk(node) if isinstance(item, ast.arg)}
    bound.update(item.id for item in names if not isinstance(item.ctx, ast.Load))
    return {item.id for item in names if item.id in units} - bound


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


def call_key(node: ast.expr) -> str:
    parts: list[str] = []
    while isinstance(node, ast.Call | ast.Attribute):
        if isinstance(node, ast.Call):
            parts.append("()")
            node = node.func
        else:
            parts.append(f".{node.attr}")
            node = node.value
    head = node.id if isinstance(node, ast.Name) else f"({ast.unparse(node)})"
    return head + "".join(reversed(parts))


def call_keys(nodes: list[ast.AST]) -> set[str]:
    return {
        call_key(item.func)
        for node in nodes
        for item in ast.walk(node)
        if isinstance(item, ast.Call)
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


@pytest.mark.parametrize(("kind", "form"), DRIVES)
def test_every_table_the_module_sends_sits_under_the_run_prefix(
    kind: str, form: str, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    target, written, arms = drive_fakes(kind, form, monkeypatch, tmp_path)
    assert [fields["cell"] for fields in written] == [VISIBILITY, *(cell.name for cell in CELLS)]
    assert len(read_records(tmp_path / RECORDS_NAME)) == len(written)
    assert recorded_errors(written) == [], written
    assert len(arms["repark"]) == 2 + len(CELLS) + (kind == "glue"), arms["repark"]
    assert_sent_names(target, arms)
    assert all(session.stopped for session in arms["repark"]), written
    if kind == "local":
        registered = [fields["repark"]["registered"] for fields in written[1:]]
        assert registered == [{"value": "v1.metadata.json", "error": None}] * len(CELLS)


NAMES_TEST = test_every_table_the_module_sends_sits_under_the_run_prefix.__name__


def test_every_send_sits_in_a_function_the_fakes_drive(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    tree, units = module_units(LEG_FILE)
    harness_tree, harness_units = module_units(Path(__file__))
    assert MEASURE_ROOT in driven_units(units | harness_units, NAMES_TEST)
    assert MEASURE_ROOT in referenced(units[MEASURE_TEST], units)
    driven = driven_units(units, MEASURE_ROOT)
    outside = {name: send_lines(node) for name, node in units.items() if name not in driven}
    outside["<module>"] = {
        line for node in tree.body if node not in units.values() for line in send_lines(node)
    }
    outside["<harness>"] = send_lines(harness_tree)
    assert {name: sorted(lines) for name, lines in outside.items() if lines} == {}
    ran: set[int] = set()
    for kind, form in DRIVES:
        (tmp_path / f"{kind}-{form}").mkdir()
        arms = drive_fakes(kind, form, monkeypatch, tmp_path / f"{kind}-{form}")[2]
        ran.update(
            line for sessions in arms.values() for session in sessions for line in session.lines
        )
    sites = {line for name in driven for line in send_lines(units[name])}
    assert sorted(sites - ran) == [], sorted(ran)


def test_code_the_fakes_do_not_drive_makes_only_the_listed_calls() -> None:
    tree, units = module_units(LEG_FILE)
    driven = driven_units(units, MEASURE_ROOT)
    found = {name: call_keys([node]) for name, node in units.items() if name not in driven}
    found["<module>"] = call_keys([node for node in tree.body if node not in units.values()])
    extra = {name: keys - OUTSIDE_CALLS.get(name, frozenset()) for name, keys in found.items()}
    assert {name: sorted(keys) for name, keys in extra.items() if keys} == {}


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
    monkeypatch.setattr(leg, "repark_session", refuse_session)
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
