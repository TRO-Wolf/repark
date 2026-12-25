from __future__ import annotations

import gc
import importlib
import json
import socketserver
import sys
import tempfile
import threading
import warnings
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from urllib.parse import unquote

import pytest
from _acceptance import (
    ACCEPTANCE_NAMESPACE,
    LEG_ENV,
    RUN_ATTEMPT_ENV,
    RUN_ID_ENV,
    S3TABLES_CATALOG,
    SILVER_CATALOG,
    run_table_prefix,
)
from _acceptance_sigv4 import amz_date
from _signed_get_table import glue_request, s3tables_request
from _stand_in_answers import answer
from test_aws_acceptance_stand_in_assumptions import (
    ABSENT_INFIX,
    CELLS,
    NAMES,
    NO_ARN,
    NO_ARN_CATALOG,
    NO_ARN_STEP,
    RECORDS_NAME,
    STORED,
    SUMMARY_NAME,
    USE_STEP,
    Cell,
    Names,
    failures,
    meant,
    read_records,
    registered,
    registration,
    run_cell,
    scrubbed,
    spaces,
    summary_markdown,
    write_records,
)

from repark import ReparkSession
from repark.spark.session import _reset_active_session_for_tests
from repark_parity.icematrix.services import offline

ICEBERG_TESTS = Path(__file__).resolve().parents[1] / "iceberg"
if str(ICEBERG_TESTS) not in sys.path:
    sys.path.append(str(ICEBERG_TESTS))
stand_in = importlib.import_module("_stand_in")
fake = importlib.import_module("_fake_table_service")
STAND_IN_RUN = {RUN_ID_ENV: "0", RUN_ATTEMPT_ENV: "0", LEG_ENV: "si"}
TABLE_BUCKET = "--table-s3"
KINDS = ("s3tables", "glue")
STOPPED = "Cannot call methods on a stopped ReparkSession"
ACCOUNT = "444444444444"
ROLE = "made-up-role"
SESSION_NAME = "made-up-session"
BUCKET_NAME = "made-up-bucket"
MADE_UP_ARN = f"arn:aws:s3tables:us-east-1:{ACCOUNT}:bucket/{BUCKET_NAME}"
SIGNING = {
    "AWS_ACCESS_KEY_ID": "made-up-key",
    "AWS_SECRET_ACCESS_KEY": "made-up-secret",
    "AWS_SESSION_TOKEN": "made-up-token",
    "AWS_REGION": "us-east-2",
}
STAMP = "20261224T120000Z"
BOTOCORE_SIGNATURES = {
    "glue": "1b0e2c1a20cc1f540f11ace6858b100a240a8b039679649893a557097fb19f67",
    "s3tables": "f96b54bda7bce925c0208eecfed041f1d49f77d7889a69af52ac7a626a056ad3",
}
ELSEWHERE_ANSWER = b'{"versionToken": "made-up-elsewhere", "Table": {"VersionId": "7"}}'


class Recording(BaseHTTPRequestHandler):
    received: list[dict[str, str]]

    def handle_any(self) -> None:
        self.received.append({name.lower(): value for name, value in self.headers.items()})
        self.send_response(200)
        self.send_header("Content-Length", str(len(ELSEWHERE_ANSWER)))
        self.end_headers()
        self.wfile.write(ELSEWHERE_ANSWER)

    def log_message(self, *args: Any) -> None:
        return None


for _verb in ("GET", "HEAD", "POST", "PUT", "DELETE"):
    setattr(Recording, f"do_{_verb}", Recording.handle_any)


@contextmanager
def listening() -> Iterator[tuple[str, list[dict[str, str]]]]:
    received: list[dict[str, str]] = []
    handler = type("Listener", (Recording,), {"received": received})
    server = socketserver.ThreadingTCPServer(("127.0.0.2", 0), handler)
    server.daemon_threads = True
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        yield f"http://127.0.0.2:{server.server_address[1]}", received
    finally:
        server.shutdown()
        server.server_close()


def developer_config(path: Path, url: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        f'[default.catalog.devcat]\ntype = "glue"\nwarehouse = "s3://made-up-dev-bucket/wh"\n'
        f'uri = "{url}"\n',
        encoding="utf-8",
    )
    return path


def place_developer_config(
    place: str, root: Path, url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("REPARK_CONFIG", raising=False)
    if place == "named":
        named = developer_config(root / "named" / "repark.toml", url)
        monkeypatch.setenv("REPARK_CONFIG", str(named))
    elif place == "here":
        developer_config(root / "here" / "repark.toml", url)
        monkeypatch.chdir(root / "here")
    else:
        developer_config(root / "home" / ".config" / "repark" / "repark.toml", url)
        monkeypatch.setenv("HOME", str(root / "home"))


def storage_action(command: str, query: dict[str, str]) -> str:
    if command == "GET" and "list-type" in query:
        return "ListObjectsV2"
    if command == "POST" and "delete" in query:
        return "DeleteObjects"
    actions = {
        "GET": "GetObject",
        "HEAD": "HeadObject",
        "PUT": "PutObject",
        "DELETE": "DeleteObject",
    }
    return actions.get(command, f"{command} {sorted(query)}")


class Watching(stand_in.StandInHandler):
    def stored(self, key: str, query: dict[str, str], body: bytes) -> Any:
        bucket = key.split("/")[1]
        where = "table bucket" if bucket.endswith(TABLE_BUCKET) else "warehouse"
        if self.headers.get("Host", "").startswith("localhost"):
            where = f"{where}, the default endpoint"
        self.service.seen.add(f"s3:{storage_action(self.command, query)} ({where})")
        return super().stored(key, query, body)

    def catalog(self, target: str | None, path: str, query: dict[str, str], body: bytes) -> Any:
        start = len(self.service.calls)
        try:
            return super().catalog(target, path, query, body)
        finally:
            if target is not None:
                self.service.seen.add(f"glue:{target.removeprefix('AWSGlue.')}")
            else:
                actions = {action for action, _ in self.service.calls[start:]}
                self.service.seen.update(f"s3tables:{action}" for action in actions)


class Watched(stand_in.StandIn):
    def __init__(self, buckets: Path) -> None:
        super().__init__(buckets)
        self.seen: set[str] = set()
        self.server.RequestHandlerClass = type("Handler", (Watching,), {"service": self})

    def take_seen(self) -> list[str]:
        with self.lock:
            seen, self.seen = sorted(self.seen), set()
            return seen


class Refusing(Watched):
    action = "CreateTable"

    def __init__(self, buckets: Path) -> None:
        super().__init__(buckets)
        self.refuse(self.action, ACCEPTANCE_NAMESPACE)


class Keeping(Refusing):
    action = "DeleteTable"


def made_up_denial(action: str, resource: str) -> str:
    return (
        f"User: arn:aws:sts::{ACCOUNT}:assumed-role/{ROLE}/{SESSION_NAME} is not authorized to "
        f"perform: s3tables:{action} on resource: {resource} because no identity-based policy "
        f"allows the s3tables:{action} action; the role arn:aws:iam::{ACCOUNT}:role/{ROLE} "
        f"of the account {ACCOUNT} has no statement for {resource.rpartition('/')[2]}"
    )


class Denying(Watched):
    def s3tables(self, method: str, path: str, query: dict[str, str], body: bytes) -> Any:
        parts = [unquote(part) for part in path.split("/") if part]
        named = [part for part in parts if part.startswith("arn:") and ABSENT_INFIX in part]
        if named:
            action = "ListNamespaces" if len(parts) == 2 else "GetNamespace"
            self.enter(action, "")
            raise fake.RefusedError(fake.DENIED, made_up_denial(action, named[0]))
        return super().s3tables(method, path, query, body)


class Missing(Watched):
    def s3tables(self, method: str, path: str, query: dict[str, str], body: bytes) -> Any:
        parts = [unquote(part) for part in path.split("/") if part]
        if any(part.startswith("arn:") and ABSENT_INFIX in part for part in parts):
            self.enter("ListNamespaces" if len(parts) == 2 else "GetNamespace", "")
            raise fake.RefusedError("NotFoundException", "The table bucket does not exist.")
        return super().s3tables(method, path, query, body)


def catalog_of(kind: str) -> str:
    return S3TABLES_CATALOG if kind == "s3tables" else SILVER_CATALOG


def prepare(service: Any, kind: str) -> None:
    service.namespaces[ACCEPTANCE_NAMESPACE] = {}
    if kind == "glue":
        home = f"s3://{stand_in.BUCKET}/{ACCEPTANCE_NAMESPACE}"
        service.databases[ACCEPTANCE_NAMESPACE] = {
            "Name": ACCEPTANCE_NAMESPACE,
            "LocationUri": home,
        }


def stand_in_settings(service: Any, kind: str, arn: str | None = None) -> dict[str, str]:
    settings = stand_in.catalog_settings(service, kind, catalog_of(kind))
    if arn is not None:
        settings[f"spark.sql.catalog.{catalog_of(kind)}.table_bucket_arn"] = arn
    return settings


def stand_in_session(service: Any, kind: str, settings: dict[str, str]) -> ReparkSession:
    builder = (
        ReparkSession.builder.appName("stand-in-assumptions")
        .config("spark.hadoop.fs.s3a.endpoint", service.url)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.access.key", "key")
        .config("spark.hadoop.fs.s3a.secret.key", "secret")
    )
    for key, value in settings.items():
        builder = builder.config(key, value)
    return builder.getOrCreate()


def unpaused(seconds: float) -> None:
    return None


def stand_in_names(
    kind: str,
    settings: dict[str, str] | None = None,
    pause: Callable[[float], None] = unpaused,
    clock: Callable[[], str] = amz_date,
) -> Names:
    prefix = run_table_prefix(STAND_IN_RUN)
    shown = tuple((settings or {}).items())
    return Names(catalog_of(kind), ACCEPTANCE_NAMESPACE, prefix, shown, pause, clock)


def run_on_stand_in(
    root: Path,
    kind: str,
    cells: list[Cell],
    service_type: type = Watched,
    arn: str | None = None,
    stop: bool = False,
    pause: Callable[[float], None] = unpaused,
    clock: Callable[[], str] = amz_date,
) -> tuple[list[dict[str, Any]], dict[str, list[str]], Any]:
    service = service_type(root / kind)
    records: list[dict[str, Any]] = []
    requests: dict[str, list[str]] = {}
    try:
        prepare(service, kind)
        with offline(service):
            settings = stand_in_settings(service, kind, arn)
            session = stand_in_session(service, kind, settings)
            requests[f"session on {kind}"] = service.take_seen()
            if stop:
                _reset_active_session_for_tests()
            for cell in cells:
                service.take_seen()
                names = stand_in_names(kind, settings, pause, clock)
                records.extend(run_cell(cell, session, names))
                requests[cell.name] = service.take_seen()
            session.stop()
    finally:
        _reset_active_session_for_tests()
        service.close()
    return records, requests, service


def stand_in_run(root: Path) -> dict[str, Any]:
    records: list[dict[str, Any]] = []
    requests: dict[str, list[str]] = {}
    for kind in KINDS:
        cells = [cell for cell in CELLS if cell.catalog == kind]
        found, asked, service = run_on_stand_in(root, kind, cells)
        assert service.unknown == [], service.unknown
        records.extend(found)
        requests.update(asked)
    return {"records": records, "requests": requests}


def write_stored(root: Path) -> None:
    observed = stand_in_run(root)
    STORED.write_text(json.dumps(observed, indent=1, sort_keys=True) + "\n", encoding="utf-8")


@pytest.fixture(scope="module")
def observed(tmp_path_factory: pytest.TempPathFactory) -> dict[str, Any]:
    return stand_in_run(tmp_path_factory.mktemp("stand-in"))


def found_answers(observed: dict[str, Any]) -> dict[tuple[str, str, str], str]:
    return {
        (record["cell"], record.get("name", ""), record["step"]): answer(record)
        for record in observed["records"]
    }


def test_the_cells_answer_on_the_stand_in_as_recorded(observed: dict[str, Any]) -> None:
    stored = json.loads(STORED.read_text(encoding="utf-8"))
    assert observed["records"] == stored["records"]
    assert observed["requests"] == stored["requests"]


def test_every_cell_runs_to_its_end_and_removes_what_it_made(observed: dict[str, Any]) -> None:
    assert failures(observed["records"]) == []
    assert {record["cell"] for record in observed["records"]} == {cell.name for cell in CELLS}
    left = [record for record in observed["records"] if record["step"] == "left"]
    assert {record["cell"] for record in left} == {
        "names",
        "drop",
        "capitals",
        "versions",
        "tokens",
    }
    assert all(record["ok"] and record["value"] == [] for record in left)


def test_no_cell_lists_a_table_bucket(observed: dict[str, Any]) -> None:
    sent = [request for found in observed["requests"].values() for request in found]
    assert not [request for request in sent if "ListObjectsV2 (table bucket" in request]


def test_the_stand_in_answers_the_assumptions_as_its_design_says(
    observed: dict[str, Any],
) -> None:
    found = found_answers(observed)
    taken = {"control", "leading digit", "trailing underscore", "255 bytes"}
    for name in NAMES:
        expected = "ok" if name.label in taken else "refused: BadRequestException"
        assert found[("names", name.label, "create")] == expected, name.label
    assert found[("drop", "", "read the metadata file before the drop")] == "ok [[1]]"
    assert found[("drop", "", "read the metadata file after the drop")] == "refused: NoSuchBucket"
    assert found[("drop", "", "location again")] == "same location as before: False"
    assert found[("capitals", "", "show")] == "in lower case"
    assert found[("capitals", "", "describe in lower case")] == 'ok [["id", "int"]]'
    ids = ["create", "insert 1", "insert 2", "create again", "insert again"]
    assert [found[("versions", "", f"id after {step}")] for step in ids] == [
        f"ok {json.dumps(value)}" for value in ("0", "1", "2", "0", "1")
    ]
    assert found[("versions", "", "compared")] == (
        "second_shares_an_id: True; second_starts_as_first: True"
    )
    assert [found[("tokens", "", f"token after {step}")] for step in ids] == [
        f"ok {json.dumps(f'token {number}')}" for number in range(1, 6)
    ]
    assert found[("tokens", "", "compared")] == (
        "first_all_distinct: True; second_all_distinct: True; second_shares_a_token: False"
    )
    assert found[("refused", "", "register at the absent bucket")] == "ok"
    assert found[("refused", "", "list the namespaces")] == f'ok ["{ACCEPTANCE_NAMESPACE}"]'
    assert found[("absent", "", "look up the namespace")] == "ok []"
    assert found[("absent", "", NO_ARN_STEP)] == (
        "refused: IllegalArgumentException, by RePark before any request"
    )
    assert found[("absent", "", USE_STEP)] == (
        "refused: AnalysisException, by RePark before any request"
    )


def test_the_summary_of_the_stand_in_against_itself_names_no_difference(
    observed: dict[str, Any],
) -> None:
    summary = summary_markdown(observed["records"], observed["records"])
    first, *rest = summary.splitlines()
    assert first == "## Stand-in assumptions: AWS answers as the stand-in on all 7 that ran"
    assert "No step differs." in rest
    rows = [line for line in rest if line.startswith("| ") and line.endswith(" | yes |")]
    assert [line.split(" | ")[0].removeprefix("| ") for line in rows] == [c.name for c in CELLS]
    assert "the bucket that does not exist: listed" in summary


def test_a_different_answer_on_aws_is_named_in_the_first_line(observed: dict[str, Any]) -> None:
    aws = [dict(record) for record in observed["records"] if record["cell"] != "drop"]
    for record in aws:
        if record.get("name") == "capital" and record["step"] == "create":
            record.update(ok=True, service_error=None, error_type=None)
        if record["step"] == "register at the absent bucket":
            record.update(ok=False, service_error="AccessDeniedException")
    first, *rest = summary_markdown(aws, observed["records"]).splitlines()
    assert first == (
        "## Stand-in assumptions: AWS differs from the stand-in on names, refused, absent "
        "(3 of 6 that ran); not run on AWS: drop"
    )
    assert "| names | capital | create | refused: BadRequestException | ok |" in rest
    refused = next(line for line in rest if line.startswith("| refused | S3 Tables |"))
    assert "| the bucket that does not exist: refused; " in refused
    assert refused.endswith(" | no |")


def test_the_job_writes_the_records_and_prints_the_summary_from_them(
    observed: dict[str, Any], tmp_path: Path
) -> None:
    path = tmp_path / RECORDS_NAME
    for cell in dict.fromkeys(record["cell"] for record in observed["records"]):
        summary = write_records(path, [r for r in observed["records"] if r["cell"] == cell])
    assert read_records(path) == observed["records"]
    assert (tmp_path / SUMMARY_NAME).read_text(encoding="utf-8") == summary
    assert summary.splitlines()[0].endswith("AWS answers as the stand-in on all 7 that ran")


def test_an_error_text_keeps_no_endpoint_bucket_id_or_run_prefix() -> None:
    names = stand_in_names("s3tables")
    text = (
        f"uri: http://localhost:4321/0a1b2c--table-s3/metadata/{names.prefix}x, "
        'request_id: "Q2W3E4", extras: Some({"aws_request_id": "77aa-bb"}), '
        "file 01234567-89ab-cdef-0123-456789abcdef.metadata.json in s3://some-bucket/key"
    )
    assert scrubbed(text, names) == (
        "uri: <endpoint>/<bucket>--table-s3/metadata/<prefix>x, "
        'request_id: "<id>", extras: Some({"aws_request_id": "<id>"}), '
        "file <uuid>.metadata.json in s3://<bucket>/key"
    )


def test_a_refusal_by_the_policy_is_recorded_and_the_cell_goes_on(tmp_path: Path) -> None:
    names = [cell for cell in CELLS if cell.name == "names"]
    records, _, _ = run_on_stand_in(tmp_path, "s3tables", names, Refusing)
    creates = [record for record in records if record["step"] == "create"]
    assert len(creates) == len(NAMES)
    assert {record["service_error"] for record in creates} == {"AccessDeniedException"}
    assert {record["answered_by"] for record in creates} == {"service"}
    assert {record["step"] for record in records} == {"listed before", "create", "show"}
    assert failures(records) == []


def test_a_table_the_cell_cannot_drop_fails_the_cell(tmp_path: Path) -> None:
    drop = [cell for cell in CELLS if cell.name == "drop"]
    records, _, _ = run_on_stand_in(tmp_path, "s3tables", drop, Keeping)
    assert failures(records) == ["drop <prefix>drop: could not remove ['<prefix>drop']"]


@pytest.mark.parametrize("kind", KINDS)
def test_a_cell_whose_session_is_stopped_fails_and_says_so(kind: str, tmp_path: Path) -> None:
    cells = [cell for cell in CELLS if cell.catalog == kind]
    records, requests, _ = run_on_stand_in(tmp_path, kind, cells, stop=True)
    found = failures(records)
    for cell in cells:
        ours = [line for line in found if line.startswith((f"{cell.name} ", f"{cell.name}:"))]
        assert [line for line in ours if "no request left this process" in line], cell.name
        assert [line for line in ours if STOPPED in line], cell.name
    reads = {"glue:GetTable", "s3tables:GetTable"}
    assert not [request for cell in cells for request in set(requests[cell.name]) - reads]


def test_the_refusal_cells_create_nothing(observed: dict[str, Any]) -> None:
    ours = [record for record in observed["records"] if record["cell"] in ("refused", "absent")]
    assert ours and not [r for r in ours if (r["statement"] or "").upper().startswith("CREATE")]
    sent = {request for cell in ("refused", "absent") for request in observed["requests"][cell]}
    assert sent == {"s3tables:GetNamespace", "s3tables:ListNamespaces", "s3tables:ListTables"}


def test_a_string_that_is_no_arn_is_refused_by_repark_before_any_request(tmp_path: Path) -> None:
    service = Watched(tmp_path / "s3tables")
    try:
        prepare(service, "s3tables")
        with offline(service):
            settings = stand_in_settings(service, "s3tables")
            session = stand_in_session(service, "s3tables", settings)
            names = stand_in_names("s3tables", settings)
            service.take_seen()
            shown = f"SHOW NAMESPACES IN {NO_ARN_CATALOG}"
            records = [
                registration(session, names, "absent", NO_ARN_CATALOG, NO_ARN, NO_ARN_STEP),
                meant(
                    names, "absent", USE_STEP, shown, lambda: spaces(session, names, NO_ARN_CATALOG)
                ),
            ]
            assert service.take_seen() == []
            session.stop()
    finally:
        _reset_active_session_for_tests()
        service.close()
    assert [record["answered_by"] for record in records] == ["repark", "repark"]
    assert "must be an S3 Tables table-bucket ARN" in records[0]["error_text"]


def test_a_denial_leaves_nothing_of_the_account_in_records_summary_or_failures(
    tmp_path: Path,
) -> None:
    cells = [cell for cell in CELLS if cell.name in ("refused", "absent")]
    records, requests, _ = run_on_stand_in(tmp_path, "s3tables", cells, Denying, MADE_UP_ARN)
    path = tmp_path / RECORDS_NAME
    summary = write_records(path, records)
    written = (path.read_text(encoding="utf-8"), summary, "\n".join(failures(records)))
    for value in (ACCOUNT, ROLE, SESSION_NAME, BUCKET_NAME):
        assert not [text for text in written if value in text], value
    notices = [notice for record in records for notice in record.get("notices", [])]
    assert len(notices) == 2
    assert all("AccessDeniedException: User: <sts-arn>" in notice for notice in notices)
    assert all(notice.endswith("has no statement for <absent-bucket>") for notice in notices)
    assert all("of the account <ACCOUNT> has" in notice for notice in notices)
    refused = [record for record in records if record["service_error"]]
    assert {record["service_error"] for record in refused} == {"AccessDeniedException"}
    assert failures(records) == []
    assert requests["refused"] == ["s3tables:ListNamespaces"]
    assert requests["absent"] == ["s3tables:GetNamespace", "s3tables:ListNamespaces"]


@pytest.mark.parametrize(("service_type", "answer"), [(Denying, "refused"), (Missing, "absent")])
def test_the_summary_says_whether_the_changed_bucket_was_refused_or_absent(
    tmp_path: Path, service_type: type[Watched], answer: str
) -> None:
    cells = [cell for cell in CELLS if cell.name in ("refused", "absent")]
    records, requests, _ = run_on_stand_in(tmp_path, "s3tables", cells, service_type, MADE_UP_ARN)
    summary = write_records(tmp_path / RECORDS_NAME, records)
    heads = ("| refused | S3 Tables |", "| absent | S3 Tables |")
    rows = [line for line in summary.splitlines() if line.startswith(heads)]
    assert len(rows) == 2
    assert all(f"| the bucket that does not exist: {answer}; " in row for row in rows), rows
    assert failures(records) == []
    made = [record for record in records if record["ok"] and "CREATE" in str(record["statement"])]
    assert made == []
    assert set(requests["refused"]) | set(requests["absent"]) <= {
        "s3tables:GetNamespace",
        "s3tables:ListNamespaces",
    }


@pytest.mark.parametrize("place", ["named", "here", "home"])
@pytest.mark.parametrize("kind", KINDS)
def test_a_developer_config_file_is_not_followed(
    kind: str, place: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ours = [cell for cell in CELLS if cell.name in ("versions", "tokens")]
    with listening() as (url, received):
        place_developer_config(place, tmp_path, url, monkeypatch)
        records, _, _ = run_on_stand_in(tmp_path, kind, [c for c in ours if c.catalog == kind])
    assert received == []
    assert failures(records) == []


def test_the_signed_get_table_signs_as_botocore_does(monkeypatch: pytest.MonkeyPatch) -> None:
    for key in ("AWS_ENDPOINT_URL", "AWS_ENDPOINT_URL_GLUE", "AWS_ENDPOINT_URL_S3TABLES"):
        monkeypatch.delenv(key, raising=False)
    for key, value in SIGNING.items():
        monkeypatch.setenv(key, value)
    prefix = run_table_prefix(STAND_IN_RUN)
    arn = MADE_UP_ARN.replace("us-east-1", SIGNING["AWS_REGION"])
    glue = glue_request(None, ACCEPTANCE_NAMESPACE, f"{prefix}versions", STAMP)
    tables = s3tables_request(None, arn, ACCEPTANCE_NAMESPACE, f"{prefix}tokens", STAMP)
    assert glue.full_url == "https://glue.us-east-2.amazonaws.com/"
    assert tables.full_url.startswith("https://s3tables.us-east-2.amazonaws.com/get-table?name=")
    for service, request in (("glue", glue), ("s3tables", tables)):
        shown = request.get_header("Authorization") or ""
        assert shown.endswith(f"Signature={BOTOCORE_SIGNATURES[service]}"), service
        assert f"/{STAMP[:8]}/us-east-2/{service}/aws4_request, " in shown


LEAKING_SESSION = "the session of the leaking builder"
OWN_NOTICE = "a notice of RePark"
LATER_NOTICE = "a notice of RePark about a later release"


def leak_then_notice() -> str:
    tempfile.TemporaryDirectory()
    gc.collect()
    warnings.warn(OWN_NOTICE, UserWarning, stacklevel=1)
    warnings.warn(LATER_NOTICE, FutureWarning, stacklevel=1)
    return LEAKING_SESSION


def test_a_directory_the_garbage_collector_removes_is_not_a_notice(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    with warnings.catch_warnings(record=True) as raised:
        warnings.simplefilter("always")
        leak_then_notice()
    *collected, own, later = [warning.category for warning in raised]
    assert (own, later) == (UserWarning, FutureWarning)
    assert set(collected) == {ResourceWarning}
    sessions = SimpleNamespace(
        builder=SimpleNamespace(getOrCreate=leak_then_notice),
        getActiveSession=lambda: LEAKING_SESSION,
    )
    monkeypatch.setattr(f"{registered.__module__}.ReparkSession", sessions)
    assert registered(LEAKING_SESSION, {}) == [OWN_NOTICE, LATER_NOTICE]


if __name__ == "__main__":
    write_stored(Path(sys.argv[1]))
