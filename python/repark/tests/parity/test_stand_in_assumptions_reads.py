from __future__ import annotations

import json
import socket
import socketserver
import threading
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import _signed_get_table as reader
import pytest
from _acceptance import ACCEPTANCE_NAMESPACE
from _acceptance_sigv4 import Credentials
from _stand_in_answers import answer
from test_aws_acceptance_stand_in_assumptions import (
    CELLS,
    Cell,
    failures,
    run_cell,
    stored_records,
    summary_markdown,
)
from test_stand_in_assumptions_local import (
    SIGNING,
    Watched,
    Watching,
    listening,
    prepare,
    run_on_stand_in,
    stand_in,
    stand_in_names,
    stand_in_settings,
)

from repark.errors import AnalysisException
from repark_parity.icematrix.services import offline

READER = "Python-urllib"
GLUE_JSON = "application/x-amz-json-1.1"
LINEAGE = {"glue": "versions", "s3tables": "tokens"}
SLOW_SECONDS = 0.5
NOT_TLS = b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n"
STAMPS = [f"20261224T1200{second:02d}Z" for second in range(30)]


class Scripted(Watching):
    def handle_any(self) -> None:
        self.fault = ""
        if self.headers.get("User-Agent", "").startswith(READER):
            self.service.dates.append(self.headers.get("X-Amz-Date", ""))
            self.service.signatures.append(self.headers.get("Authorization", ""))
            self.fault = self.service.left.pop(0) if self.service.left else ""
        if self.fault in ("close", "slow"):
            self.rfile.read(int(self.headers.get("Content-Length") or 0))
            time.sleep(SLOW_SECONDS if self.fault == "slow" else 0)
            self.close_connection = True
            return
        super().handle_any()

    def catalog(self, target: str | None, path: str, query: dict[str, str], body: bytes) -> Any:
        found = super().catalog(target, path, query, body)
        return faulty_reply(self.fault, target is not None, found, self.service)


for _verb in ("GET", "HEAD", "POST", "PUT", "DELETE"):
    setattr(Scripted, f"do_{_verb}", Scripted.handle_any)


def refused(status: int, glue: bool, code: str, message: str) -> Any:
    if glue:
        sent = json.dumps({"__type": code, "Message": message}).encode()
        return stand_in.Reply(status, {"Content-Type": GLUE_JSON}, sent)
    headers = {"Content-Type": "application/json", "x-amzn-ErrorType": code}
    return stand_in.Reply(status, headers, json.dumps({"message": message}).encode())


def faulty_reply(fault: str, glue: bool, found: Any, service: Any) -> Any:
    if fault == "absent":
        code = "EntityNotFoundException" if glue else "NotFoundException"
        return refused(400 if glue else 404, glue, code, "made-up: not there yet")
    if fault == "throttle":
        code = "ThrottlingException" if glue else "TooManyRequestsException"
        return refused(400 if glue else 429, glue, code, "Rate exceeded")
    if fault == "unavailable":
        return refused(503, glue, "ServiceUnavailableException", "made-up: try again later")
    if fault == "html":
        return stand_in.Reply(200, {"Content-Type": "text/html"}, b"<html>made-up page</html>")
    if fault.startswith("redirect"):
        return stand_in.Reply(int(fault.split()[1]), {"Location": service.elsewhere}, b"")
    if fault == "no version":
        sent = json.loads(found.body)
        sent["Table"].pop("VersionId", None)
        return stand_in.Reply(found.status, found.headers, json.dumps(sent).encode())
    return found


class Faulty(Watched):
    faults: tuple[str, ...] = ()
    elsewhere = ""

    def __init__(self, buckets: Path) -> None:
        super().__init__(buckets)
        self.left = list(self.faults)
        self.dates: list[str] = []
        self.signatures: list[str] = []
        self.server.RequestHandlerClass = type("Handler", (Scripted,), {"service": self})


def faulty(*faults: str, elsewhere: str = "") -> type[Faulty]:
    return type("Faulty", (Faulty,), {"faults": faults, "elsewhere": elsewhere})


class NotTls(socketserver.BaseRequestHandler):
    def handle(self) -> None:
        self.request.recv(65536)
        self.request.sendall(NOT_TLS)


@pytest.fixture
def not_tls() -> Iterator[str]:
    server = socketserver.TCPServer(("127.0.0.1", 0), NotTls)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        yield f"https://127.0.0.1:{server.server_address[1]}"
    finally:
        server.shutdown()
        server.server_close()


def lineage(kind: str) -> Cell:
    return next(cell for cell in CELLS if cell.name == LINEAGE[kind])


def reads(records: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [record for record in records if record["step"].startswith(("id after", "token after"))]


def step(records: list[dict[str, Any]], name: str) -> dict[str, Any]:
    return next(record for record in records if record["step"] == name)


def aws_column(records: list[dict[str, Any]], cell: str) -> str:
    summary = summary_markdown(records, stored_records())
    row = next(line for line in summary.splitlines() if line.startswith(f"| {cell} | "))
    return row.split(" | ")[4]


@pytest.mark.parametrize("status", [302, 307])
@pytest.mark.parametrize("kind", ["glue", "s3tables"])
def test_a_redirect_is_an_answer_and_no_header_reaches_the_other_host(
    tmp_path: Path, kind: str, status: int
) -> None:
    cell = lineage(kind)
    with listening() as (url, received):
        scripted = faulty(f"redirect {status}", elsewhere=f"{url}/elsewhere")
        records, _, _ = run_on_stand_in(tmp_path, kind, [cell], scripted)
    assert received == []
    first = reads(records)[0]
    assert (first["service_error"], first["answered_by"]) == (f"HTTP {status}", "service")
    assert first["error_text"] == f"the service answered HTTP {status}: a redirect, not followed"
    assert first["attempts"] == 1
    assert answer(first) == f"not learned: HTTP {status}"
    assert failures(records) == []


PERSISTENT = [
    ("glue", "close", "no answer came: the connection was closed"),
    ("s3tables", "close", "no answer came: the connection was closed"),
    ("glue", "throttle", "ThrottlingException"),
    ("s3tables", "throttle", "TooManyRequestsException"),
    ("glue", "unavailable", "ServiceUnavailableException"),
    ("s3tables", "unavailable", "ServiceUnavailableException"),
    ("glue", "html", "the answer was no JSON object: HTTP 200"),
    ("s3tables", "html", "the answer was no JSON object: HTTP 200"),
    ("glue", "absent", "EntityNotFoundException"),
    ("s3tables", "absent", "NotFoundException"),
]


@pytest.mark.parametrize(("kind", "fault", "shown"), PERSISTENT)
def test_a_read_that_never_gets_its_answer_is_not_learned_and_the_cell_stays_green(
    tmp_path: Path, kind: str, fault: str, shown: str
) -> None:
    waits: list[float] = []
    cell = lineage(kind)
    records, _, _ = run_on_stand_in(
        tmp_path, kind, [cell], faulty(*[fault] * 4), pause=waits.append
    )
    first = reads(records)[0]
    assert answer(first) == f"not learned: {shown} after 4 attempts"
    assert first["attempts"] == 4 and first["ok"] is False
    assert "no request left this process" not in json.dumps(records)
    assert waits == [1.0, 2.0, 4.0]
    assert [record["ok"] for record in reads(records)[1:]] == [True] * 4
    assert answer(step(records, "compared")).startswith("not learned: ")
    assert aws_column(records, cell.name).startswith("not learned: ")
    assert failures(records) == []


@pytest.mark.parametrize("fault", ["close", "throttle", "unavailable", "html", "absent"])
@pytest.mark.parametrize("kind", ["glue", "s3tables"])
def test_a_read_is_tried_again_signed_afresh_after_a_growing_pause(
    tmp_path: Path, kind: str, fault: str
) -> None:
    waits: list[float] = []
    stamps = iter(STAMPS)
    cell = lineage(kind)
    records, _, service = run_on_stand_in(
        tmp_path,
        kind,
        [cell],
        faulty(fault, fault, fault),
        pause=waits.append,
        clock=lambda: next(stamps),
    )
    first = reads(records)[0]
    assert (first["ok"], first["attempts"]) == (True, 4)
    assert waits == [1.0, 2.0, 4.0]
    assert service.dates[:4] == STAMPS[:4]
    assert len(set(service.signatures[:4])) == 4
    assert [record["ok"] for record in reads(records)] == [True] * 5
    stored = next(r for r in stored_records() if r["cell"] == cell.name and r["step"] == "compared")
    assert step(records, "compared")["compared"] == stored["compared"]
    assert failures(records) == []


def test_only_a_not_found_directly_after_a_create_is_tried_again(tmp_path: Path) -> None:
    waits: list[float] = []
    records, _, _ = run_on_stand_in(
        tmp_path, "glue", [lineage("glue")], faulty("", "absent"), pause=waits.append
    )
    second = reads(records)[1]
    assert (second["step"], second["attempts"]) == ("id after insert 1", 1)
    assert answer(second) == "not learned: EntityNotFoundException"
    assert waits == []
    assert failures(records) == []


def test_a_read_that_times_out_is_named_a_timeout(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(reader, "SERVICE_SECONDS", 0.1)
    records, _, _ = run_on_stand_in(
        tmp_path, "s3tables", [lineage("s3tables")], faulty(*["slow"] * 4), pause=lambda _: None
    )
    first = reads(records)[0]
    assert answer(first) == "not learned: no answer came: a timeout after 4 attempts"
    assert failures(records) == []


@pytest.fixture
def signing(monkeypatch: pytest.MonkeyPatch) -> None:
    for key in ("AWS_ENDPOINT_URL", "AWS_ENDPOINT_URL_GLUE", "AWS_ENDPOINT_URL_S3TABLES"):
        monkeypatch.delenv(key, raising=False)
    for key, value in SIGNING.items():
        monkeypatch.setenv(key, value)


def closed_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return int(probe.getsockname()[1])


def unresolved(host: str, *args: Any, **kwargs: Any) -> Any:
    raise socket.gaierror(socket.EAI_NONAME, f"made-up: {host} does not resolve")


@pytest.mark.usefixtures("signing")
@pytest.mark.parametrize(
    ("where", "shown"),
    [
        ("tls", "no answer came: a TLS error"),
        ("refused", "no answer came: the connection was refused"),
        ("dns", "no answer came: the host name did not resolve"),
    ],
)
def test_a_tls_dns_or_connection_error_is_tried_again_and_named(
    monkeypatch: pytest.MonkeyPatch, not_tls: str, where: str, shown: str
) -> None:
    own = {
        "tls": not_tls,
        "refused": f"http://127.0.0.1:{closed_port()}",
        "dns": "http://made-up-host.invalid:80",
    }[where]
    if where == "dns":
        monkeypatch.setattr(socket, "getaddrinfo", unresolved)
    waits: list[float] = []
    with pytest.raises(reader.NoAnswerError) as raised:
        reader.glue_version_id(own, ACCEPTANCE_NAMESPACE, "made-up-table", pause=waits.append)
    assert str(raised.value) == shown
    assert raised.value.attempts == 4 and waits == [1.0, 2.0, 4.0]


def test_a_glue_answer_without_a_version_id_is_a_service_answer(tmp_path: Path) -> None:
    records, _, _ = run_on_stand_in(
        tmp_path, "glue", [lineage("glue")], faulty(*["no version"] * 5)
    )
    for read in reads(records):
        assert (read["ok"], read["answered_by"], read["error_text"]) == (
            False,
            "service",
            "no VersionId",
        )
        assert answer(read) == "not learned: no VersionId"
    assert answer(step(records, "compared")) == (
        "not learned: second_shares_an_id, second_starts_as_first"
    )
    assert failures(records) == []


class Planless:
    def sql(self, statement: str) -> Any:
        raise AnalysisException(f"Error during planning: made-up refusal of {statement[:4]}")


def test_a_cell_whose_statements_reach_no_service_fails_though_its_reads_do(
    tmp_path: Path,
) -> None:
    service = Watched(tmp_path / "glue")
    try:
        prepare(service, "glue")
        with offline(service):
            names = stand_in_names("glue", stand_in_settings(service, "glue"))
            records = run_cell(lineage("glue"), Planless(), names)
            seen = service.take_seen()
    finally:
        service.close()
    assert seen == ["glue:GetTable"]
    assert "versions: no step reached the service" in failures(records)


def test_the_signing_credentials_keep_their_secret_and_token_out_of_a_repr() -> None:
    secret, token = f"made-up-secret-{'x' * 8}", f"made-up-token-{'y' * 8}"
    shown = repr(Credentials("made-up-key", secret, token))
    assert secret not in shown and token not in shown
