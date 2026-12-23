from __future__ import annotations

import importlib
import json
import sys
from pathlib import Path
from typing import Any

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
from test_aws_acceptance_stand_in_assumptions import (
    CELLS,
    NAMES,
    RECORDS_NAME,
    STORED,
    SUMMARY_NAME,
    Cell,
    Names,
    answer,
    failures,
    read_records,
    run_cell,
    scrubbed,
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
STAND_IN_RUN = {RUN_ID_ENV: "0", RUN_ATTEMPT_ENV: "0", LEG_ENV: "si"}
TABLE_BUCKET = "--table-s3"
KINDS = ("s3tables", "glue")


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


def stand_in_session(service: Any, kind: str) -> ReparkSession:
    builder = (
        ReparkSession.builder.appName("stand-in-assumptions")
        .config("spark.hadoop.fs.s3a.endpoint", service.url)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.access.key", "key")
        .config("spark.hadoop.fs.s3a.secret.key", "secret")
    )
    for key, value in stand_in.catalog_settings(service, kind, catalog_of(kind)).items():
        builder = builder.config(key, value)
    return builder.getOrCreate()


def stand_in_names(kind: str) -> Names:
    return Names(catalog_of(kind), ACCEPTANCE_NAMESPACE, run_table_prefix(STAND_IN_RUN))


def run_on_stand_in(
    root: Path, kind: str, cells: list[Cell], service_type: type = Watched
) -> tuple[list[dict[str, Any]], dict[str, list[str]], Any]:
    service = service_type(root / kind)
    records: list[dict[str, Any]] = []
    requests: dict[str, list[str]] = {}
    try:
        prepare(service, kind)
        with offline(service):
            session = stand_in_session(service, kind)
            requests[f"session on {kind}"] = service.take_seen()
            for cell in cells:
                service.take_seen()
                records.extend(run_cell(cell, session, stand_in_names(kind)))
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


def test_the_three_cells_answer_on_the_stand_in_as_recorded(observed: dict[str, Any]) -> None:
    stored = json.loads(STORED.read_text(encoding="utf-8"))
    assert observed["records"] == stored["records"]
    assert observed["requests"] == stored["requests"]


def test_every_cell_runs_to_its_end_and_removes_what_it_made(observed: dict[str, Any]) -> None:
    assert failures(observed["records"]) == []
    assert {record["cell"] for record in observed["records"]} == {cell.name for cell in CELLS}
    left = [record for record in observed["records"] if record["step"] == "left"]
    assert left and all(record["ok"] and record["value"] == [] for record in left)


def test_no_cell_lists_a_table_bucket(observed: dict[str, Any]) -> None:
    sent = [request for found in observed["requests"].values() for request in found]
    assert not [request for request in sent if "ListObjectsV2 (table bucket" in request]


def test_the_stand_in_answers_the_three_assumptions_as_its_design_says(
    observed: dict[str, Any],
) -> None:
    found = {
        (record["cell"], record.get("name", ""), record["step"]): answer(record)
        for record in observed["records"]
    }
    taken = {"control", "leading digit", "trailing underscore", "255 bytes"}
    for name in NAMES:
        expected = "ok" if name.label in taken else "refused: BadRequestException"
        assert found[("names", name.label, "create")] == expected, name.label
    assert found[("drop", "", "read the metadata file before the drop")] == "ok [[1]]"
    assert found[("drop", "", "read the metadata file after the drop")] == "refused: NoSuchBucket"
    assert found[("drop", "", "location again")] == "same location as before: False"
    assert found[("capitals", "", "show")] == "in lower case"
    assert found[("capitals", "", "describe in lower case")] == 'ok [["id", "int"]]'


def test_the_summary_of_the_stand_in_against_itself_names_no_difference(
    observed: dict[str, Any],
) -> None:
    summary = summary_markdown(observed["records"], observed["records"])
    first, *rest = summary.splitlines()
    assert first == "## Stand-in assumptions: AWS answers as the stand-in on all 3 that ran"
    assert "No step differs." in rest
    assert [line.split(" | ")[-1] for line in rest if line.startswith("| names |")] == ["yes |"]


def test_a_different_answer_on_aws_is_named_in_the_first_line(observed: dict[str, Any]) -> None:
    aws = [dict(record) for record in observed["records"] if record["cell"] != "drop"]
    for record in aws:
        if record.get("name") == "capital" and record["step"] == "create":
            record.update(ok=True, service_error=None, error_type=None)
    first, *rest = summary_markdown(aws, observed["records"]).splitlines()
    assert first == (
        "## Stand-in assumptions: AWS differs from the stand-in on names (1 of 2 that ran); "
        "not run on AWS: drop"
    )
    assert "| names | capital | create | refused: BadRequestException | ok |" in rest


def test_the_job_writes_the_records_and_prints_the_summary_from_them(
    observed: dict[str, Any], tmp_path: Path
) -> None:
    path = tmp_path / RECORDS_NAME
    for cell in CELLS:
        summary = write_records(path, [r for r in observed["records"] if r["cell"] == cell.name])
    assert read_records(path) == observed["records"]
    assert (tmp_path / SUMMARY_NAME).read_text(encoding="utf-8") == summary
    assert summary.splitlines()[0].endswith("AWS answers as the stand-in on all 3 that ran")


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
    assert {record["step"] for record in records} == {"listed before", "create", "show"}
    assert failures(records) == []


def test_a_table_the_cell_cannot_drop_fails_the_cell(tmp_path: Path) -> None:
    drop = [cell for cell in CELLS if cell.name == "drop"]
    records, _, _ = run_on_stand_in(tmp_path, "s3tables", drop, Keeping)
    assert failures(records) == ["drop <prefix>drop: could not remove ['<prefix>drop']"]


if __name__ == "__main__":
    write_stored(Path(sys.argv[1]))
