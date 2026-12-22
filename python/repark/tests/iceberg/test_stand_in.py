from __future__ import annotations

import copy
import http.client
import os
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import _stand_in_storage
import pytest
from _opened_stand_in import KINDS, numbers, opened, stand_in
from _stand_in import BUCKET, StandIn
from _stand_in_storage import DirectoryObjects, answer

from repark.errors import PySparkException

COMMIT = "UpdateTableMetadataLocation"
TABLE_BUCKET = "0f--table-s3"


class Overtaken(StandIn):
    ahead: dict[str, Any] | None = None

    def enter(self, action: str, namespace: str) -> None:
        super().enter(action, namespace)
        if action == COMMIT and self.ahead is not None:
            self.namespaces["ns"]["t"], self.ahead = self.ahead, None


@pytest.mark.parametrize("kind", KINDS)
def test_a_commit_on_an_old_version_is_refused_and_lands_beside_the_other_one(
    tmp_path: Path, kind: str
) -> None:
    with opened(Overtaken(tmp_path), kind) as (session, service):
        session.sql("CREATE TABLE sc.ns.t (id INT) USING iceberg").collect()
        session.sql("INSERT INTO sc.ns.t VALUES (1)").collect()
        before = copy.deepcopy(service.namespaces["ns"]["t"])
        session.sql("INSERT INTO sc.ns.t VALUES (2)").collect()
        service.ahead = service.namespaces["ns"]["t"]
        service.namespaces["ns"]["t"] = before
        service.take_calls()
        session.sql("INSERT INTO sc.ns.t VALUES (3)").collect()
        assert [action for action, _ in service.take_calls()].count(COMMIT) == 2
        assert numbers(session) == [1, 2, 3]
        assert session.sql("SELECT * FROM sc.ns.t.snapshots").count() == 3


@pytest.mark.parametrize("kind", KINDS)
@pytest.mark.parametrize(
    ("action", "statement"),
    [
        ("CreateTable", "CREATE TABLE sc.ns.made (id INT) USING iceberg"),
        (COMMIT, "INSERT INTO sc.ns.t VALUES (2)"),
        (COMMIT, "DELETE FROM sc.ns.t WHERE id = 1"),
        ("DeleteTable", "DROP TABLE sc.ns.t"),
    ],
)
def test_a_refused_change_leaves_the_table_as_it_was(
    tmp_path: Path, kind: str, action: str, statement: str
) -> None:
    with stand_in(tmp_path, kind) as (session, service):
        session.sql("CREATE TABLE sc.ns.t (id INT) USING iceberg").collect()
        session.sql("INSERT INTO sc.ns.t VALUES (1)").collect()
        held = copy.deepcopy(service.namespaces["ns"])
        service.refuse(action, "ns")
        with pytest.raises(PySparkException, match="AccessDeniedException"):
            session.sql(statement).collect()
        assert service.namespaces["ns"] == held
        assert numbers(session) == [1]
        service.allow(action, "ns")
        session.sql(statement).collect()
        assert service.namespaces["ns"] != held


@pytest.mark.parametrize("kind", KINDS)
def test_a_listing_of_several_pages_is_whole(tmp_path: Path, kind: str) -> None:
    with stand_in(tmp_path, kind) as (session, service):
        service.page = 2
        names = [f"t{number}" for number in range(5)]
        for name in names:
            session.sql(f"CREATE NAMESPACE sc.{name}").collect()
            session.sql(f"CREATE TABLE sc.ns.{name} (id INT) USING iceberg").collect()
        assert sorted(row[1] for row in session.sql("SHOW TABLES IN sc.ns").collect()) == names
        assert sorted(table.name for table in session.catalog.listTables("sc.ns")) == names
        spaces = [row[0] for row in session.sql("SHOW NAMESPACES IN sc").collect()]
        assert sorted(spaces) == ["ns", *names]


def test_an_orphan_on_a_later_page_of_the_bucket_is_found(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(_stand_in_storage, "PAGE", 2)
    with stand_in(tmp_path, "glue") as (session, service):
        session.sql("CREATE TABLE sc.ns.t (id INT) USING iceberg").collect()
        for number in range(4):
            session.sql(f"INSERT INTO sc.ns.t VALUES ({number})").collect()
        key = f"/{BUCKET}/ns/t/zz/orphan.parquet"
        service.objects[key] = b"left"
        os.utime(service.objects.path(key), (0, 0))
        swept = session.sql("CALL sc.system.remove_orphan_files(table => 'ns.t')").collect()
        assert [row[0] for row in swept] == [f"s3:/{key}"]
        assert key not in service.objects
        assert numbers(session) == [0, 1, 2, 3]


def ask(objects: DirectoryObjects, text: str, body: bytes = b"", **headers: str) -> Any:
    command, address = text.split()
    path, _, query = address.partition("?")
    parts = dict(part.partition("=")[::2] for part in query.split("&") if part)
    named = {name.replace("_", "-"): value for name, value in headers.items()}
    return answer(objects, command, path, parts, named, body)


def test_object_storage_answers_what_the_clients_tell_apart(tmp_path: Path) -> None:
    objects = DirectoryObjects(tmp_path)
    for name in ("a/1", "a/2", "b"):
        assert ask(objects, f"PUT /{BUCKET}/{name}", b"0123456789").status == 200
    assert ask(objects, f"PUT /{BUCKET}/b", b"x", If_None_Match="*").status == 412
    assert ask(objects, f"PUT /{BUCKET}/c", b"x", If_None_Match="*").status == 200
    assert ask(objects, f"PUT /{BUCKET}/c", b"yz").status == 200
    assert ask(objects, f"HEAD /{BUCKET}/c").headers["Content-Length"] == "2"
    assert ask(objects, f"HEAD /{BUCKET}/absent").status == 404
    assert b"NoSuchKey" in ask(objects, f"GET /{BUCKET}/absent").body
    middle = ask(objects, f"GET /{BUCKET}/b", Range="bytes=2-4")
    assert (middle.status, middle.body) == (206, b"234")
    assert middle.headers["Content-Range"] == "bytes 2-4/10"
    assert ask(objects, f"GET /{BUCKET}/b", Range="bytes=-3").body == b"789"
    assert ask(objects, f"GET /{BUCKET}/b", Range="bytes=10-").status == 416
    folded = ask(objects, f"GET /{BUCKET}?list-type=2&delimiter=/").body.decode()
    assert "<CommonPrefixes><Prefix>a/</Prefix></CommonPrefixes>" in folded
    assert "<KeyCount>3</KeyCount>" in folded
    first = ask(objects, f"GET /{BUCKET}?list-type=2&max-keys=2").body.decode()
    assert "<IsTruncated>true</IsTruncated>" in first
    assert "<NextContinuationToken>a/2</NextContinuationToken>" in first
    second = ask(objects, f"GET /{BUCKET}?list-type=2&continuation-token=a/2").body.decode()
    assert "a/2" not in second
    assert "<IsTruncated>false</IsTruncated>" in second
    batch = b"<Delete><Object><Key>a/1</Key></Object><Object><Key>c</Key></Object></Delete>"
    assert ask(objects, f"POST /{BUCKET}?delete", batch).status == 200
    assert ask(objects, f"DELETE /{BUCKET}/a/2").status == 204
    assert ask(objects, f"DELETE /{BUCKET}/a/2").status == 204
    assert list(objects) == [f"/{BUCKET}/b"]


def test_a_table_bucket_takes_no_listing_and_no_second_write(tmp_path: Path) -> None:
    objects = DirectoryObjects(tmp_path)
    assert ask(objects, f"PUT /{TABLE_BUCKET}/data/a", b"1").status == 200
    assert ask(objects, f"PUT /{TABLE_BUCKET}/data/a", b"2").status == 412
    assert ask(objects, f"GET /{TABLE_BUCKET}/data/a").body == b"1"
    assert ask(objects, f"GET /{TABLE_BUCKET}?list-type=2").status == 405


def sent(service: StandIn, command: str, path: str, **headers: str) -> int:
    connection = http.client.HTTPConnection(urlsplit(service.url).netloc)
    connection.request(command, path, headers=headers)
    status = connection.getresponse().status
    connection.close()
    return status


def test_a_request_outside_the_model_is_refused_and_remembered(tmp_path: Path) -> None:
    service = StandIn(tmp_path)
    signed = {"Authorization": "AWS4-HMAC-SHA256 Credential=key"}
    try:
        assert sent(service, "GET", f"/{BUCKET}/a") == 403
        assert service.unknown == []
        assert sent(service, "POST", f"/{BUCKET}/a?uploads", **signed) == 501
        assert sent(service, "POST", "/tag/arn", **signed) == 404
        assert service.unknown == ["S3 POST ['uploads']", "POST /tag/arn"]
    finally:
        service.close()
