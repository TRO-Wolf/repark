from __future__ import annotations

import contextlib
import json
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, unquote, urlsplit

from _fake_table_service import (
    BUCKET,
    DENIED,
    STATUS,
    STORAGE_DENIED,
    FakeHandler,
    RefusedError,
    catalog_settings,
)
from _stand_in_glue import GlueApi
from _stand_in_storage import TABLE_BUCKET, DirectoryObjects, Reply, answer, refusal
from _stand_in_tables import TableBucketApi

__all__ = ["BUCKET", "StandIn", "catalog_settings"]


class StandIn(GlueApi, TableBucketApi):
    def __init__(self, buckets: Path) -> None:
        super().__init__()
        self.objects = DirectoryObjects(buckets)
        (buckets / BUCKET).mkdir(parents=True, exist_ok=True)
        self.unconfigured: list[str] = []
        self.server.RequestHandlerClass = type("Handler", (StandInHandler,), {"service": self})

    @property
    def fallback_url(self) -> str:
        return self.url.replace("127.0.0.1", "localhost")

    def holds(self, bucket: str) -> bool:
        return bucket == BUCKET or self.owner(bucket) is not None

    def owner(self, bucket: str) -> str | None:
        address = f"s3://{bucket}"
        return next(
            (
                space
                for space, tables in self.namespaces.items()
                for table in tables.values()
                if table["warehouseLocation"] == address
            ),
            None,
        )

    def hidden(self, key: str) -> bool:
        if not self.unreadable:
            return False
        bucket, _, name = key.lstrip("/").partition("/")
        space = self.owner(bucket) if bucket.endswith(TABLE_BUCKET) else name.split("/")[0]
        return (space or "").removesuffix(".db") in self.unreadable


class StandInHandler(FakeHandler):
    service: StandIn
    disable_nagle_algorithm = True
    wbufsize = -1

    def handle(self) -> None:
        with contextlib.suppress(ConnectionResetError, BrokenPipeError):
            super().handle()

    def handle_expect_100(self) -> bool:
        proceed = super().handle_expect_100()
        self.wfile.flush()
        return proceed

    def handle_any(self) -> None:
        body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
        split = urlsplit(self.path)
        query = {
            name: values[0]
            for name, values in parse_qs(split.query, keep_blank_values=True).items()
        }
        target = self.headers.get("x-amz-target")
        first = split.path.strip("/").split("/")[0]
        with self.service.lock:
            if self.headers.get("Host", "").startswith("localhost"):
                self.service.unconfigured.append(f"{self.command} {split.path}")
            try:
                if not self.headers.get("Authorization", "").startswith("AWS4-HMAC-SHA256 "):
                    reply = refusal(403, "AccessDenied", "Access Denied")
                elif target is None and (first == BUCKET or first.endswith(TABLE_BUCKET)):
                    reply = self.stored(unquote(split.path), query, body)
                else:
                    reply = self.catalog(target, split.path, query, body)
            except Exception as error:
                self.service.unknown.append(f"broken: {self.command} {split.path} {error!r}")
                reply = refusal(501, "NotImplemented", "The stand-in failed")
        self.reply(*reply)

    def stored(self, key: str, query: dict[str, str], body: bytes) -> Reply:
        bucket = key.split("/")[1]
        if not self.service.holds(bucket):
            return refusal(404, "NoSuchBucket", "The specified bucket does not exist")
        if self.service.hidden(key):
            return Reply(403, {"Content-Type": "application/xml"}, STORAGE_DENIED)
        found = answer(self.service.objects, self.command, key, query, self.headers, body)
        if found is not None:
            return found
        self.service.unknown.append(f"S3 {self.command} {sorted(query)}")
        return refusal(501, "NotImplemented", "The stand-in does not model this request")

    def catalog(self, target: str | None, path: str, query: dict[str, str], body: bytes) -> Reply:
        kind = "application/json" if target is None else "application/x-amz-json-1.1"
        try:
            if target is not None:
                found = self.service.glue(target, body)
            else:
                found = self.service.s3tables(self.command, path, query, body)
        except RefusedError as refused:
            return refused_reply(refused, kind, target is not None)
        return Reply(200 if found is not None else 204, {"Content-Type": kind}, encoded(found))


def refused_reply(refused: RefusedError, kind: str, glue: bool) -> Reply:
    code = refused.code
    if glue:
        code = "EntityNotFoundException" if code == "NotFoundException" else code
        sent = {"__type": code, "Message": refused.message}
        return Reply(400, {"Content-Type": kind}, json.dumps(sent).encode())
    key = "Message" if code == DENIED else "message"
    headers = {"Content-Type": kind, "x-amzn-ErrorType": code}
    return Reply(STATUS[code], headers, json.dumps({key: refused.message}).encode())


def encoded(found: Any) -> bytes:
    if found is None:
        return b""
    if isinstance(found, dict):
        found = {name: value for name, value in found.items() if value is not None}
    return json.dumps(found).encode()


for _verb in ("GET", "HEAD", "POST", "PUT", "DELETE"):
    setattr(StandInHandler, f"do_{_verb}", StandInHandler.handle_any)
