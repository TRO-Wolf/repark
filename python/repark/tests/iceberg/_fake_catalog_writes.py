from __future__ import annotations

import json
import threading
from collections.abc import Callable
from typing import Any

from _fake_table_service import BUCKET, STATUS, FakeHandler, FakeTableService, RefusedError

GLUE_WRITES = ("CreateTable", "UpdateTable", "DeleteTable", "GetTable")
SERVICE_FAILURES = {"UnrecognizedClientException": 403, "InternalServerErrorException": 500}
STATUS.update(SERVICE_FAILURES)


class InterleaveHandler(FakeHandler):
    def storage(self, key: str, body: bytes) -> None:
        if self.command == "PUT":
            self.service.wrote(key)
        super().storage(key, body)

    def reply(self, status: int, headers: dict[str, str], body: bytes) -> None:
        pending = self.service.take_pending()
        if pending is not None and status < 400:
            pending()
        super().reply(status, headers, body)


class WritingTableService(FakeTableService):
    def __init__(self) -> None:
        super().__init__()
        self.server.RequestHandlerClass = type("Handler", (InterleaveHandler,), {"service": self})
        self.hooks: list[tuple[str, str, str, Callable[[], None]]] = []
        self.local = threading.local()
        self.written: set[str] = set()

    def after(self, action: str, namespace: str, run: Callable[[], None]) -> None:
        with self.lock:
            self.hooks.append(("after", action, namespace, run))

    def before(self, action: str, namespace: str, run: Callable[[], None]) -> None:
        with self.lock:
            self.hooks.append(("before", action, namespace, run))

    def after_writing(self, directory: str, namespace: str, run: Callable[[], None]) -> None:
        with self.lock:
            self.hooks.append(("written", directory, namespace, run))

    def wrote(self, key: str) -> None:
        for when, directory, _, _ in self.hooks:
            if when == "written" and f"/{directory}/" in key:
                self.written.add(directory)

    def take_pending(self) -> Callable[[], None] | None:
        pending = getattr(self.local, "pending", None)
        self.local.pending = None
        return pending

    def take_hook(self, moment: str, action: str, namespace: str) -> Callable[[], None] | None:
        for index, (when, wanted, space, run) in enumerate(self.hooks):
            if (when, wanted, space) == (moment, action, namespace):
                del self.hooks[index]
                return run
        return None

    def take_written(self, namespace: str) -> Callable[[], None] | None:
        for index, (when, directory, space, run) in enumerate(self.hooks):
            if when == "written" and space == namespace and directory in self.written:
                del self.hooks[index]
                return run
        return None

    def enter(self, action: str, namespace: str) -> None:
        early = self.take_hook("before", action, namespace) or self.take_written(namespace)
        if early is not None:
            self.lock.release()
            try:
                early()
            finally:
                self.lock.acquire()
        super().enter(action, namespace)
        self.local.pending = self.take_hook("after", action, namespace)

    def glue(self, target: str, body: bytes) -> Any:
        operation = target.removeprefix("AWSGlue.")
        if operation == "GetDatabase":
            answer = super().glue(target, body)
            name = answer["Database"]["Name"]
            answer["Database"]["LocationUri"] = f"s3://{BUCKET}/{name}.db"
            return answer
        if operation not in GLUE_WRITES:
            return super().glue(target, body)
        sent = json.loads(body)
        namespace = sent.get("DatabaseName") or ""
        self.enter(operation, namespace)
        match operation:
            case "GetTable":
                table = self.table(namespace, sent["Name"])
                parameters = {
                    "table_type": "ICEBERG",
                    "metadata_location": table["metadataLocation"],
                }
                return {
                    "Table": {
                        "Name": sent["Name"],
                        "DatabaseName": namespace,
                        "VersionId": str(table.get("glueVersion", 1)),
                        "Parameters": parameters,
                    }
                }
            case "CreateTable":
                given = sent["TableInput"]
                tables = self.tables(namespace)
                if given["Name"] in tables:
                    raise RefusedError(
                        "AlreadyExistsException", f"Table {given['Name']} already exists."
                    )
                tables[given["Name"]] = {
                    "versionToken": self.next_token(),
                    "glueVersion": 1,
                    "metadataLocation": given["Parameters"]["metadata_location"],
                }
                return {}
            case "UpdateTable":
                given = sent["TableInput"]
                table = self.table(namespace, given["Name"])
                if str(sent.get("VersionId")) != str(table.get("glueVersion", 1)):
                    raise RefusedError("ConcurrentModificationException", "stale version")
                table["glueVersion"] = int(table.get("glueVersion", 1)) + 1
                table["versionToken"] = self.next_token()
                table["metadataLocation"] = given["Parameters"]["metadata_location"]
                return {}
        self.tables(namespace).pop(sent["Name"], None)
        return {}


class RenumberingTableService(WritingTableService):
    def create_table(self, namespace: str, name: str) -> dict[str, Any]:
        answer = super().create_table(namespace, name)
        answer["versionToken"] = self.tables(namespace)[name]["versionToken"] = "version-1"
        return answer

    def update_location(self, namespace: str, name: str, sent: dict[str, Any]) -> dict[str, Any]:
        table = self.table(namespace, name)
        number = int(str(table["versionToken"]).removeprefix("version-"))
        answer = super().update_location(namespace, name, sent)
        answer["versionToken"] = table["versionToken"] = f"version-{number + 1}"
        return answer
