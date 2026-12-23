from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping, Sequence
from typing import Any
from urllib.parse import unquote

from _fake_table_service import STATUS, FakeTableService, RefusedError
from _stand_in_storage import TABLE_BUCKET

INVALID = "BadRequestException"
CONFLICT = "ConflictException"
VALID_NAME = re.compile(r"[a-z0-9][a-z0-9_]{0,254}")
STATUS.setdefault(INVALID, 400)


def required(sent: Mapping[str, Any], names: Sequence[str], code: str) -> None:
    missing = [name for name in names if not sent.get(name)]
    if missing:
        raise RefusedError(code, f"missing required member {', '.join(missing)}")


def paged(names: Sequence[str], after: str | None, size: int) -> tuple[list[str], str | None]:
    rest = sorted(name for name in names if after is None or name > after)
    page = rest[:size]
    return page, page[-1] if len(rest) > size else None


class TableBucketApi(FakeTableService):
    page = 100

    def valid(self, kind: str, name: str) -> None:
        if VALID_NAME.fullmatch(name) is None:
            raise RefusedError(INVALID, f"The specified {kind} name is not valid.")

    def bucket_of(self, namespace: str, name: str) -> str:
        seed = f"{namespace}.{name}.{self.serial}"
        return hashlib.sha256(seed.encode()).hexdigest()[:40] + TABLE_BUCKET

    def s3tables(self, method: str, path: str, query: dict[str, str], body: bytes) -> Any:
        parts = [unquote(part) for part in path.split("/") if part]
        sent = json.loads(body) if body else {}
        match (method, parts):
            case ("GET", ["namespaces", _]):
                self.enter("ListNamespaces", "")
                names, token = paged(
                    list(self.namespaces), query.get("continuationToken"), self.page
                )
                listed = [self.namespace_json(name) for name in names]
                return {"namespaces": listed, "continuationToken": token}
            case ("PUT", ["namespaces", arn]):
                required(sent, ["namespace"], INVALID)
                name = sent["namespace"][0]
                self.enter("CreateNamespace", name)
                self.valid("namespace", name)
                if name in self.namespaces:
                    raise RefusedError(CONFLICT, f"The namespace {name} already exists.")
                self.namespaces[name] = {}
                return {"tableBucketARN": arn, "namespace": [name]}
            case ("DELETE", ["namespaces", _, namespace]):
                self.enter("DeleteNamespace", namespace)
                if self.tables(namespace):
                    raise RefusedError(CONFLICT, f"The namespace {namespace} is not empty.")
                del self.namespaces[namespace]
                return None
            case ("GET", ["tables", _]):
                namespace = query.get("namespace", "")
                self.enter("ListTables", namespace)
                names, token = paged(
                    list(self.tables(namespace)), query.get("continuationToken"), self.page
                )
                listed = [self.table_json(namespace, name) for name in names]
                return {"tables": listed, "continuationToken": token}
            case ("GET", ["get-table"]):
                required(query, ["namespace", "name"], INVALID)
            case ("PUT", ["tables", _, namespace]):
                self.enter("CreateTable", namespace)
                required(sent, ["name", "format"], INVALID)
                self.valid("table", sent["name"])
                return self.create_table(namespace, sent["name"])
            case ("DELETE", ["tables", _, namespace, name]):
                self.enter("DeleteTable", namespace)
                self.check_token(namespace, name, query.get("versionToken"))
                self.forget(self.tables(namespace).pop(name))
                return None
            case ("PUT", ["tables", _, namespace, name, "rename"]):
                self.enter("RenameTable", namespace)
                return self.rename(namespace, name, sent)
        return super().s3tables(method, path, query, body)

    def create_table(self, namespace: str, name: str) -> dict[str, Any]:
        answer = super().create_table(namespace, name)
        location = f"s3://{self.bucket_of(namespace, name)}"
        self.namespaces[namespace][name]["warehouseLocation"] = location
        return answer

    def update_location(self, namespace: str, name: str, sent: dict[str, Any]) -> dict[str, Any]:
        required(sent, ["versionToken", "metadataLocation"], INVALID)
        home, location = self.table(namespace, name)["warehouseLocation"], sent["metadataLocation"]
        if not location.startswith(f"{home}/") or not self.stored(location):
            raise RefusedError(INVALID, "The specified metadata location is not valid.")
        return super().update_location(namespace, name, sent)

    def check_token(self, namespace: str, name: str, token: str | None) -> None:
        if token is not None and token != self.table(namespace, name)["versionToken"]:
            raise RefusedError(CONFLICT, "stale version token")
        self.table(namespace, name)

    def rename(self, namespace: str, name: str, sent: dict[str, Any]) -> None:
        self.check_token(namespace, name, sent.get("versionToken"))
        space, renamed = sent.get("newNamespaceName", namespace), sent.get("newName", name)
        self.valid("table", renamed)
        if renamed in self.tables(space):
            raise RefusedError(CONFLICT, f"The table {renamed} already exists.")
        table = self.namespaces[namespace].pop(name)
        self.namespaces[space][renamed] = {**table, "versionToken": self.next_token()}

    def stored(self, location: str) -> bool:
        return f"/{location.removeprefix('s3://')}" in self.objects

    def forget(self, table: dict[str, Any]) -> None:
        prefix = f"/{table['warehouseLocation'].removeprefix('s3://')}/"
        for key in [key for key in self.objects if key.startswith(prefix)]:
            del self.objects[key]
