from __future__ import annotations

import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import parse_qs, unquote, urlsplit

ARN = "arn:aws:s3tables:us-east-1:000000000000:bucket/shared"
BUCKET = "shared-warehouse"
DENIED = "AccessDeniedException"
THROTTLED = "TooManyRequestsException"
CREATED = "2026-12-20T00:00:00Z"
STORAGE_DENIED = b"<Error><Code>AccessDenied</Code><Message>Access Denied</Message></Error>"
STATUS = {DENIED: 403, THROTTLED: 429, "NotFoundException": 404, "ConflictException": 409}
GLUE_ACTIONS = {
    "GetDatabases": "ListNamespaces",
    "GetDatabase": "GetNamespace",
    "GetTables": "ListTables",
    "GetTable": "GetTable",
}


class RefusedError(Exception):
    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


def denial(action: str) -> str:
    return (
        "User: arn:aws:sts::000000000000:assumed-role/least/privilege is not authorized to "
        f"perform: s3tables:{action} on resource: {ARN} because no identity-based policy allows "
        f"the s3tables:{action} action"
    )


class FakeTableService:
    def __init__(self) -> None:
        self.lock = threading.RLock()
        self.namespaces: dict[str, dict[str, dict[str, Any]]] = {}
        self.objects: dict[str, bytes] = {}
        self.refusals: dict[tuple[str, str], str] = {}
        self.unreadable: set[str] = set()
        self.calls: list[tuple[str, str]] = []
        self.unknown: list[str] = []
        self.serial = 0
        handler = type("Handler", (FakeHandler,), {"service": self})
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
        self.server.daemon_threads = True
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self.server.server_address[1]}"

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()

    def refuse(self, action: str, namespace: str, code: str = DENIED) -> None:
        with self.lock:
            self.refusals[(action, namespace)] = code

    def allow(self, action: str, namespace: str) -> None:
        with self.lock:
            self.refusals.pop((action, namespace), None)

    def take_calls(self) -> list[tuple[str, str]]:
        with self.lock:
            calls, self.calls = self.calls, []
            return calls

    def enter(self, action: str, namespace: str) -> None:
        self.calls.append((action, namespace))
        code = self.refusals.get((action, namespace))
        if code is None:
            return
        raise RefusedError(code, denial(action) if code == DENIED else "Rate exceeded")

    def tables(self, namespace: str) -> dict[str, dict[str, Any]]:
        if namespace not in self.namespaces:
            raise RefusedError("NotFoundException", f"The namespace {namespace} does not exist.")
        return self.namespaces[namespace]

    def table(self, namespace: str, name: str) -> dict[str, Any]:
        found = self.tables(namespace).get(name)
        if found is None:
            raise RefusedError("NotFoundException", f"The table {name} does not exist.")
        return found

    def next_token(self) -> str:
        self.serial += 1
        return f"token-{self.serial}"

    def namespace_json(self, name: str) -> dict[str, Any]:
        return {
            "namespace": [name],
            "createdAt": CREATED,
            "createdBy": "0",
            "ownerAccountId": "0",
        }

    def table_json(self, namespace: str, name: str) -> dict[str, Any]:
        table = self.table(namespace, name)
        return {
            "namespace": [namespace],
            "name": name,
            "type": "customer",
            "tableARN": f"{ARN}/table/{name}",
            "createdAt": CREATED,
            "modifiedAt": CREATED,
            "createdBy": "0",
            "modifiedBy": "0",
            "ownerAccountId": "0",
            "format": "ICEBERG",
            **table,
        }

    def s3tables(self, method: str, path: str, query: dict[str, str], body: bytes) -> Any:
        parts = [unquote(part) for part in path.split("/") if part]
        sent = json.loads(body) if body else {}
        match (method, parts):
            case ("GET", ["namespaces", _]):
                self.enter("ListNamespaces", "")
                return {"namespaces": [self.namespace_json(name) for name in self.namespaces]}
            case ("PUT", ["namespaces", arn]):
                name = sent["namespace"][0]
                self.enter("CreateNamespace", name)
                self.namespaces.setdefault(name, {})
                return {"tableBucketARN": arn, "namespace": [name]}
            case ("GET", ["namespaces", _, namespace]):
                self.enter("GetNamespace", namespace)
                self.tables(namespace)
                return self.namespace_json(namespace)
            case ("DELETE", ["namespaces", _, namespace]):
                self.enter("DeleteNamespace", namespace)
                self.namespaces.pop(namespace, None)
                return {}
            case ("GET", ["tables", _]):
                namespace = query["namespace"]
                self.enter("ListTables", namespace)
                names = self.tables(namespace)
                return {"tables": [self.table_json(namespace, name) for name in names]}
            case ("GET", ["get-table"]):
                self.enter("GetTable", query["namespace"])
                return self.table_json(query["namespace"], query["name"])
            case ("PUT", ["tables", _, namespace]):
                self.enter("CreateTable", namespace)
                return self.create_table(namespace, sent["name"])
            case ("PUT", ["tables", _, namespace, name, "metadata-location"]):
                self.enter("UpdateTableMetadataLocation", namespace)
                return self.update_location(namespace, name, sent)
            case ("DELETE", ["tables", _, namespace, name]):
                self.enter("DeleteTable", namespace)
                self.tables(namespace).pop(name, None)
                return {}
        self.unknown.append(f"{method} {path}")
        raise RefusedError("NotFoundException", f"unscripted {method} {path}")

    def create_table(self, namespace: str, name: str) -> dict[str, Any]:
        tables = self.tables(namespace)
        if name in tables:
            raise RefusedError("ConflictException", f"The table {name} already exists.")
        tables[name] = {
            "versionToken": self.next_token(),
            "warehouseLocation": f"s3://{BUCKET}/{namespace}/{name}",
        }
        return {"tableARN": f"{ARN}/table/{name}", "versionToken": tables[name]["versionToken"]}

    def update_location(self, namespace: str, name: str, sent: dict[str, Any]) -> dict[str, Any]:
        table = self.table(namespace, name)
        if sent["versionToken"] != table["versionToken"]:
            raise RefusedError("ConflictException", "stale version token")
        table["versionToken"] = self.next_token()
        table["metadataLocation"] = sent["metadataLocation"]
        return {
            "name": name,
            "tableARN": f"{ARN}/table/{name}",
            "namespace": [namespace],
            "versionToken": table["versionToken"],
            "metadataLocation": table["metadataLocation"],
        }

    def glue(self, target: str, body: bytes) -> Any:
        sent = json.loads(body)
        operation = target.removeprefix("AWSGlue.")
        namespace = sent.get("DatabaseName") or sent.get("Name") or ""
        self.enter(GLUE_ACTIONS.get(operation, operation), namespace)
        match operation:
            case "GetDatabases":
                return {"DatabaseList": [{"Name": name} for name in self.namespaces]}
            case "GetDatabase":
                self.tables(namespace)
                return {"Database": {"Name": namespace}}
            case "GetTables":
                return {"TableList": [{"Name": name} for name in self.tables(namespace)]}
            case "GetTable":
                table = self.table(namespace, sent["Name"])
                location = table["metadataLocation"]
                parameters = {"table_type": "ICEBERG", "metadata_location": location}
                return {
                    "Table": {
                        "Name": sent["Name"],
                        "DatabaseName": namespace,
                        "VersionId": "1",
                        "Parameters": parameters,
                    }
                }
        self.unknown.append(target)
        raise RefusedError("NotFoundException", f"unscripted {target}")


class FakeHandler(BaseHTTPRequestHandler):
    service: FakeTableService
    protocol_version = "HTTP/1.1"

    def log_message(self, format: str, *args: Any) -> None:
        return

    def reply(self, status: int, headers: dict[str, str], body: bytes) -> None:
        self.send_response(status)
        for name, value in headers.items():
            self.send_header(name, value)
        if "Content-Length" not in headers:
            self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def listing(self, query: str) -> None:
        prefix = f"/{BUCKET}/" + parse_qs(query).get("prefix", [""])[0]
        found = [
            f"<Contents><Key>{key.removeprefix(f'/{BUCKET}/')}</Key><Size>{len(held)}</Size>"
            f'<LastModified>{CREATED}</LastModified><ETag>"0"</ETag></Contents>'
            for key, held in sorted(self.service.objects.items())
            if key.startswith(prefix)
        ]
        body = "".join(["<ListBucketResult>", *found, "</ListBucketResult>"])
        self.reply(200, {"Content-Type": "application/xml"}, body.encode())

    def storage(self, key: str, body: bytes) -> None:
        objects = self.service.objects
        if key.split("/")[2] in self.service.unreadable:
            self.reply(403, {"Content-Type": "application/xml"}, STORAGE_DENIED)
            return
        if self.command == "PUT":
            objects[key] = body
            self.reply(200, {"ETag": '"0"'}, b"")
            return
        if self.command == "DELETE":
            objects.pop(key, None)
            self.reply(204, {}, b"")
            return
        held = objects.get(key)
        if held is None:
            self.reply(404, {}, b"<Error><Code>NoSuchKey</Code></Error>")
            return
        wanted = self.headers.get("Range")
        if self.command == "HEAD" or wanted is None:
            self.reply(200, {"ETag": '"0"', "Content-Length": str(len(held))}, held)
            return
        first, _, last = wanted.removeprefix("bytes=").partition("-")
        start = int(first) if first else max(len(held) - int(last), 0)
        end = min(int(last), len(held) - 1) if first and last else len(held) - 1
        span = f"bytes {start}-{end}/{len(held)}"
        self.reply(206, {"ETag": '"0"', "Content-Range": span}, held[start : end + 1])

    def handle_any(self) -> None:
        body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
        split = urlsplit(self.path)
        target = self.headers.get("x-amz-target")
        with self.service.lock:
            if split.path.rstrip("/") == f"/{BUCKET}":
                self.listing(split.query)
                return
            if split.path.startswith(f"/{BUCKET}/"):
                self.storage(unquote(split.path), body)
                return
            try:
                if target is not None:
                    answer = self.service.glue(target, body)
                else:
                    query = {name: values[0] for name, values in parse_qs(split.query).items()}
                    answer = self.service.s3tables(self.command, split.path, query, body)
            except RefusedError as refused:
                self.refusal(refused, target is not None)
                return
        self.reply(200, {"Content-Type": "application/json"}, json.dumps(answer).encode())

    def refusal(self, refused: RefusedError, glue: bool) -> None:
        code = refused.code
        if glue:
            code = "EntityNotFoundException" if code == "NotFoundException" else code
            sent = {"__type": code, "Message": refused.message}
            headers = {"Content-Type": "application/x-amz-json-1.1"}
            self.reply(400, headers, json.dumps(sent).encode())
            return
        key = "Message" if code == DENIED else "message"
        headers = {"Content-Type": "application/json", "x-amzn-ErrorType": code}
        self.reply(STATUS[code], headers, json.dumps({key: refused.message}).encode())


for _verb in ("GET", "HEAD", "POST", "PUT", "DELETE"):
    setattr(FakeHandler, f"do_{_verb}", FakeHandler.handle_any)


def catalog_settings(service: FakeTableService, kind: str, name: str) -> dict[str, str]:
    prefix = f"spark.sql.catalog.{name}"
    shared = {
        f"{prefix}.region_name": "us-east-1",
        f"{prefix}.aws_access_key_id": "key",
        f"{prefix}.aws_secret_access_key": "secret",
        f"{prefix}.s3.endpoint": service.url,
        f"{prefix}.s3.region": "us-east-1",
        f"{prefix}.s3.access-key-id": "key",
        f"{prefix}.s3.secret-access-key": "secret",
        f"{prefix}.s3.path-style-access": "true",
    }
    if kind == "glue":
        own = {
            f"{prefix}.type": "glue",
            f"{prefix}.warehouse": f"s3://{BUCKET}",
            f"{prefix}.uri": service.url,
        }
    else:
        own = {
            f"{prefix}.type": "s3tables",
            f"{prefix}.table_bucket_arn": ARN,
            f"{prefix}.endpoint_url": service.url,
        }
    return {**shared, **own}
