from __future__ import annotations

import hmac
import json
import os
from datetime import UTC, datetime
from hashlib import sha256
from typing import Any
from urllib.error import HTTPError
from urllib.parse import quote, urlsplit
from urllib.request import Request, urlopen

SERVICE_SECONDS = 60


class ServiceAnswerError(Exception):
    def __init__(self, status: int, kind: str | None, body: bytes) -> None:
        try:
            sent = json.loads(body or b"{}")
        except ValueError:
            sent = {}
        sent = sent if isinstance(sent, dict) else {}
        code = (kind or str(sent.get("__type") or "")).split(":")[0].rpartition("#")[2]
        self.service_error = code or f"HTTP {status}"
        message = sent.get("message") or sent.get("Message") or ""
        super().__init__(f"the service answered HTTP {status}: {self.service_error}: {message}")


def region() -> str:
    return os.environ.get("AWS_REGION") or os.environ["AWS_DEFAULT_REGION"]


def endpoint(service: str, own: str | None) -> str:
    found = (
        own
        or os.environ.get(f"AWS_ENDPOINT_URL_{service.upper()}")
        or os.environ.get("AWS_ENDPOINT_URL")
        or f"https://{service}.{region()}.amazonaws.com"
    )
    return found.rstrip("/")


def signed(
    service: str, method: str, url: str, body: bytes, headers: dict[str, str], stamp: str
) -> Request:
    parts = urlsplit(url)
    sent = {"host": parts.netloc, "x-amz-date": stamp, **headers}
    if os.environ.get("AWS_SESSION_TOKEN"):
        sent["x-amz-security-token"] = os.environ["AWS_SESSION_TOKEN"]
    listed = ";".join(sorted(sent))
    lines = [method, parts.path, parts.query, *(f"{key}:{sent[key]}" for key in sorted(sent))]
    canonical = "\n".join([*lines, "", listed, sha256(body).hexdigest()])
    scope = f"{stamp[:8]}/{region()}/{service}/aws4_request"
    text = "\n".join(["AWS4-HMAC-SHA256", stamp, scope, sha256(canonical.encode()).hexdigest()])
    key = f"AWS4{os.environ['AWS_SECRET_ACCESS_KEY']}".encode()
    for part in scope.split("/"):
        key = hmac.new(key, part.encode(), "sha256").digest()
    signature = hmac.new(key, text.encode(), "sha256").hexdigest()
    credential = f"{os.environ['AWS_ACCESS_KEY_ID']}/{scope}"
    sent["authorization"] = (
        f"AWS4-HMAC-SHA256 Credential={credential}, SignedHeaders={listed}, Signature={signature}"
    )
    return Request(url, data=body or None, headers=sent, method=method)


def now() -> str:
    return datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")


def asked(request: Request) -> dict[str, Any]:
    try:
        with urlopen(request, timeout=SERVICE_SECONDS) as answer:
            return json.loads(answer.read() or b"{}")
    except HTTPError as error:
        kind = error.headers.get("x-amzn-ErrorType")
        raise ServiceAnswerError(error.code, kind, error.read()) from None


def glue_request(own: str | None, database: str, table: str, stamp: str) -> Request:
    body = json.dumps({"DatabaseName": database, "Name": table}).encode()
    headers = {"content-type": "application/x-amz-json-1.1", "x-amz-target": "AWSGlue.GetTable"}
    return signed("glue", "POST", f"{endpoint('glue', own)}/", body, headers, stamp)


def s3tables_request(own: str | None, arn: str, namespace: str, table: str, stamp: str) -> Request:
    query = {"name": table, "namespace": namespace, "tableBucketARN": arn}
    shown = "&".join(f"{key}={quote(value, safe='')}" for key, value in sorted(query.items()))
    url = f"{endpoint('s3tables', own)}/get-table?{shown}"
    return signed("s3tables", "GET", url, b"", {}, stamp)


def glue_version_id(own: str | None, database: str, table: str) -> str:
    return str(asked(glue_request(own, database, table, now()))["Table"]["VersionId"])


def s3tables_version_token(own: str | None, arn: str, namespace: str, table: str) -> str:
    return str(asked(s3tables_request(own, arn, namespace, table, now()))["versionToken"])
