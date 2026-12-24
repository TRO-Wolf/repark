from __future__ import annotations

import json
import os
import socket
import ssl
import time
from collections.abc import Callable
from http.client import HTTPException
from typing import Any, NamedTuple
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener

from _acceptance_sigv4 import Credentials, amz_date, sign

SERVICE_SECONDS: float = 20
PAUSES = (1.0, 2.0, 4.0)
THROTTLES = ("ThrottlingException", "TooManyRequestsException")
ABSENT = ("EntityNotFoundException", "NotFoundException")
NO_ANSWER_KINDS: tuple[tuple[type[BaseException], str], ...] = (
    (TimeoutError, "a timeout"),
    (ssl.SSLError, "a TLS error"),
    (socket.gaierror, "the host name did not resolve"),
    (ConnectionRefusedError, "the connection was refused"),
    (ConnectionError, "the connection was closed"),
    (HTTPException, "the answer broke off"),
)


class Unfollowed(HTTPRedirectHandler):
    def redirect_request(self, *args: Any, **kwargs: Any) -> None:
        return None


OPENER = build_opener(Unfollowed)


class ReadError(Exception):
    attempts = 1


class ServiceAnswerError(ReadError):
    def __init__(self, status: int, kind: str | None, body: bytes) -> None:
        sent = parsed(body) or {}
        code = (kind or str(sent.get("__type") or "")).split(":")[0].rpartition("#")[2]
        self.status = status
        self.service_error = code or f"HTTP {status}"
        message = sent.get("message") or sent.get("Message") or ""
        if 300 <= status < 400:
            message = "a redirect, not followed"
        named = f"{code}: " if code else ""
        super().__init__(f"the service answered HTTP {status}: {named}{message}")


class NoAnswerError(ReadError):
    def __init__(self, failure: BaseException) -> None:
        reason = failure.reason if isinstance(failure, URLError) else None
        cause = reason if isinstance(reason, BaseException) else failure
        found = (kind for shape, kind in NO_ANSWER_KINDS if isinstance(cause, shape))
        self.kind = next(found, type(cause).__name__)
        super().__init__(f"no answer came: {self.kind}")


class NotJsonError(ReadError):
    def __init__(self, status: int) -> None:
        self.status = status
        super().__init__(f"the answer was no JSON object: HTTP {status}")


class Read(NamedTuple):
    value: str | None
    attempts: int


def parsed(body: bytes) -> dict[str, Any] | None:
    try:
        sent = json.loads(body or b"{}")
    except ValueError:
        return None
    return sent if isinstance(sent, dict) else None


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
    credentials = Credentials(
        os.environ["AWS_ACCESS_KEY_ID"],
        os.environ["AWS_SECRET_ACCESS_KEY"],
        os.environ.get("AWS_SESSION_TOKEN") or None,
    )
    done = sign(
        method=method,
        path=parts.path,
        query=parts.query,
        headers=[("host", parts.netloc), *headers.items()],
        body=body,
        credentials=credentials,
        region=region(),
        service=service,
        stamp=stamp,
    )
    return Request(url, data=body or None, headers=dict(done.headers), method=method)


def refused_by(error: HTTPError) -> ServiceAnswerError:
    try:
        body = error.read()
    except (OSError, HTTPException):
        body = b""
    return ServiceAnswerError(error.code, error.headers.get("x-amzn-ErrorType"), body)


def once(request: Request) -> dict[str, Any]:
    try:
        with OPENER.open(request, timeout=SERVICE_SECONDS) as answer:
            status, body = answer.status, answer.read()
    except HTTPError as error:
        raise refused_by(error) from None
    except (OSError, HTTPException) as error:
        raise NoAnswerError(error) from None
    sent = parsed(body)
    if sent is None:
        raise NotJsonError(status)
    return sent


def retried(failure: ReadError, after_create: bool) -> bool:
    if not isinstance(failure, ServiceAnswerError):
        return True
    code = failure.service_error
    if failure.status >= 500 or failure.status == 429 or code in THROTTLES:
        return True
    return after_create and code in ABSENT


def asked(
    build: Callable[[str], Request],
    after_create: bool,
    pause: Callable[[float], None],
    clock: Callable[[], str],
) -> tuple[dict[str, Any], int]:
    attempt = 0
    while True:
        attempt += 1
        try:
            return once(build(clock())), attempt
        except ReadError as failure:
            failure.attempts = attempt
            if attempt > len(PAUSES) or not retried(failure, after_create):
                raise
        pause(PAUSES[attempt - 1])


def text_at(answer: dict[str, Any], *path: str) -> str | None:
    found: Any = answer
    for key in path:
        found = found.get(key) if isinstance(found, dict) else None
    return None if found is None else str(found)


def glue_request(own: str | None, database: str, table: str, stamp: str) -> Request:
    body = json.dumps({"DatabaseName": database, "Name": table}).encode()
    headers = {"content-type": "application/x-amz-json-1.1", "x-amz-target": "AWSGlue.GetTable"}
    return signed("glue", "POST", f"{endpoint('glue', own)}/", body, headers, stamp)


def s3tables_request(own: str | None, arn: str, namespace: str, table: str, stamp: str) -> Request:
    query = {"name": table, "namespace": namespace, "tableBucketARN": arn}
    shown = "&".join(f"{key}={quote(value, safe='')}" for key, value in sorted(query.items()))
    url = f"{endpoint('s3tables', own)}/get-table?{shown}"
    return signed("s3tables", "GET", url, b"", {}, stamp)


def glue_version_id(
    own: str | None,
    database: str,
    table: str,
    *,
    after_create: bool = False,
    pause: Callable[[float], None] = time.sleep,
    clock: Callable[[], str] = amz_date,
) -> Read:
    answer, attempts = asked(
        lambda stamp: glue_request(own, database, table, stamp), after_create, pause, clock
    )
    return Read(text_at(answer, "Table", "VersionId"), attempts)


def s3tables_version_token(
    own: str | None,
    arn: str,
    namespace: str,
    table: str,
    *,
    after_create: bool = False,
    pause: Callable[[float], None] = time.sleep,
    clock: Callable[[], str] = amz_date,
) -> Read:
    answer, attempts = asked(
        lambda stamp: s3tables_request(own, arn, namespace, table, stamp),
        after_create,
        pause,
        clock,
    )
    return Read(text_at(answer, "versionToken"), attempts)
