from __future__ import annotations

import os
from collections.abc import Callable, Iterator, Mapping, MutableMapping
from datetime import UTC, datetime
from email.utils import formatdate
from pathlib import Path
from typing import NamedTuple
from xml.etree import ElementTree
from xml.sax.saxutils import escape

PAGE = 1000
TABLE_BUCKET = "--table-s3"
LIST_PARAMETERS = frozenset(
    {"list-type", "prefix", "delimiter", "start-after", "max-keys", "continuation-token"}
)


class Reply(NamedTuple):
    status: int
    headers: dict[str, str]
    body: bytes


class DirectoryObjects(MutableMapping[str, bytes]):
    def __init__(self, root: Path) -> None:
        self.root = root

    def path(self, key: str) -> Path:
        return self.root / key.lstrip("/")

    def __getitem__(self, key: str) -> bytes:
        try:
            return self.path(key).read_bytes()
        except OSError as error:
            raise KeyError(key) from error

    def __setitem__(self, key: str, held: bytes) -> None:
        path = self.path(key)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(held)

    def __delitem__(self, key: str) -> None:
        try:
            self.path(key).unlink()
        except OSError as error:
            raise KeyError(key) from error

    def __contains__(self, key: object) -> bool:
        return isinstance(key, str) and self.path(key).is_file()

    def __iter__(self) -> Iterator[str]:
        return iter(self.under("/"))

    def __len__(self) -> int:
        return len(self.under("/"))

    def under(self, prefix: str) -> list[str]:
        start = self.path(prefix.rpartition("/")[0])
        found = (
            f"/{Path(folder, name).relative_to(self.root).as_posix()}"
            for folder, _, names in os.walk(start)
            for name in names
        )
        return sorted((key for key in found if key.startswith(prefix)), key=str.encode)

    def stamp(self, key: str) -> tuple[int, float, str]:
        held = self.path(key).stat()
        return held.st_size, held.st_mtime, f'"{held.st_mtime_ns:x}-{held.st_size:x}"'


def refusal(status: int, code: str, message: str) -> Reply:
    body = f"<Error><Code>{code}</Code><Message>{escape(message)}</Message></Error>"
    return Reply(status, {"Content-Type": "application/xml"}, body.encode())


def missing_key() -> Reply:
    return refusal(404, "NoSuchKey", "The specified key does not exist.")


def described(objects: DirectoryObjects, key: str) -> dict[str, str]:
    size, modified, tag = objects.stamp(key)
    return {
        "Content-Length": str(size),
        "ETag": tag,
        "Last-Modified": formatdate(modified, usegmt=True),
        "Accept-Ranges": "bytes",
    }


def head(objects: DirectoryObjects, key: str) -> Reply:
    if key not in objects:
        return Reply(404, {}, b"")
    return Reply(200, described(objects, key), b"")


def get(objects: DirectoryObjects, key: str, wanted: str | None) -> Reply:
    if key not in objects:
        return missing_key()
    held = objects[key]
    headers = described(objects, key)
    if wanted is None:
        return Reply(200, headers, held)
    first, _, last = wanted.removeprefix("bytes=").partition("-")
    start = int(first) if first else max(len(held) - int(last), 0)
    if start >= len(held):
        return refusal(416, "InvalidRange", "The requested range is not satisfiable")
    end = min(int(last), len(held) - 1) if first and last else len(held) - 1
    part = held[start : end + 1]
    headers |= {
        "Content-Length": str(len(part)),
        "Content-Range": f"bytes {start}-{end}/{len(held)}",
    }
    return Reply(206, headers, part)


def unframed(body: bytes) -> bytes:
    parts = []
    while body:
        size, _, rest = body.partition(b"\r\n")
        length = int(size.partition(b";")[0], 16)
        if length == 0:
            break
        parts.append(rest[:length])
        body = rest[length + 2 :]
    return b"".join(parts)


def put(objects: DirectoryObjects, key: str, headers: Mapping[str, str], body: bytes) -> Reply:
    once = headers.get("If-None-Match") == "*" or key.split("/")[1].endswith(TABLE_BUCKET)
    if once and key in objects:
        return refusal(412, "PreconditionFailed", "At least one of the preconditions did not hold")
    framed = "aws-chunked" in headers.get("Content-Encoding", "")
    objects[key] = unframed(body) if framed else body
    return Reply(200, {"ETag": objects.stamp(key)[2]}, b"")


def delete(objects: DirectoryObjects, key: str) -> Reply:
    objects.pop(key, None)
    return Reply(204, {}, b"")


def delete_batch(objects: DirectoryObjects, bucket: str, body: bytes) -> Reply:
    keys = [found.text or "" for found in ElementTree.fromstring(body).iter() if is_key(found)]
    for key in keys:
        objects.pop(f"/{bucket}/{key}", None)
    gone = "".join(f"<Deleted><Key>{escape(key)}</Key></Deleted>" for key in keys)
    body = f"<DeleteResult>{gone}</DeleteResult>".encode()
    return Reply(200, {"Content-Type": "application/xml"}, body)


def is_key(element: ElementTree.Element) -> bool:
    return element.tag.rpartition("}")[2] == "Key"


def listing(objects: DirectoryObjects, bucket: str, query: Mapping[str, str]) -> Reply:
    if bucket.endswith(TABLE_BUCKET):
        return refusal(405, "MethodNotAllowed", "The specified method is not allowed.")
    prefix, delimiter = query.get("prefix", ""), query.get("delimiter", "")
    after = query.get("continuation-token") or query.get("start-after", "")
    page = min(int(query.get("max-keys", PAGE)), PAGE)
    root = f"/{bucket}/"
    entries: list[tuple[str, str]] = []
    folders: set[str] = set()
    for key in objects.under(root + prefix):
        name = key.removeprefix(root)
        folder, cut, _ = (
            name.removeprefix(prefix).partition(delimiter) if delimiter else ("", "", "")
        )
        shown = prefix + folder + cut if cut else name
        if shown in folders or shown.encode() <= after.encode():
            continue
        if cut:
            folders.add(shown)
            entries.append(
                (shown, f"<CommonPrefixes><Prefix>{escape(shown)}</Prefix></CommonPrefixes>")
            )
            continue
        size, modified, tag = objects.stamp(key)
        moment = datetime.fromtimestamp(modified, UTC).strftime("%Y-%m-%dT%H:%M:%S.000Z")
        entries.append(
            (
                shown,
                f"<Contents><Key>{escape(shown)}</Key><Size>{size}</Size>"
                f"<LastModified>{moment}</LastModified><ETag>{escape(tag)}</ETag></Contents>",
            )
        )
    shown_now, rest = entries[:page], entries[page:]
    last = escape(shown_now[-1][0]) if rest else ""
    body = "".join(
        [
            f"<ListBucketResult><Name>{bucket}</Name><KeyCount>{len(shown_now)}</KeyCount>",
            f"<MaxKeys>{page}</MaxKeys><IsTruncated>{str(bool(rest)).lower()}</IsTruncated>",
            f"<NextContinuationToken>{last}</NextContinuationToken>" if rest else "",
            *(entry for _, entry in shown_now),
            "</ListBucketResult>",
        ]
    )
    return Reply(200, {"Content-Type": "application/xml"}, body.encode())


def answer(
    objects: DirectoryObjects,
    command: str,
    key: str,
    query: Mapping[str, str],
    headers: Mapping[str, str],
    body: bytes,
) -> Reply | None:
    bucket, _, name = key.lstrip("/").partition("/")
    if not name:
        if command == "POST" and set(query) == {"delete"}:
            return delete_batch(objects, bucket, body)
        if command == "GET" and "list-type" in query and set(query) <= LIST_PARAMETERS:
            return listing(objects, bucket, query)
        return None
    if query or headers.get("If-Match"):
        return None
    actions: dict[str, Callable[[], Reply]] = {
        "HEAD": lambda: head(objects, key),
        "GET": lambda: get(objects, key, headers.get("Range")),
        "PUT": lambda: put(objects, key, headers, body),
        "DELETE": lambda: delete(objects, key),
    }
    return actions[command]() if command in actions else None
