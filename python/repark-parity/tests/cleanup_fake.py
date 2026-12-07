from __future__ import annotations

import threading
from collections import defaultdict
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from typing import Any

BUCKET = "wh-bucket"
WAREHOUSE = f"s3://{BUCKET}/wh/"
BASE = "wh/testing_repark_acceptance/"
TABLE_BUCKET_ARN = "arn:aws:s3tables:r:1:bucket/tb"
THROTTLED = "ThrottlingException"
DENIED = "AccessDeniedException"
OBJECT_SIZE = 100


class AwsError(Exception):
    def __init__(self, code: str) -> None:
        super().__init__(code)
        self.response = {"Error": {"Code": code}}


class FakePaginator:
    def __init__(self, fake: FakeAws, operation: str) -> None:
        self.fake = fake
        self.operation = operation

    def paginate(self, **kwargs: Any) -> Iterator[dict[str, Any]]:
        self.fake.enter(self.operation, kwargs)
        rows = self.fake.rows(self.operation, kwargs)
        size = self.fake.page_size
        for start in range(0, max(len(rows), 1), size):
            yield self.fake.page(self.operation, rows[start : start + size])


class FakeClient:
    def __init__(self, fake: FakeAws, service: str) -> None:
        self.fake = fake
        self.service = service

    def get_paginator(self, name: str) -> FakePaginator:
        return FakePaginator(self.fake, name)

    def batch_delete_table(self, **kwargs: Any) -> dict[str, Any]:
        self.fake.enter("batch_delete_table", kwargs)
        errors = []
        for name in kwargs["TablesToDelete"]:
            code = self.fake.entry_code("batch_delete_table", name)
            if code is None and name not in self.fake.glue:
                code = "EntityNotFoundException"
            if code is None:
                self.fake.glue.pop(name)
                self.fake.log.append(("glue", name))
            else:
                errors.append({"TableName": name, "ErrorDetail": {"ErrorCode": code}})
        return {"Errors": errors}

    def delete_table(self, **kwargs: Any) -> dict[str, Any]:
        self.fake.enter("delete_table", kwargs)
        self.fake.wait_for_peers()
        name = kwargs["name"]
        code = self.fake.entry_code("delete_table", name)
        if code is None and name not in self.fake.s3tables:
            code = "NotFoundException"
        if code is not None:
            raise AwsError(code)
        with self.fake.lock:
            self.fake.s3tables.pop(name)
            self.fake.log.append(("s3tables", name))
        return {}

    def delete_objects(self, **kwargs: Any) -> dict[str, Any]:
        self.fake.enter("delete_objects", kwargs)
        errors = []
        for entry in kwargs["Delete"]["Objects"]:
            key = entry["Key"]
            code = self.fake.entry_code("delete_objects", key)
            if code is None:
                self.fake.objects.pop(key, None)
                self.fake.log.append(("s3", key))
            else:
                errors.append({"Key": key, "Code": code})
        return {"Errors": errors}


class FakeAws:
    def __init__(self, page_size: int = 3) -> None:
        self.now = datetime.now(UTC)
        self.page_size = page_size
        self.glue: dict[str, tuple[datetime, str | None]] = {}
        self.objects: dict[str, datetime | None] = {}
        self.s3tables: dict[str, datetime] = {}
        self.call_faults: dict[str, list[str]] = defaultdict(list)
        self.item_faults: dict[tuple[str, str], list[str]] = defaultdict(list)
        self.denied: set[str] = set()
        self.denied_listings: set[str] = set()
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self.log: list[tuple[str, str]] = []
        self.built: list[str] = []
        self.lock = threading.Lock()
        self.barrier: threading.Barrier | None = None

    def ago(self, hours: float) -> datetime:
        return self.now - timedelta(hours=hours)

    def table(self, name: str, hours: float = 1.0, files: int = 2) -> None:
        self.glue[name] = (self.ago(hours), f"{WAREHOUSE}testing_repark_acceptance/{name}")
        for index in range(files):
            self.objects[f"{BASE}{name}/data/f{index}.parquet"] = self.ago(hours)

    def files(self, top: str, hours: float | None = 1.0, count: int = 2) -> None:
        stamp = None if hours is None else self.ago(hours)
        for index in range(count):
            self.objects[f"{BASE}{top}/metadata/m{index}.json"] = stamp

    def fail(self, operation: str, times: int, code: str = THROTTLED) -> None:
        self.call_faults[operation].extend([code] * times)

    def fail_item(self, operation: str, item: str, times: int, code: str = THROTTLED) -> None:
        self.item_faults[(operation, item)].extend([code] * times)

    def enter(self, operation: str, kwargs: dict[str, Any]) -> None:
        with self.lock:
            self.calls.append((operation, kwargs))
            queue = self.call_faults[operation]
            code = queue.pop(0) if queue else None
        if code is not None:
            raise AwsError(code)

    def entry_code(self, operation: str, item: str) -> str | None:
        with self.lock:
            queue = self.item_faults[(operation, item)]
            if queue:
                return queue.pop(0)
        return DENIED if item in self.denied else None

    def wait_for_peers(self) -> None:
        barrier = self.barrier
        if barrier is not None:
            barrier.wait()

    def rows(self, operation: str, kwargs: dict[str, Any]) -> list[Any]:
        if operation == "get_tables":
            return sorted(self.glue.items())
        if operation == "list_tables":
            return sorted(self.s3tables.items())
        assert kwargs["Bucket"] == BUCKET, kwargs
        if any(str(kwargs["Prefix"]).endswith(end) for end in self.denied_listings):
            raise AwsError("AccessDenied")
        return sorted(item for item in self.objects.items() if item[0].startswith(kwargs["Prefix"]))

    def page(self, operation: str, rows: list[Any]) -> dict[str, Any]:
        if operation == "get_tables":
            entries = [
                {"Name": name, "CreateTime": created, "StorageDescriptor": {"Location": location}}
                for name, (created, location) in rows
            ]
            return {"TableList": entries}
        if operation == "list_tables":
            return {"tables": [{"name": name, "createdAt": created} for name, created in rows]}
        contents = []
        for key, modified in rows:
            entry: dict[str, Any] = {"Key": key, "Size": OBJECT_SIZE}
            if modified is not None:
                entry["LastModified"] = modified
            contents.append(entry)
        return {"Contents": contents} if contents else {}

    def factory(self, service: str) -> FakeClient:
        self.built.append(service)
        return FakeClient(self, service)

    def listings(self) -> list[str]:
        return [kwargs["Prefix"] for name, kwargs in self.calls if name == "list_objects_v2"]

    def keys_under(self, top_prefix: str) -> list[str]:
        return sorted(key for key in self.objects if key.startswith(f"{BASE}{top_prefix}"))
