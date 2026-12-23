"""Remove the scratch tables of finished aws-acceptance runs; dry run unless --execute."""

from __future__ import annotations

import argparse
import os
import re
import sys
import time
from collections import defaultdict
from collections.abc import Callable, Iterable, Iterator, Sequence
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from typing import Any, NamedTuple
from urllib.parse import urlparse

SCRATCH_NAMESPACE = "testing_repark_acceptance"
RUN_PREFIX = re.compile(r"testing_r[0-9]+a[0-9]+_(?:acc|u|x|fm|cf|sa|si)_")
RUN_GROUP = re.compile(r"testing_r[0-9]+a[0-9]+_(?:(?:acc|u|x|fm|cf|sa|si)_)?")
STEM_OF_PREFIX = re.compile(r"testing_(r[0-9]+a[0-9]+_(?:acc|u|x|fm|cf|sa|si)_)")
LEADING_CHARACTER = re.compile(r"[_0-9](?=testing_r[0-9]+a[0-9]+_si_)")
RUN_SHAPE_START = "testing_r"
PLACEHOLDER_WAREHOUSE = "s3://example-warehouse/"
BUCKET_NAME = re.compile(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]")
ORPHAN_MODES = ("report", "delete")
ORPHAN_LIMIT = 25_000
GLUE_DELETE_BATCH = 100
S3_DELETE_BATCH = 1000
S3TABLES_WORKERS = 16
RETRY_ATTEMPTS = 5
RETRY_BASE_SECONDS = 0.5
BOTO_MAX_ATTEMPTS = 10
LEFT_SHOWN = 50
THROTTLE_CODES = frozenset(
    {
        "InternalError",
        "RequestLimitExceeded",
        "RequestThrottled",
        "RequestThrottledException",
        "ServiceUnavailable",
        "ServiceUnavailableException",
        "SlowDown",
        "Throttling",
        "ThrottlingException",
        "TooManyRequestsException",
    }
)
MISSING_CODES = frozenset({"EntityNotFoundException", "NotFoundException"})
ClientFactory = Callable[[str], Any]
DESCRIPTION = (
    "Delete the tables, every object under the prefix and the S3 path-write objects of one"
    " run-and-leg prefix (testing_r<digits>a<digits>_<acc|u|x|fm|cf|sa|si>_), or the tables of"
    " every run prefix whose newest table is older than N hours and the unclaimed objects of every"
    " run prefix that is wholly older, from the Glue scratch database, the warehouse scratch prefix"
    " and the S3 Tables scratch namespace."
    " Dry run unless --execute."
)


class ScratchTable(NamedTuple):
    """One catalog table: its name, creation time and storage location (Glue only)."""

    name: str
    created_at: datetime
    location: str | None


def validate_run_prefix(prefix: str) -> str:
    """Return ``prefix`` when it is ``testing_r<digits>a<digits>_<leg>_`` for a known leg."""
    if RUN_PREFIX.fullmatch(prefix) is None:
        raise ValueError(
            "run prefix must match testing_r<digits>a<digits>_<acc|u|x|fm|cf|sa|si>_,"
            f" got {prefix!r}"
        )
    return prefix


def run_prefix_of(name: str) -> str | None:
    """The run-and-leg (or bare run) prefix of a name, after one ``si`` lead; else None."""
    lead = LEADING_CHARACTER.match(name)
    matched = RUN_GROUP.match(name, 0 if lead is None else lead.end())
    return None if matched is None else matched.group(0)


def assert_deletable(name: str) -> None:
    """Raise ValueError unless ``name`` has the run shape; the bench is excluded by shape."""
    if run_prefix_of(name) is None:
        raise ValueError(f"refusing {name!r}: not a testing_r<digits>a<digits>_ scratch table")


def select_by_prefix(tables: Iterable[ScratchTable], prefix: str) -> list[ScratchTable]:
    """The tables whose run prefix is exactly ``prefix``, sorted by name."""
    validate_run_prefix(prefix)
    return sorted(table for table in tables if run_prefix_of(table.name) == prefix)


def select_older_than(
    tables: Iterable[ScratchTable], hours: float, now: datetime
) -> list[ScratchTable]:
    """Tables of every run prefix whose newest table is older than ``hours``, sorted by name."""
    newest: dict[str, datetime] = {}
    members: dict[str, list[ScratchTable]] = defaultdict(list)
    for table in tables:
        prefix = run_prefix_of(table.name)
        if prefix is None:
            continue
        members[prefix].append(table)
        stamp = zoned_or_now(table.created_at, now)
        newest[prefix] = max(newest.get(prefix, stamp), stamp)
    cutoff = now - timedelta(hours=hours)
    return sorted(
        table for prefix, group in members.items() if newest[prefix] < cutoff for table in group
    )


def zoned_or_now(stamp: datetime | None, now: datetime) -> datetime:
    """``stamp`` when it carries a zone; a missing or zoneless time counts as ``now``."""
    if stamp is None or stamp.utcoffset() is None:
        return now
    return stamp


def warehouse_problem(warehouse: str) -> str | None:
    """Why ``warehouse`` is not a real ``s3://bucket[/prefix]`` location, or None."""
    if not warehouse.startswith("s3://"):
        return "it is not an s3:// location"
    if warehouse.rstrip("/").startswith(PLACEHOLDER_WAREHOUSE.rstrip("/")):
        return "it is the placeholder bucket"
    if any(mark in warehouse for mark in "?#;") or not warehouse.isprintable():
        return "it carries a query, a fragment, a parameter or an unprintable character"
    if any(character.isspace() for character in warehouse):
        return "it carries a blank"
    bucket, _, prefix = warehouse.removeprefix("s3://").partition("/")
    if BUCKET_NAME.fullmatch(bucket) is None:
        return "its bucket is empty or not an S3 bucket name"
    segments = prefix.rstrip("/").split("/") if prefix.rstrip("/") else []
    if any(segment in ("", ".", "..") for segment in segments):
        return "its prefix has an empty, '.' or '..' segment"
    return None


def chunked[Item](items: Sequence[Item], size: int) -> Iterator[Sequence[Item]]:
    """Consecutive slices of ``items`` holding at most ``size`` entries."""
    for start in range(0, len(items), size):
        yield items[start : start + size]


def error_code(error: BaseException) -> str:
    """The AWS error code an exception carries, else its class name."""
    response = getattr(error, "response", None)
    if isinstance(response, dict):
        code = (response.get("Error") or {}).get("Code")
        if code:
            return str(code)
    return type(error).__name__


def pause(seconds: float) -> None:
    """Sleep between two attempts of a throttled call."""
    time.sleep(seconds)


def backoff(attempt: int) -> None:
    """Wait before attempt ``attempt + 1``, doubling from the base delay."""
    pause(RETRY_BASE_SECONDS * 2 ** (attempt - 1))


def call_with_retries[Result](operation: Callable[[], Result]) -> Result:
    """Run ``operation``; a throttling error is retried up to RETRY_ATTEMPTS times."""
    attempt = 1
    while True:
        try:
            return operation()
        except Exception as error:
            if attempt >= RETRY_ATTEMPTS or error_code(error) not in THROTTLE_CODES:
                raise
        backoff(attempt)
        attempt += 1


def name_left(service: str, names: Sequence[str]) -> None:
    """Print what a failed cleanup leaves behind, at most LEFT_SHOWN names."""
    if not names:
        return
    shown = ", ".join(names[:LEFT_SHOWN])
    more = f" and {len(names) - LEFT_SHOWN} more" if len(names) > LEFT_SHOWN else ""
    print(f"{service}: left {len(names)}: {shown}{more}", file=sys.stderr)


def scratch_prefix(warehouse: str) -> str:
    """The warehouse scratch prefix ``<warehouse>/<namespace>/`` with one trailing slash."""
    return f"{warehouse.rstrip('/')}/{SCRATCH_NAMESPACE}/"


def location_under_scratch(location: str | None, warehouse: str) -> bool:
    """True when ``location`` is strictly below the warehouse scratch prefix."""
    if not location:
        return False
    prefix = scratch_prefix(warehouse)
    normalized = location.rstrip("/") + "/"
    if ".." in normalized.split("/") or not normalized.startswith(prefix):
        return False
    return normalized != prefix


def list_glue_tables(glue: Any, database: str) -> list[ScratchTable]:
    """Every table of the Glue database as a ScratchTable."""
    pages = call_with_retries(
        lambda: list(glue.get_paginator("get_tables").paginate(DatabaseName=database))
    )
    tables = []
    for page in pages:
        for entry in page.get("TableList", []):
            location = (entry.get("StorageDescriptor") or {}).get("Location")
            tables.append(ScratchTable(entry["Name"], entry["CreateTime"], location))
    return tables


def list_s3tables(client: Any, table_bucket_arn: str, namespace: str) -> list[ScratchTable]:
    """Every table of the S3 Tables namespace as a ScratchTable."""
    paginator = client.get_paginator("list_tables")
    pages = call_with_retries(
        lambda: list(paginator.paginate(tableBucketARN=table_bucket_arn, namespace=namespace))
    )
    tables = []
    for page in pages:
        for entry in page.get("tables", []):
            tables.append(ScratchTable(entry["name"], entry["createdAt"], None))
    return tables


def delete_glue_batch(glue: Any, database: str, batch: Sequence[str]) -> list[str]:
    """Delete one batch of names, retrying throttled entries; return the names not deleted."""
    pending, left, attempt = list(batch), [], 1
    while pending:
        try:
            response = call_with_retries(
                lambda names=pending: glue.batch_delete_table(
                    DatabaseName=database, TablesToDelete=names
                )
            )
        except Exception as error:
            print(f"glue: a batch of {len(pending)} failed: {error_code(error)}", file=sys.stderr)
            return left + pending
        throttled = []
        for entry in response.get("Errors", []):
            code = (entry.get("ErrorDetail") or {}).get("ErrorCode")
            if code in THROTTLE_CODES and attempt < RETRY_ATTEMPTS:
                throttled.append(entry["TableName"])
            elif code not in MISSING_CODES:
                left.append(entry["TableName"])
        if throttled:
            backoff(attempt)
        pending, attempt = throttled, attempt + 1
    return left


def delete_glue_tables(glue: Any, database: str, tables: Sequence[ScratchTable]) -> list[str]:
    """Batch-delete the tables from Glue; return the names of every table not deleted."""
    for table in tables:
        assert_deletable(table.name)
    names = [table.name for table in tables]
    failed: list[str] = []
    for batch in chunked(names, GLUE_DELETE_BATCH):
        failed.extend(delete_glue_batch(glue, database, batch))
    return failed


def delete_s3table(client: Any, table_bucket_arn: str, namespace: str, name: str) -> bool:
    """Delete one S3 Tables table, retrying throttling; True once the table is gone."""
    try:
        call_with_retries(
            lambda: client.delete_table(
                tableBucketARN=table_bucket_arn, namespace=namespace, name=name
            )
        )
    except Exception as error:
        if error_code(error) in MISSING_CODES:
            return True
        print(f"s3tables: {name} failed: {error_code(error)}", file=sys.stderr)
        return False
    return True


def delete_s3tables(
    client: Any,
    table_bucket_arn: str,
    namespace: str,
    tables: Sequence[ScratchTable],
    workers: int = 1,
) -> list[str]:
    """Delete the tables, ``workers`` at a time; return the names that failed, in input order."""
    for table in tables:
        assert_deletable(table.name)
    names = [table.name for table in tables]
    if workers <= 1:
        gone = [delete_s3table(client, table_bucket_arn, namespace, name) for name in names]
    else:
        with ThreadPoolExecutor(max_workers=workers) as pool:
            gone = list(
                pool.map(
                    lambda name: delete_s3table(client, table_bucket_arn, namespace, name), names
                )
            )
    return [name for name, done in zip(names, gone, strict=True) if not done]


def scratch_object_keys(s3: Any, location: str, warehouse: str) -> list[tuple[str, str]]:
    """The (bucket, key) pairs under ``location``; empty unless it sits under the scratch prefix."""
    if not location_under_scratch(location, warehouse):
        return []
    parsed = urlparse(location)
    if parsed.scheme != "s3":
        return []
    prefix = parsed.path.lstrip("/").rstrip("/") + "/"
    keys = []
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=parsed.netloc, Prefix=prefix):
        keys.extend((parsed.netloc, entry["Key"]) for entry in page.get("Contents", []))
    return keys


def delete_object_batch(s3: Any, bucket: str, batch: Sequence[str]) -> list[str]:
    """Delete one batch of keys, retrying throttled keys; return the keys not deleted."""
    pending, left, attempt = list(batch), [], 1
    while pending:
        try:
            response = call_with_retries(
                lambda keys=pending: s3.delete_objects(
                    Bucket=bucket,
                    Delete={"Objects": [{"Key": key} for key in keys], "Quiet": True},
                )
            )
        except Exception as error:
            print(f"s3: a batch of {len(pending)} failed: {error_code(error)}", file=sys.stderr)
            return left + pending
        throttled = []
        for entry in response.get("Errors", []):
            if entry.get("Code") in THROTTLE_CODES and attempt < RETRY_ATTEMPTS:
                throttled.append(entry["Key"])
            else:
                left.append(str(entry.get("Key", "")))
        if throttled:
            backoff(attempt)
        pending, attempt = throttled, attempt + 1
    return left


def refused_scratch_objects(s3: Any, objects: Sequence[tuple[str, str]]) -> list[tuple[str, str]]:
    """Delete the (bucket, key) pairs in batches; return the pairs not deleted."""
    by_bucket: dict[str, list[str]] = defaultdict(list)
    for bucket, key in objects:
        by_bucket[bucket].append(key)
    refused: list[tuple[str, str]] = []
    for bucket, keys in by_bucket.items():
        for batch in chunked(keys, S3_DELETE_BATCH):
            refused.extend((bucket, key) for key in delete_object_batch(s3, bucket, batch))
    return refused


def delete_scratch_objects(s3: Any, objects: Sequence[tuple[str, str]]) -> int:
    """Delete the (bucket, key) pairs in batches; return how many objects were not deleted."""
    return len(refused_scratch_objects(s3, objects))


def build_parser() -> argparse.ArgumentParser:
    """The command line: a run prefix or an age, and the execute switch."""
    parser = argparse.ArgumentParser(description=DESCRIPTION)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument(
        "--run-prefix", help="the run-and-leg prefix testing_r<digits>a<digits>_<leg>_"
    )
    mode.add_argument("--older-than-hours", type=float, help="remove every run prefix older")
    parser.add_argument("--execute", action="store_true", help="delete; without it, only report")
    parser.add_argument(
        "--orphans",
        choices=ORPHAN_MODES,
        default="report",
        help="age mode: report the unclaimed objects of old run prefixes, or delete them",
    )
    parser.add_argument(
        "--orphan-limit",
        type=int,
        default=ORPHAN_LIMIT,
        help="age mode, delete: delete nothing when more unclaimed objects than this are found",
    )
    return parser


def select_tables(
    tables: Sequence[ScratchTable], prefix: str | None, hours: float | None, now: datetime
) -> list[ScratchTable]:
    """Apply the one selection mode the command line chose."""
    if prefix is not None:
        return select_by_prefix(tables, prefix)
    if hours is None or hours <= 0:
        raise ValueError("--older-than-hours must be positive")
    return select_older_than(tables, hours, now)


def location_is_direct_child(location: str | None, warehouse: str) -> bool:
    """True when ``location`` is exactly ``<warehouse scratch prefix>/<one segment>``."""
    if not location:
        return False
    parent = location.rstrip("/").rsplit("/", 1)[0] + "/"
    return parent == scratch_prefix(warehouse)


def location_leaf(table: ScratchTable) -> str | None:
    """The last path segment of the table's location, or None without a location."""
    if not table.location:
        return None
    return table.location.rstrip("/").rsplit("/", 1)[-1]


def folded_own_directory(leaf: str | None, name: str) -> bool:
    """True when Glue folded ``leaf`` to ``name``: equal in lower case, with one run prefix."""
    if leaf is None or leaf.lower() != name or run_prefix_of(name) is None:
        return False
    return run_prefix_of(leaf) == run_prefix_of(name)


def classify_locations(
    chosen: Sequence[ScratchTable], warehouse: str
) -> tuple[list[ScratchTable], list[ScratchTable], list[ScratchTable]]:
    """Split the chosen Glue tables into own-directory, twin and anomalous locations."""
    names = {t.name for t in chosen}
    sound, twins, anomalies = [], [], []
    for table in chosen:
        leaf = location_leaf(table)
        if not location_is_direct_child(table.location, warehouse):
            anomalies.append(table)
        elif leaf == table.name or folded_own_directory(leaf, table.name):
            sound.append(table)
        elif leaf in names:
            twins.append(table)
        else:
            anomalies.append(table)
    for table in anomalies:
        print(f"glue: kept {table.name}: unexpected location {table.location!r}", file=sys.stderr)
    return sound, twins, anomalies


def clean_glue(
    glue: Any, s3: Any, warehouse: str, chosen: Sequence[ScratchTable], execute: bool
) -> int:
    """Report or perform the Glue deletes, then the objects of each deleted table; failures.

    A twin entry points at the directory of another selected table: its entry goes, its objects
    do not. A table whose location is neither its own directory nor a selected sibling's, or lies
    outside the scratch prefix, is kept with its objects and counted as a failure.
    """
    sound, twins, anomalies = classify_locations(chosen, warehouse)
    objects = {t.name: scratch_object_keys(s3, t.location or "", warehouse) for t in sound}
    selected = sum(len(keys) for keys in objects.values())
    deletable = sound + twins
    print(f"glue: {len(deletable)} tables, {selected} objects selected", flush=True)
    if not execute:
        return len(anomalies)
    failed = delete_glue_tables(glue, SCRATCH_NAMESPACE, deletable)
    removable = [key for name, keys in objects.items() if name not in failed for key in keys]
    refused = refused_scratch_objects(s3, removable)
    print(
        f"glue: deleted {len(deletable) - len(failed)} tables, {len(removable)} objects", flush=True
    )
    name_left("glue", [*(table.name for table in anomalies), *failed])
    name_left("s3", [key for _, key in refused])
    return len(anomalies) + len(failed) + len(refused)


def path_object_stem(prefix: str) -> str:
    """The path-write object stem ``u12s3path_r<digits>a<digits>_<leg>_`` of a prefix."""
    matched = STEM_OF_PREFIX.fullmatch(validate_run_prefix(prefix))
    if matched is None:
        raise ValueError(f"no object stem for {prefix!r}")
    return f"u12s3path_{matched.group(1)}"


def path_object_keys(s3: Any, warehouse: str, prefix: str) -> list[tuple[str, str]]:
    """The (bucket, key) pairs of the leg's path-write objects below the scratch prefix."""
    stem = path_object_stem(prefix)
    return [(item.bucket, item.key) for item in list_scratch_objects(s3, warehouse, stem)]


class ScratchObject(NamedTuple):
    """One object below the scratch prefix: bucket, key, top directory, modification time."""

    bucket: str
    key: str
    top: str
    modified: datetime | None
    size: int = 0


def list_scratch_objects(s3: Any, warehouse: str, start: str) -> list[ScratchObject]:
    """Every object whose key starts with the scratch prefix plus ``start``, in one listing."""
    parsed = urlparse(scratch_prefix(warehouse))
    if parsed.scheme != "s3":
        return []
    base = parsed.path.lstrip("/")
    key_prefix = f"{base}{start}"
    paginator = s3.get_paginator("list_objects_v2")
    pages = call_with_retries(
        lambda: list(paginator.paginate(Bucket=parsed.netloc, Prefix=key_prefix))
    )
    found = []
    for page in pages:
        for entry in page.get("Contents", []):
            key = entry["Key"]
            if key.startswith(key_prefix):
                top = key[len(base) :].split("/", 1)[0]
                stamp, size = entry.get("LastModified"), int(entry.get("Size") or 0)
                found.append(ScratchObject(parsed.netloc, key, top, stamp, size))
    return found


def location_top(location: str | None, warehouse: str) -> str | None:
    """The first directory below the scratch prefix that ``location`` lies in, else None."""
    if not location or not location_under_scratch(location, warehouse):
        return None
    normalized = location.rstrip("/") + "/"
    return normalized[len(scratch_prefix(warehouse)) :].split("/", 1)[0]


def protected_tops(tables: Iterable[ScratchTable], warehouse: str) -> set[str]:
    """The top directories a table's name or location claims; their objects stay."""
    tops = set()
    for table in tables:
        tops.add(table.name)
        top = location_top(table.location, warehouse)
        if top is not None:
            tops.add(top)
    return tops


def clean_glue_run(
    glue: Any,
    s3: Any,
    warehouse: str,
    prefix: str,
    chosen: Sequence[ScratchTable],
    execute: bool,
    claims: Sequence[ScratchTable] = (),
) -> int:
    """Delete one prefix's Glue entries, then every object the prefix listing finds; failures."""
    sound, twins, anomalies = classify_locations(chosen, warehouse)
    listed = [
        item
        for item in list_scratch_objects(s3, warehouse, validate_run_prefix(prefix))
        if run_prefix_of(item.top) == prefix
    ]
    deletable = sound + twins
    print(f"glue: {len(deletable)} tables, {len(listed)} objects selected", flush=True)
    if not execute:
        return len(anomalies)
    failed = delete_glue_tables(glue, SCRATCH_NAMESPACE, deletable)
    remaining = [*anomalies, *(table for table in deletable if table.name in failed)]
    gone = {table.name for table in deletable} - set(failed)
    others = [table for table in claims if table.name not in gone]
    kept = protected_tops([*remaining, *others], warehouse)
    removable = [(item.bucket, item.key) for item in listed if item.top not in kept]
    refused = refused_scratch_objects(s3, removable)
    print(
        f"glue: deleted {len(deletable) - len(failed)} tables,"
        f" {len(removable) - len(refused)} objects",
        flush=True,
    )
    name_left("glue", [table.name for table in remaining])
    name_left("s3", [key for _, key in refused])
    return len(anomalies) + len(failed) + len(refused)


def report_orphans(groups: dict[str, list[ScratchObject]]) -> None:
    """Print each old run prefix's unclaimed objects: count, bytes, oldest and newest time."""
    for shown, group in enumerate(sorted(groups)):
        if shown == LEFT_SHOWN:
            print(f"s3 orphan objects: and {len(groups) - LEFT_SHOWN} more run prefixes")
            break
        items = groups[group]
        stamps = sorted(item.modified for item in items if item.modified is not None)
        size = sum(item.size for item in items)
        print(
            f"s3 orphan objects: {group}: {len(items)} objects, {size} bytes,"
            f" oldest {stamps[0].isoformat()}, newest {stamps[-1].isoformat()}",
            flush=True,
        )


def clean_orphan_objects(
    s3: Any,
    warehouse: str,
    tables: Sequence[ScratchTable],
    hours: float,
    now: datetime,
    execute: bool,
    mode: str = "report",
    limit: int = ORPHAN_LIMIT,
) -> int:
    """Report, or with ``delete`` remove, unclaimed objects of wholly old run prefixes; failures."""
    claimed = protected_tops(tables, warehouse)
    newest: dict[str, datetime] = {}
    for table in tables:
        group = run_prefix_of(table.name)
        if group is not None:
            stamp = zoned_or_now(table.created_at, now)
            newest[group] = max(newest.get(group, stamp), stamp)
    orphans: dict[str, list[ScratchObject]] = defaultdict(list)
    zoneless = 0
    for item in list_scratch_objects(s3, warehouse, RUN_SHAPE_START):
        group = run_prefix_of(item.top)
        if group is None or item.top in claimed:
            continue
        orphans[group].append(item)
        zoneless += item.modified is None or item.modified.utcoffset() is None
        stamp = zoned_or_now(item.modified, now)
        newest[group] = max(newest.get(group, stamp), stamp)
    cutoff = now - timedelta(hours=hours)
    old = {group: items for group, items in orphans.items() if newest[group] < cutoff}
    chosen = [(item.bucket, item.key) for items in old.values() for item in items]
    report_orphans(old)
    print(f"s3 orphan objects: {len(chosen)} selected in {len(old)} run prefixes", flush=True)
    if zoneless:
        print(f"s3 orphan objects: {zoneless} without a zoned time counted as new", flush=True)
    if not execute or mode != "delete":
        return 0
    if len(chosen) > limit:
        print(f"s3 orphan objects: {len(chosen)} is over the limit of {limit}", file=sys.stderr)
        name_left("s3 orphan objects", [key for _, key in chosen])
        return 1
    refused = refused_scratch_objects(s3, chosen)
    print(f"s3 orphan objects: deleted {len(chosen) - len(refused)}", flush=True)
    name_left("s3", [key for _, key in refused])
    return len(refused)


def drop_run_tables(
    catalog: str, prefix: str, names: Sequence[str], client: Any, table_bucket_arn: str = ""
) -> list[str]:
    """Delete catalog entries of one run-and-leg prefix by name; return the names not deleted."""
    validate_run_prefix(prefix)
    for name in names:
        if run_prefix_of(name) != prefix:
            raise ValueError(f"refusing {name!r}: not a table of {prefix!r}")
    tables = [ScratchTable(name, datetime.now(UTC), None) for name in names]
    if catalog == "glue":
        return delete_glue_tables(client, SCRATCH_NAMESPACE, tables)
    if catalog == "s3tables":
        return delete_s3tables(client, table_bucket_arn, SCRATCH_NAMESPACE, tables)
    raise ValueError(f"catalog must be glue or s3tables, got {catalog!r}")


def clean_path_objects(s3: Any, warehouse: str, prefix: str, execute: bool) -> int:
    """Report or perform the delete of the leg's S3 path-write objects; return failures."""
    objects = path_object_keys(s3, warehouse, prefix)
    print(f"s3 path objects: {len(objects)} selected", flush=True)
    if not execute:
        return 0
    refused = delete_scratch_objects(s3, objects)
    print(f"s3 path objects: deleted {len(objects) - refused}", flush=True)
    return refused


def clean_s3tables(
    client: Any,
    table_bucket_arn: str,
    chosen: Sequence[ScratchTable],
    execute: bool,
    workers: int = S3TABLES_WORKERS,
) -> int:
    """Report or perform the S3 Tables deletes, ``workers`` at a time; return how many failed."""
    print(f"s3tables: {len(chosen)} tables selected", flush=True)
    if not execute:
        return 0
    failed = delete_s3tables(client, table_bucket_arn, SCRATCH_NAMESPACE, chosen, workers)
    print(f"s3tables: deleted {len(chosen) - len(failed)} tables", flush=True)
    name_left("s3tables", failed)
    return len(failed)


def clean_s3tables_listed(
    client: Any,
    table_bucket_arn: str,
    prefix: str | None,
    hours: float | None,
    now: datetime,
    execute: bool,
) -> int:
    """List the S3 Tables namespace, select by the chosen mode, and clean; return failures."""
    listed = list_s3tables(client, table_bucket_arn, SCRATCH_NAMESPACE)
    selected = select_tables(listed, prefix, hours, now)
    return clean_s3tables(client, table_bucket_arn, selected, execute)


def run_step(service: str, step: Callable[[], int]) -> int:
    """Run one cleanup step; a step that stops on an exception is one failure and says so."""
    try:
        return step()
    except Exception as error:
        reason = f"{error_code(error)}: {error}"[:300]
        print(f"{service}: left all: the step stopped on {reason}", file=sys.stderr)
        return 1


def boto3_client(service: str) -> Any:
    """Build a boto3 client with adaptive retries; boto3 is imported here and nowhere earlier."""
    import boto3
    from botocore.config import Config

    config = Config(
        retries={"mode": "adaptive", "max_attempts": BOTO_MAX_ATTEMPTS},
        max_pool_connections=S3TABLES_WORKERS,
    )
    return boto3.client(service, config=config)


def main(argv: Sequence[str] | None = None, clients: ClientFactory | None = None) -> int:
    """Run the cleanup against the environment's AWS account; return the exit status."""
    arguments = build_parser().parse_args(argv)
    if arguments.run_prefix is not None:
        try:
            validate_run_prefix(arguments.run_prefix)
        except ValueError as error:
            print(str(error), file=sys.stderr)
            return 2
    if arguments.older_than_hours is not None and arguments.older_than_hours <= 0:
        print("--older-than-hours must be positive", file=sys.stderr)
        return 2
    warehouse = os.environ.get("REPARK_ACCEPT_WAREHOUSE", "")
    problem = warehouse_problem(warehouse)
    if problem is not None:
        print(f"REPARK_ACCEPT_WAREHOUSE must be a real s3:// location: {problem}", file=sys.stderr)
        return 2
    factory = boto3_client if clients is None else clients
    now = datetime.now(UTC)
    prefix, hours, execute = arguments.run_prefix, arguments.older_than_hours, arguments.execute
    glue = factory("glue")
    s3 = factory("s3")
    failures = 0
    claims: list[ScratchTable] | None = None
    try:
        claims = list_glue_tables(glue, SCRATCH_NAMESPACE)
    except Exception as error:
        print(f"glue: left all: the listing stopped on {error_code(error)}", file=sys.stderr)
        failures += 1
    if claims is not None:
        tables = claims
        chosen = select_tables(tables, prefix, hours, now)
        if prefix is not None:
            failures += run_step(
                "glue", lambda: clean_glue_run(glue, s3, warehouse, prefix, chosen, execute, tables)
            )
        else:
            failures += run_step("glue", lambda: clean_glue(glue, s3, warehouse, chosen, execute))
    if prefix is not None:
        failures += run_step(
            "s3 path objects", lambda: clean_path_objects(s3, warehouse, prefix, execute)
        )
    table_bucket_arn = os.environ.get("TABLE_BUCKET_ARN", "")
    if table_bucket_arn:
        client = factory("s3tables")
        failures += run_step(
            "s3tables",
            lambda: clean_s3tables_listed(client, table_bucket_arn, prefix, hours, now, execute),
        )
    if hours is not None and claims is None:
        print("s3 orphan objects: left all: skipped, the Glue listing failed", file=sys.stderr)
        failures += 1
    elif hours is not None and claims is not None:
        tables = claims
        mode, limit = arguments.orphans, arguments.orphan_limit
        failures += run_step(
            "s3 orphan objects",
            lambda: clean_orphan_objects(s3, warehouse, tables, hours, now, execute, mode, limit),
        )
    if failures:
        print(f"{failures} deletes failed", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
