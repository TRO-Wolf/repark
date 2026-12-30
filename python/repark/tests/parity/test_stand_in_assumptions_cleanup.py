from __future__ import annotations

import importlib.util
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import ModuleType
from typing import Any

import pytest
from _acceptance import ACCEPTANCE_NAMESPACE, LEG_ENV, RUN_ATTEMPT_ENV, RUN_ID_ENV, run_table_prefix
from test_aws_acceptance_stand_in_assumptions import (
    CELLS,
    NAMES,
    TOKENS_STEM,
    VERSIONS_STEM,
    leg_tables,
    written,
)

SCRIPT = Path(__file__).resolve().parents[4] / "scripts" / "aws_acceptance_cleanup.py"
WAREHOUSE = "s3://example-scratch/wh"
BASE = f"wh/{ACCEPTANCE_NAMESPACE}"
TABLE_BUCKET = "the-table-bucket"
RUN = {RUN_ID_ENV: "40000000001", RUN_ATTEMPT_ENV: "2", LEG_ENV: "si"}
OTHERS = (
    {RUN_ID_ENV: "40000000001", RUN_ATTEMPT_ENV: "2", LEG_ENV: "acc"},
    {RUN_ID_ENV: "40000000001", RUN_ATTEMPT_ENV: "1", LEG_ENV: "si"},
    {RUN_ID_ENV: "400000000011", RUN_ATTEMPT_ENV: "2", LEG_ENV: "si"},
)
NOW = datetime.now(UTC)
OLD = NOW - timedelta(hours=48)


def load_cleanup() -> ModuleType:
    spec = importlib.util.spec_from_file_location("aws_acceptance_cleanup", SCRIPT)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


cleanup = load_cleanup()


class Fixed:
    def __init__(self, pages: list[dict[str, Any]]) -> None:
        self.pages = pages

    def paginate(self, **_: Any) -> list[dict[str, Any]]:
        return self.pages


class Keys:
    def __init__(self, keys: list[str]) -> None:
        self.keys = keys

    def paginate(self, **sent: Any) -> list[dict[str, Any]]:
        found = [{"Key": key} for key in self.keys if key.startswith(sent["Prefix"])]
        return [{"Contents": found}]


class Service:
    def __init__(self, tables: list[dict[str, Any]], keys: list[str] | None = None) -> None:
        self.tables = tables
        self.keys = keys or []
        self.deleted: list[str] = []

    def get_paginator(self, operation: str) -> Any:
        if operation == "list_objects_v2":
            return Keys(self.keys)
        listed = "TableList" if operation == "get_tables" else "tables"
        return Fixed([{listed: self.tables}])

    def batch_delete_table(self, **sent: Any) -> dict[str, Any]:
        self.deleted.extend(sent["TablesToDelete"])
        return {"Errors": []}

    def delete_table(self, **sent: Any) -> dict[str, Any]:
        self.deleted.append(sent["name"])
        return {}

    def delete_objects(self, **sent: Any) -> dict[str, Any]:
        self.deleted.extend(item["Key"] for item in sent["Delete"]["Objects"])
        return {"Errors": []}


def every_spelling(names: list[str]) -> list[str]:
    return sorted({spelling for name in names for spelling in (name, name.lower())})


def glue_entry(name: str, directory: str, created: datetime) -> dict[str, Any]:
    location = f"{WAREHOUSE}/{ACCEPTANCE_NAMESPACE}/{directory}"
    return {"Name": name, "CreateTime": created, "StorageDescriptor": {"Location": location}}


def world(created: datetime) -> tuple[dict[str, Service], list[str], list[str], list[str]]:
    ours = leg_tables(run_table_prefix(RUN))
    s3_names = every_spelling(ours["s3tables"])
    glue_dirs = ours["glue"]
    glue_names = [directory.lower() for directory in glue_dirs]
    keys = [f"{BASE}/{directory}/metadata/00000-a.metadata.json" for directory in glue_dirs]
    others = [leg_tables(run_table_prefix(other)) for other in OTHERS]
    other_s3 = [name for found in others for name in found["s3tables"]]
    other_dirs = [name for found in others for name in found["glue"]]
    s3tables = [{"name": name, "createdAt": created} for name in s3_names]
    s3tables += [{"name": name, "createdAt": NOW} for name in [*other_s3, "ice_read_perf_bench"]]
    glue = [glue_entry(name.lower(), name, created) for name in glue_dirs]
    glue += [glue_entry(name.lower(), name, NOW) for name in other_dirs]
    other_keys = [f"{BASE}/{name}/metadata/00000-b.metadata.json" for name in other_dirs]
    clients = {
        "glue": Service(glue),
        "s3": Service([], [*keys, *other_keys]),
        "s3tables": Service(s3tables),
    }
    return clients, s3_names, glue_names, keys


@pytest.fixture
def environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("REPARK_ACCEPT_WAREHOUSE", WAREHOUSE)
    monkeypatch.setenv("TABLE_BUCKET_ARN", TABLE_BUCKET)


def test_every_name_the_leg_can_create_carries_its_run_prefix_for_the_cleanup() -> None:
    prefix = run_table_prefix(RUN)
    ours = leg_tables(prefix)
    assert len(ours["s3tables"]) == len(NAMES) + 2
    assert ours["glue"][1:] == [f"{prefix}{VERSIONS_STEM}"]
    assert ours["s3tables"][-1] == f"{prefix}{TOKENS_STEM}"
    assert {cell.name for cell in CELLS} == {
        "names",
        "drop",
        "capitals",
        "versions",
        "tokens",
        "refused",
        "absent",
    }
    leads = {written(name, prefix)[0] for name in NAMES}
    assert {"_", "7", "t"} == leads
    for name in every_spelling([*ours["s3tables"], *ours["glue"]]):
        assert cleanup.run_prefix_of(name) == prefix, name
        cleanup.assert_deletable(name)
    assert {len(written(name, prefix).encode()) for name in NAMES if name.size} == {255, 256}


@pytest.mark.usefixtures("environment")
def test_the_leg_cleanup_removes_every_table_the_leg_can_create_and_nothing_else() -> None:
    clients, s3_names, glue_names, keys = world(NOW)
    argv = ["--run-prefix", run_table_prefix(RUN), "--execute"]
    assert cleanup.main(argv, clients.__getitem__) == 0
    assert sorted(clients["s3tables"].deleted) == s3_names
    assert clients["glue"].deleted == glue_names
    assert clients["s3"].deleted == keys


@pytest.mark.usefixtures("environment")
def test_the_backstop_removes_every_table_of_an_old_run_of_the_leg() -> None:
    clients, s3_names, glue_names, keys = world(OLD)
    argv = ["--older-than-hours", "24", "--execute"]
    assert cleanup.main(argv, clients.__getitem__) == 0
    assert sorted(clients["s3tables"].deleted) == s3_names
    assert clients["glue"].deleted == glue_names
    assert clients["s3"].deleted == keys
