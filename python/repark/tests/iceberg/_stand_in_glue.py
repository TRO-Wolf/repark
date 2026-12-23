from __future__ import annotations

import json
from typing import Any

from _fake_table_service import GLUE_ACTIONS, FakeTableService, RefusedError
from _stand_in_tables import paged, required

INVALID = "InvalidInputException"
EXISTS = "AlreadyExistsException"
STALE = "ConcurrentModificationException"
ABSENT = "NotFoundException"
ACTIONS = {
    **GLUE_ACTIONS,
    "CreateDatabase": "CreateNamespace",
    "UpdateDatabase": "UpdateNamespace",
    "DeleteDatabase": "DeleteNamespace",
    "UpdateTable": "UpdateTableMetadataLocation",
}
REQUIRED: dict[str, tuple[str, ...]] = {
    "CreateDatabase": ("DatabaseInput",),
    "UpdateDatabase": ("Name", "DatabaseInput"),
    "GetDatabase": ("Name",),
    "DeleteDatabase": ("Name",),
    "GetTables": ("DatabaseName",),
    "GetTable": ("DatabaseName", "Name"),
    "CreateTable": ("DatabaseName",),
    "UpdateTable": ("DatabaseName",),
    "DeleteTable": ("DatabaseName", "Name"),
}


class GlueApi(FakeTableService):
    page = 100

    def __init__(self) -> None:
        super().__init__()
        self.databases: dict[str, dict[str, Any]] = {}

    def glue(self, target: str, body: bytes) -> Any:
        sent = json.loads(body)
        operation = target.removeprefix("AWSGlue.")
        given = sent.get("DatabaseInput") or sent.get("TableInput") or {}
        table = str(sent.get("Name") or given.get("Name") or "").lower()
        space = str(sent.get("DatabaseName") or "").lower() or table
        self.enter(ACTIONS.get(operation, operation), "" if operation == "GetDatabases" else space)
        required(sent, REQUIRED.get(operation, ()), INVALID)
        match operation:
            case "GetDatabases":
                names, token = paged(list(self.namespaces), sent.get("NextToken"), self.page)
                return {"DatabaseList": [self.database(name) for name in names], "NextToken": token}
            case "CreateDatabase":
                required(given, ["Name"], INVALID)
                if space in self.namespaces:
                    raise RefusedError(EXISTS, "Database already exists.")
                self.namespaces[space], self.databases[space] = {}, given
                return {}
            case "GetDatabase":
                return {"Database": self.database(space)}
            case "UpdateDatabase":
                self.database(space)
                self.databases[space] = given
                return {}
            case "DeleteDatabase":
                self.database(space)
                del self.namespaces[space]
                self.databases.pop(space, None)
                return {}
            case "GetTables":
                names, token = paged(list(self.present(space)), sent.get("NextToken"), self.page)
                return {
                    "TableList": [self.entry(space, name) for name in names],
                    "NextToken": token,
                }
            case "GetTable":
                return {"Table": self.entry(space, table)}
            case "CreateTable":
                required(given, ["Name"], INVALID)
                if table in self.present(space):
                    raise RefusedError(EXISTS, "Table already exists.")
                self.keep(space, table, given, 0)
                return {}
            case "UpdateTable":
                required(given, ["Name"], INVALID)
                version = self.entry(space, table)["VersionId"]
                if sent.get("VersionId", version) != version:
                    raise RefusedError(
                        STALE, "Update table failed due to concurrent modifications."
                    )
                self.keep(space, table, given, int(version) + 1)
                return {}
            case "DeleteTable":
                self.entry(space, table)
                del self.namespaces[space][table]
                return {}
        self.unknown.append(target)
        raise RefusedError(ABSENT, f"unscripted {target}")

    def database(self, name: str) -> dict[str, Any]:
        self.present(name)
        return {**self.databases.get(name, {}), "Name": name}

    def present(self, name: str) -> dict[str, dict[str, Any]]:
        if name not in self.namespaces:
            raise RefusedError(ABSENT, f"Database {name} not found.")
        return self.namespaces[name]

    def keep(self, space: str, name: str, given: dict[str, Any], version: int) -> None:
        self.present(space)[name] = {
            "metadataLocation": given.get("Parameters", {}).get("metadata_location"),
            "versionToken": str(version),
            "warehouseLocation": given.get("StorageDescriptor", {}).get("Location", ""),
            "input": given,
        }

    def entry(self, space: str, name: str) -> dict[str, Any]:
        table = self.present(space).get(name)
        if table is None:
            raise RefusedError(ABSENT, f"Entity Not Found: table {name}")
        pointer = {"table_type": "ICEBERG", "metadata_location": table["metadataLocation"]}
        version = table["versionToken"]
        return {
            "Parameters": pointer,
            **table.get("input", {}),
            "Name": name,
            "DatabaseName": space,
            "VersionId": version if version.isdigit() else "1",
        }
