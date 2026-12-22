from __future__ import annotations

import argparse
import copy
import json
import shutil
import struct
from pathlib import Path
from typing import Any

import fastavro

from repark import ReparkSession

COLUMNS = "(id BIGINT, v DOUBLE, s STRING, p INT)"
ROWS_PER_FILE = 1000


def _template(warehouse: Path) -> Path:
    session = (
        ReparkSession.builder.appName("gen-manifests")
        .config("spark.sql.catalog.hc.type", "hadoop")
        .config("spark.sql.catalog.hc.warehouse", str(warehouse))
        .getOrCreate()
    )
    session.sql("CREATE NAMESPACE hc.ns").collect()
    session.sql(f"CREATE TABLE hc.ns.t {COLUMNS} USING iceberg PARTITIONED BY (p)").collect()
    session.sql("INSERT INTO hc.ns.t VALUES (1, 1.5, 'a', 0)").collect()
    session.stop()
    return warehouse / "ns" / "t"


def _read(path: str) -> tuple[Any, dict[str, str], list[dict[str, Any]]]:
    with Path(path.removeprefix("file://").removeprefix("file:")).open("rb") as handle:
        reader = fastavro.reader(handle)
        header = {k: v for k, v in reader.metadata.items() if not k.startswith("avro.")}
        return json.loads(reader.metadata["avro.schema"]), header, list(reader)


def _write(path: Path, schema: Any, header: dict[str, str], records: list[Any]) -> int:
    with path.open("wb") as handle:
        fastavro.writer(handle, schema, records, metadata=header)
    return path.stat().st_size


def _bounds(low: int, partition: int) -> list[dict[str, Any]]:
    return [
        {"key": 1, "value": struct.pack("<q", low)},
        {"key": 4, "value": struct.pack("<i", partition)},
    ]


def _entry(source: dict[str, Any], table: Path, partition: int, number: int) -> dict[str, Any]:
    entry = copy.deepcopy(source)
    file = entry["data_file"]
    low = number * ROWS_PER_FILE
    file["file_path"] = str(table / f"data/p={partition}/synthetic-{number:08}.parquet")
    file["partition"] = {"p": partition}
    file["record_count"] = ROWS_PER_FILE
    file["lower_bounds"] = _bounds(low, partition)
    file["upper_bounds"] = _bounds(low + ROWS_PER_FILE - 1, partition)
    for key in ("value_counts", "null_value_counts"):
        for item in file[key]:
            item["value"] = ROWS_PER_FILE if key == "value_counts" else 0
    return entry


def build(warehouse: Path, manifests: int, files: int) -> Path:
    """Write a table whose snapshot lists synthetic manifests. Their data files do not exist."""
    table = _template(warehouse)
    hint = table / "metadata/version-hint.text"
    current = table / f"metadata/v{int(hint.read_text())}.metadata.json"
    metadata = json.loads(current.read_text())
    snapshot = metadata["snapshots"][-1]
    list_schema, list_header, (template,) = _read(snapshot["manifest-list"])
    schema, header, (source,) = _read(template["manifest_path"])
    listed = []
    for partition in range(manifests):
        path = table / f"metadata/synthetic-{partition:06}.avro"
        first = partition * files
        entries = [
            _entry(source, table, partition, number) for number in range(first, first + files)
        ]
        item = copy.deepcopy(template)
        item["manifest_path"] = str(path)
        item["manifest_length"] = _write(path, schema, header, entries)
        item["added_files_count"] = files
        item["added_rows_count"] = files * ROWS_PER_FILE
        item["partitions"][0]["lower_bound"] = struct.pack("<i", partition)
        item["partitions"][0]["upper_bound"] = struct.pack("<i", partition)
        listed.append(item)
    target = table / "metadata/synthetic-list.avro"
    _write(target, list_schema, list_header, listed)
    snapshot["manifest-list"] = str(target)
    snapshot["summary"]["total-data-files"] = str(manifests * files)
    snapshot["summary"]["total-records"] = str(manifests * files * ROWS_PER_FILE)
    current.write_text(json.dumps(metadata))
    return table


def main() -> int:
    """Build one bed per manifest count under the output directory."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--manifests", type=int, nargs="+", default=[1, 10, 100, 1000, 10000])
    parser.add_argument("--files", type=int, default=10)
    args = parser.parse_args()
    for count in args.manifests:
        warehouse = (args.out / f"m{count}").resolve()
        shutil.rmtree(warehouse, ignore_errors=True)
        warehouse.mkdir(parents=True)
        table = build(warehouse, count, args.files)
        size = sum(path.stat().st_size for path in table.glob("metadata/*.avro"))
        print(json.dumps({"manifests": count, "files": count * args.files, "avro_bytes": size}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
