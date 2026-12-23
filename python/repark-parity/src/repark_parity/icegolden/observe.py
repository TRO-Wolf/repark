from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any

from .canon import Canon, digest
from .decode import Record, is_puffin, puffin_footer_size, read_footer, read_puffin
from .rows import DELETED, Reader, fingerprint, local

SHOWN_ROWS = 12
UNRANKED = ("column_sizes", "file_size_in_bytes", "split_offsets")
STATISTICS = ("statistics", "partition-statistics")


def current_metadata(table: Path) -> Path | None:
    """Return the metadata file that the version hint names, or None for an absent table."""
    folder = table / "metadata"
    hint = folder / "version-hint.text"
    if hint.is_file():
        return folder / f"v{int(hint.read_text())}.metadata.json"
    if list(folder.glob("*.metadata.json")):
        raise ValueError(f"Missing version hint in {table.name}")
    return None


class Observer:
    """Record everything new under one table directory after each step."""

    def __init__(self, root: Path, table: Path, user: str) -> None:
        """Start before the table exists."""
        self.table = table
        self.canon = Canon(root, table, user)
        self.reader = Reader()
        self.hashes: dict[str, str] = {}
        self.totals: dict[int, Record] = {}
        self.operations: dict[int, str] = {}
        self.stamps: dict[str, int] = {}
        self.visible: dict[tuple[int, int], tuple[list[Any], Record]] = {}
        self.known: set[str] = set()
        self.loose: set[str] = set()
        self.previous: Record | None = None
        self.present = False

    def _forget(self) -> list[str]:
        """Start a new life for a dropped table and return the files that the drop left."""
        left = sorted(self.canon.place(name) for name in self.known)
        shared, canon = self.canon.shared, self.canon
        self.canon = Canon(Path(canon.root), self.table, canon.user)
        self.canon.shared = shared
        self.reader = Reader()
        self.hashes = {}
        self.totals, self.operations, self.stamps, self.visible = {}, {}, {}, {}
        self.loose = set(self.known)
        self.previous = None
        return left

    def _scan(self, findings: list[str]) -> list[str]:
        current = {str(path) for path in self.table.rglob("*") if path.is_file()}
        for name in sorted(current):
            path = Path(name)
            if path.name == "version-hint.text" or path.suffix == ".crc":
                continue
            content = path.read_bytes()
            value = hashlib.sha256(content).hexdigest()
            if self.hashes.setdefault(name, value) != value:
                findings.append(f"rewritten in place: {self.canon.place(name)}")
            self.canon.sizes[name] = len(content)
        gone = [name for name in self.hashes if name not in current and name in self.known]
        self.known = {name for name in current if name in self.hashes}
        return gone

    def _sizes(self, snapshot: Record) -> Record:
        totals = {"added": 0, "removed": 0, "total": 0}
        for manifest in self.reader.container(snapshot["manifest-list"]).records:
            own = manifest["added_snapshot_id"] == snapshot["snapshot-id"]
            for entry in self.reader.container(manifest["manifest_path"]).records:
                file = entry["data_file"]
                size = file.get("content_size_in_bytes") or file["file_size_in_bytes"]
                if entry["status"] != DELETED:
                    totals["total"] += size
                if own and entry["snapshot_id"] in (None, snapshot["snapshot-id"]):
                    totals["added"] += size if entry["status"] == 1 else 0
                    totals["removed"] += size if entry["status"] == DELETED else 0
        return totals

    def _register(self, file: Record, exact: bool) -> None:
        path = local(file["file_path"])
        if not path.is_file():
            return
        if is_puffin(path):
            for blob in read_puffin(path)["blobs"]:
                self.canon.blobs.add((str(path), blob["offset"], blob["length"]))
            return
        self.canon.parquet[str(path)] = read_footer(path)
        if exact and file["content"] == 0:
            self.canon.exact.add(str(path))

    def _removed(self, file: Record) -> Record:
        out: Record = {}
        for path, positions in self.reader.positions(file).items():
            rows = self.reader.stored(path)
            out[self.canon.place(path)] = {
                "count": len(positions),
                "sha256": fingerprint([rows[position] for position in positions]),
                "ordered": positions == sorted(set(positions)),
            }
        return out

    def _puffin(self, path: Path) -> Record:
        footer = read_puffin(path)
        for blob in footer["blobs"]:
            if blob["type"] == "deletion-vector-v1":
                for key in ("offset", "length", "sha256", "positions"):
                    del blob[key]
        footer["blobs"].sort(key=lambda blob: json.dumps(self.canon.walk(blob), sort_keys=True))
        return self.canon.walk(footer)

    def _content(self, file: Record) -> Record:
        path = local(file["file_path"])
        out: Record = {"name": self.canon.pattern(path.name)}
        if not path.is_file():
            return {**out, "missing": True}
        if is_puffin(path):
            out["puffin"] = self._puffin(path)
        else:
            out["footer"] = self.canon.footer(read_footer(path), str(path))
            if not file.get("content"):
                out["sha256"] = self.reader.content(file["file_path"])
        return out

    def _rank(self, entry: Record) -> str:
        file = entry["data_file"]
        path = local(file["file_path"])
        content: Any = None
        if path.is_file():
            source = file["file_path"]
            content = self._removed(file) if file["content"] else self.reader.content(source)
        shown = self.canon.entry(entry)
        for key in UNRANKED:
            shown["data_file"].pop(key, None)
        return json.dumps([shown, content], sort_keys=True)

    def _entries(self, manifest: Record, added: Record, findings: list[str]) -> None:
        canon = self.canon
        file = self.reader.container(manifest["manifest_path"])
        for entry in file.records:
            data = entry["data_file"]
            if str(local(data["file_path"])) not in canon.labels:
                owner = entry["snapshot_id"] or manifest["added_snapshot_id"]
                self._register(data, self.operations.get(owner) == "append")
        entries = sorted(file.records, key=self._rank)
        for entry in entries:
            data = entry["data_file"]
            path = str(local(data["file_path"]))
            if path not in canon.labels:
                vector = data["content"] and path in {blob[0] for blob in canon.blobs}
                name = canon.label(path, "V" if vector else "P" if data["content"] else "D")
                added[name] = self._content(data)
            else:
                name = canon.labels[path]
            if data["content"] and entry["status"] == 1 and local(path).is_file():
                removed = self._removed(data)
                added[name].setdefault("deletes", {}).update(removed)
                if sum(item["count"] for item in removed.values()) != data["record_count"]:
                    findings.append(f"{name}: the manifest counts other deletes than the file")
            rows = canon.parquet.get(path, {}).get("rows", data["record_count"])
            if rows != data["record_count"]:
                findings.append(f"{name}: the manifest counts other rows than the file holds")
        name = canon.label(manifest["manifest_path"], "M")
        added[name] = {
            "name": canon.pattern(local(manifest["manifest_path"]).name),
            **canon.container(file),
            "entries": [canon.entry(entry) for entry in entries],
        }

    def _snapshots(self, fresh: list[Record], added: Record, findings: list[str]) -> None:
        canon = self.canon
        self.operations.update(
            {item["snapshot-id"]: item["summary"]["operation"] for item in fresh}
        )
        lists = [(item, self.reader.container(item["manifest-list"])) for item in fresh]
        manifests: dict[str, Record] = {}
        for _, file in lists:
            for manifest in file.records:
                if str(local(manifest["manifest_path"])) not in canon.labels:
                    manifests.setdefault(manifest["manifest_path"], manifest)
        for content in (0, 1):
            for manifest in manifests.values():
                if manifest["content"] == content:
                    self._entries(manifest, added, findings)
        for item, file in lists:
            self.totals[item["snapshot-id"]] = self._sizes(item)
            name = canon.snapshots[item["snapshot-id"]]
            path = str(local(item["manifest-list"]))
            pattern = canon.pattern(Path(path).name)
            canon.labels[path] = f"{name}.list"
            added[f"{name}.list"] = {
                "name": pattern,
                **canon.container(file),
                "manifests": [canon.walk(manifest) for manifest in file.records],
            }

    def _statistics(self, raw: Record, added: Record) -> None:
        for key in STATISTICS:
            for item in raw.get(key) or []:
                path = local(item["statistics-path"])
                if str(path) in self.canon.labels or not path.is_file():
                    continue
                if is_puffin(path):
                    self.canon.footers[str(path)] = puffin_footer_size(path)
                name = self.canon.label(str(path), "X")
                added[name] = self._content({"file_path": str(path)})
                if added[name].pop("sha256", None):
                    rows = self.reader.stored(str(path))
                    added[name]["partitions"] = [self._partition(row) for row in rows]

    def _partition(self, row: Record) -> Record:
        out = self.canon.walk(row)
        moment = self.canon.moments.get(row["last_updated_snapshot_id"])
        out["last_updated_at"] = "commit" if moment == row["last_updated_at"] else "other"
        out["total_data_file_size_in_bytes"] = row["total_data_file_size_in_bytes"] > 0
        return out

    def _loose(self, stats: Record) -> None:
        names = [
            name
            for name in self.known
            if name not in self.canon.labels
            and not name.endswith(".metadata.json")
            and name not in self.loose
        ]
        self.loose.update(names)
        if names:
            stats["loose"] = sorted(
                self.canon.pattern(str(Path(name).relative_to(self.table))) for name in names
            )

    def _schema(self, raw: Record, ref: Record) -> Record:
        wanted = raw["current-schema-id"]
        if ref["type"] == "tag":
            chosen = [s for s in raw["snapshots"] if s["snapshot-id"] == ref["snapshot-id"]]
            wanted = chosen[0].get("schema-id", wanted)
        return next(schema for schema in raw["schemas"] if schema["schema-id"] == wanted)

    def refs(self, raw: Record, engine: dict[str, Any], findings: list[str]) -> Record:
        """Hash the rows on each ref and check that the engine reads the same rows."""
        out: Record = {}
        lists = {item["snapshot-id"]: item["manifest-list"] for item in raw.get("snapshots", [])}
        for name, ref in sorted(raw.get("refs", {}).items()):
            schema = self._schema(raw, ref)
            key = ref["snapshot-id"], schema["schema-id"]
            if key not in self.visible:
                rows, lineage = self.reader.rows(lists[ref["snapshot-id"]], schema)
                record: Record = {"count": len(rows), "sha256": fingerprint(rows)}
                if lineage:
                    record["lineage"] = fingerprint(lineage)
                if len(rows) <= SHOWN_ROWS:
                    record["rows"] = sorted(lineage or rows, key=digest)
                self.visible[key] = rows, record
            rows, record = self.visible[key]
            out[name] = {"snapshot": self.canon.scalar(ref["snapshot-id"]), **record}
            answer = engine.get(name)
            if not isinstance(answer, list):
                out[name]["engine"] = answer
                findings.append(f"{name}: the engine cannot read this ref")
            elif fingerprint(answer) != record["sha256"]:
                out[name]["engine"] = {"count": len(answer), "sha256": fingerprint(answer)}
                findings.append(f"{name}: the engine reads other rows than the files hold")
        return out

    def step(self, engine: dict[str, Any]) -> Record:
        """Return the canonical record of the table's current state and of its new files."""
        findings: list[str] = []
        added: Record = {}
        gone = self._scan(findings)
        out: Record = {}
        removed = sorted(self.canon.place(name) for name in gone)
        if removed:
            out["removed"] = removed
        path = current_metadata(self.table)
        if path is None:
            out["metadata"] = None
            if self.present:
                out["left"] = self._forget()
            self.present = False
            self._loose(out)
            return out
        self.present = True
        raw = json.loads(path.read_text())
        for item in raw.get("metadata-log", []):
            name = item["metadata-file"]
            if name not in self.stamps and local(name).is_file():
                self.stamps[name] = json.loads(local(name).read_text())["last-updated-ms"]
        self._snapshots(self.canon.add_snapshots(raw.get("snapshots", [])), added, findings)
        self._statistics(raw, added)
        metadata = self.canon.metadata(raw, self.totals, self.stamps)
        metadata["file"] = path.name
        out["metadata"] = "unchanged" if metadata == self.previous else metadata
        self.previous = metadata
        out["added"] = added
        out["refs"] = self.refs(raw, engine, findings)
        self._loose(out)
        if findings:
            out["findings"] = findings
        return out
