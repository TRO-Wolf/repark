#!/usr/bin/env python3
from __future__ import annotations

import json
import sys
import tomllib
from pathlib import Path

TABLES: tuple[tuple[str, str, str | None], ...] = (
    ("dependencies", "dependencies", None),
    ("dev-dependencies", "dev_dependencies", "dev"),
    ("build-dependencies", "build_dependencies", "build"),
)
GLOB_CHARS = frozenset("*?[")


def _load_manifest(path: Path) -> dict:
    with path.open("rb") as handle:
        return tomllib.load(handle)


def _dependency_tables(manifest: dict) -> list[tuple[dict, str | None, str | None]]:
    tables: list[tuple[dict, str | None, str | None]] = []
    platforms = [(manifest, None)]
    platforms.extend((manifest["target"][key], key) for key in sorted(manifest.get("target", {})))
    for owner, target in platforms:
        for dashed, underscored, kind in TABLES:
            table = owner.get(dashed, owner.get(underscored))
            if table is not None:
                tables.append((table, kind, target))
    return tables


def _declarations(manifest: dict, inherited: dict) -> list[tuple[dict, dict, bool]]:
    declarations: list[tuple[dict, dict, bool]] = []
    for table, kind, target in _dependency_tables(manifest):
        for key in sorted(table):
            spec = table[key] if isinstance(table[key], dict) else {}
            from_workspace = spec.get("workspace") is True
            source = inherited.get(key, {}) if from_workspace else spec
            source = source if isinstance(source, dict) else {}
            entry = {
                "name": source.get("package", key),
                "rename": key if "package" in source else None,
                "kind": kind,
                "optional": spec.get("optional") is True,
                "target": target,
            }
            declarations.append((entry, source, from_workspace))
    return declarations


def _listed_members(root: Path, workspace: dict) -> list[Path]:
    listed: list[Path] = []
    for pattern in workspace.get("members", []):
        literal = GLOB_CHARS.isdisjoint(pattern)
        for match in [root / pattern] if literal else sorted(root.glob(pattern)):
            directory = match.resolve()
            if (directory / "Cargo.toml").is_file():
                listed.append(directory)
            elif literal:
                message = f"workspace member {pattern} has no Cargo.toml"
                raise FileNotFoundError(message)
    return listed


def _is_under_any(directory: Path, root: Path, entries: list[str]) -> bool:
    return any(directory.is_relative_to((root / entry).resolve()) for entry in entries)


def _is_path_member(directory: Path, root: Path, workspace: dict) -> bool:
    excluded = _is_under_any(directory, root, workspace.get("exclude", []))
    listed = _is_under_any(directory, root, workspace.get("members", []))
    return directory.is_relative_to(root) and not (excluded and not listed)


def _member_directories(root: Path, workspace: dict, manifest: dict) -> list[Path]:
    members: list[Path] = [root] if "package" in manifest else []
    for directory in _listed_members(root, workspace):
        if directory not in members:
            members.append(directory)
    inherited = workspace.get("dependencies", {})
    queue = list(members)
    while queue:
        member = queue.pop(0)
        declared = _declarations(_load_manifest(member / "Cargo.toml"), inherited)
        for _entry, source, from_workspace in declared:
            if "path" not in source:
                continue
            directory = ((root if from_workspace else member) / source["path"]).resolve()
            if (
                directory not in members
                and _is_path_member(directory, root, workspace)
                and (directory / "Cargo.toml").is_file()
            ):
                members.append(directory)
                queue.append(directory)
    return members


def _metadata(root: Path) -> dict:
    manifest = _load_manifest(root / "Cargo.toml")
    workspace = manifest.get("workspace", {})
    inherited = workspace.get("dependencies", {})
    packages = []
    for directory in _member_directories(root, workspace, manifest):
        member = _load_manifest(directory / "Cargo.toml")
        packages.append(
            {
                "name": member["package"]["name"],
                "dependencies": [entry for entry, _, _ in _declarations(member, inherited)],
            }
        )
    return {"packages": packages}


def _main() -> int:
    root = Path(sys.argv[1] if len(sys.argv) > 1 else Path(__file__).resolve().parent.parent)
    try:
        metadata = _metadata(root.resolve())
    except (OSError, KeyError, TypeError, tomllib.TOMLDecodeError) as error:
        print(f"ERROR: could not read the workspace manifests — {error}", file=sys.stderr)
        return 1
    json.dump(metadata, sys.stdout)
    return 0


if __name__ == "__main__":
    sys.exit(_main())
