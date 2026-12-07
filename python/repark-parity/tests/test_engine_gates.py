from __future__ import annotations

import copy
import importlib
import subprocess
import sys
from pathlib import Path
from types import ModuleType

import pytest

_REPO = Path(__file__).resolve().parents[3]
_SCRIPTS = _REPO / "scripts"


def _load(name: str) -> ModuleType:
    if str(_SCRIPTS) not in sys.path:
        sys.path.insert(0, str(_SCRIPTS))
    return importlib.import_module(name)


dag = _load("check_crate_dag")
crate_metadata = _load("crate_metadata")
manifest = _load("check_manifest")

ENGINE = (
    "repark-analyzer",
    "repark-bridge-datafusion",
    "repark-conf",
    "repark-connector-api",
    "repark-error",
    "repark-function-api",
    "repark-parser-spark",
    "repark-plan-logical",
    "repark-plan-spec",
    "repark-semantics-spark",
    "repark-testkit",
    "repark-types",
)


def _workspace() -> dict:
    return crate_metadata._metadata(_REPO)


def _with_edge(metadata: dict, source: str, target: str, kind: str | None = None) -> dict:
    seeded = copy.deepcopy(metadata)
    for package in seeded["packages"]:
        if package["name"] == source:
            package["dependencies"].append(
                {"name": target, "rename": None, "kind": kind, "optional": False, "target": None}
            )
            return seeded
    raise AssertionError(source)


def _errors(metadata: dict) -> list[str]:
    return dag.audit_policy() + dag.collect_violations(metadata)[0]


def test_the_ring_map_is_the_twelve_crates_of_f0() -> None:
    assert tuple(dag.engine_packages()) == ENGINE
    assert set(dag.ENGINE_RINGS).isdisjoint(dag.TIERS)


def test_the_workspace_is_clean() -> None:
    metadata = _workspace()
    assert _errors(metadata) == []
    chain = dag.longest_engine_chain(dag.observed_engine_edges(metadata))
    assert 1 < len(chain) <= dag.MAX_ENGINE_CHAIN


def test_the_command_prints_the_cargo_arguments() -> None:
    script = str(_SCRIPTS / "check_crate_dag.py")
    packages = subprocess.run(
        [sys.executable, script, "--engine-packages"], capture_output=True, text=True, check=True
    )
    assert packages.stdout.split() == [word for name in ENGINE for word in ("-p", name)]
    excludes = subprocess.run(
        [sys.executable, script, "--engine-excludes"], capture_output=True, text=True, check=True
    )
    assert excludes.stdout.split() == [word for name in ENGINE for word in ("--exclude", name)]
    one = subprocess.run(
        [sys.executable, script, "--engine-packages", "repark-types"],
        capture_output=True,
        text=True,
        check=True,
    )
    assert one.stdout.split() == ["-p", "repark-types"]
    old = subprocess.run(
        [sys.executable, script, "--engine-packages", "repark-core"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert old.returncode == 2
    assert "not an engine crate: repark-core" in old.stderr


@pytest.mark.parametrize(
    ("source", "target", "kind", "message"),
    [
        (
            "repark-types",
            "repark-function-api",
            None,
            "an engine crate depends over a product edge only on a lower ring",
        ),
        (
            "repark-conf",
            "repark-types",
            None,
            "undeclared same-ring edge — repark-conf -> repark-types",
        ),
        ("repark-bridge-datafusion", "repark-plan-spec", None, "a name is bound once (rule 1)"),
        ("repark-plan-logical", "repark-plan-spec", "dev", "a name is bound once (rule 1)"),
        ("repark-core", "repark-types", None, "undeclared edge between the two worlds"),
        ("repark-types", "repark-common", None, "undeclared edge between the two worlds"),
        ("repark-sql", "repark-testkit", "dev", "undeclared edge between the two worlds"),
        ("repark-types", "repark-testkit", None, "a product dependency of none"),
    ],
)
def test_a_seeded_edge_fails(source: str, target: str, kind: str | None, message: str) -> None:
    errors = _errors(_with_edge(_workspace(), source, target, kind))
    assert any(message in error for error in errors), errors


def test_a_declared_forbidden_edge_still_fails(monkeypatch: pytest.MonkeyPatch) -> None:
    edges = {
        **dag.ALLOWED_EDGES,
        ("repark-bridge-datafusion", "repark-plan-spec"): (dag.NORMAL, "seeded"),
    }
    monkeypatch.setattr(dag, "ALLOWED_EDGES", edges)
    errors = dag.audit_policy()
    assert any("the policy DECLARES a forbidden edge" in error for error in errors), errors


def test_a_dev_edge_to_the_test_kit_passes_once_declared(monkeypatch: pytest.MonkeyPatch) -> None:
    seeded = _with_edge(_workspace(), "repark-types", "repark-testkit", "dev")
    expected = "undeclared dependency edge — repark-types -> repark-testkit (kind: dev)"
    assert any(expected in error for error in _errors(seeded))
    edges = {**dag.ALLOWED_EDGES, ("repark-types", "repark-testkit"): (frozenset({"dev"}), "t")}
    monkeypatch.setattr(dag, "ALLOWED_EDGES", edges)
    assert _errors(seeded) == []


def test_an_eleven_long_chain_fails(monkeypatch: pytest.MonkeyPatch) -> None:
    names = [f"repark-chain-{index:02d}" for index in range(11)]
    rings: dict[str, int | str] = {name: min(index, 9) for index, name in enumerate(names)}
    edges = {(names[index], names[index - 1]): (dag.NORMAL, "seeded") for index in range(1, 11)}
    packages = [
        {
            "name": name,
            "dependencies": (
                [{"name": names[index - 1], "kind": None, "optional": False}] if index else []
            ),
        }
        for index, name in enumerate(names)
    ]
    monkeypatch.setattr(dag, "TIERS", {})
    monkeypatch.setattr(dag, "ROLES", {})
    monkeypatch.setattr(dag, "ENGINE_RINGS", rings)
    monkeypatch.setattr(dag, "ALLOWED_EDGES", edges)
    errors = _errors({"packages": packages})
    assert errors == [
        "ERROR: rule 12 — the longest dependency chain among engine crates is 11 crates "
        f"(limit 10): {' -> '.join(reversed(names))}."
    ]
    short = {"packages": packages[:10]}
    monkeypatch.setattr(dag, "ENGINE_RINGS", {name: rings[name] for name in names[:10]})
    monkeypatch.setattr(
        dag, "ALLOWED_EDGES", {key: value for key, value in edges.items() if names[10] not in key}
    )
    assert _errors(short) == []


@pytest.mark.parametrize("name", ["repark-common", "repark-plan-utils", "repark-core-types"])
def test_a_catch_all_name_fails(monkeypatch: pytest.MonkeyPatch, name: str) -> None:
    monkeypatch.setattr(dag, "TIERS", {})
    monkeypatch.setattr(dag, "ROLES", {})
    monkeypatch.setattr(dag, "ALLOWED_EDGES", {})
    monkeypatch.setattr(dag, "ENGINE_RINGS", {name: 0})
    assert any("breaks rule 12" in error for error in dag.audit_policy())


def test_a_ring_row_without_a_crate_fails(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(dag, "ENGINE_RINGS", {**dag.ENGINE_RINGS, "repark-lowering": 4})
    errors = _errors(_workspace())
    assert any("ENGINE_RINGS names repark-lowering" in error for error in errors), errors


def test_an_engine_map_must_name_its_ring(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    assert manifest.check_component_maps(manifest.read_toml(manifest.MANIFEST_PATH)[0], dag) == []
    crate = tmp_path / "crates" / "repark-types"
    crate.mkdir(parents=True)
    (crate / "map.md").write_text("# repark-types: types\n\nRing one.\n", encoding="utf-8")
    monkeypatch.setattr(manifest, "REPO_ROOT", tmp_path)
    components = {
        "components": {"repark-types": {"path": "crates/repark-types", "status": "delivered"}}
    }
    errors = manifest.check_component_maps(components, dag)
    assert len(errors) == 1
    assert "never names its ring" in errors[0]
