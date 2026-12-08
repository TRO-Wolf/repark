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
    "repark-fn-aggregate",
    "repark-fn-cast",
    "repark-fn-datetime",
    "repark-fn-nested",
    "repark-fn-numeric",
    "repark-fn-semi",
    "repark-fn-string",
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


datafusion_gate = _load("check_engine_datafusion")
match_gate = _load("check_engine_match_arms")
state_gate = _load("check_engine_state")
size_gate = _load("check_engine_size")

DENY = "#![deny(clippy::wildcard_enum_match_arm)]\n"


@pytest.fixture
def engine_root(tmp_path: Path) -> Path:
    for name in ENGINE:
        source = tmp_path / "crates" / name / "src"
        source.mkdir(parents=True)
        (source / "lib.rs").write_text(DENY, encoding="utf-8")
    return tmp_path


def _seed(root: Path, crate: str, relative: str, text: str) -> None:
    path = root / "crates" / crate / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


def _lock() -> dict[str, set[str]]:
    return datafusion_gate.lock_graph((_REPO / "Cargo.lock").read_text(encoding="utf-8"))


def test_the_rule_gates_pass_on_the_tree() -> None:
    assert datafusion_gate.findings(_REPO, _workspace(), _lock()) == ([], 18)
    assert match_gate.findings(_REPO) == ([], 19)
    allow = (_REPO / state_gate.ALLOW_LIST).read_text(encoding="utf-8")
    assert allow == ""
    assert state_gate.findings(_REPO, allow) == ([], 19)
    sizes, errors = size_gate.measure(_REPO)
    assert errors == []
    assert {size.crate for size in sizes} == set(ENGINE)


def test_a_datafusion_dependency_in_a_manifest_fails() -> None:
    seeded = _with_edge(_workspace(), "repark-types", "datafusion")
    found, _ = datafusion_gate.findings(_REPO, seeded, _lock())
    assert [finding.detail for finding in found] == [
        "repark-types reaches datafusion through repark-types -> datafusion"
    ]
    bridge = _with_edge(_workspace(), "repark-bridge-datafusion", "datafusion")
    assert datafusion_gate.findings(_REPO, bridge, _lock())[0] == []


def test_a_datafusion_package_reached_through_the_lockfile_fails() -> None:
    graph = {**_lock(), "repark-conf": {"repark-error", "seeded"}, "seeded": {"datafusion-common"}}
    found = datafusion_gate.dependency_findings("repark-conf", _workspace(), graph)
    assert [finding.detail for finding in found] == [
        "repark-conf reaches datafusion-common through repark-conf -> seeded -> datafusion-common"
    ]


@pytest.mark.parametrize(
    ("relative", "text", "fails"),
    [
        ("src/lib.rs", DENY + "pub use datafusion::prelude::*;\n", True),
        ("src/plan.rs", "pub struct DataFusionPlan;\n", True),
        ("tests/it.rs", "use datafusion::common::Result;\n", True),
        ("benches/b.rs", "fn main() { let _ = datafusion::VERSION; }\n", True),
        ("src/lib.rs", DENY + "#[cfg(test)]\nmod tests {\n    use datafusion::x;\n}\n", True),
        ("src/lib.rs", DENY + 'pub const NAME: &str = "datafusion";\n', False),
        ("src/lib.rs", DENY + 'pub const RAW: &str = r#"use datafusion::x;"#;\n', False),
    ],
)
def test_the_word_datafusion_in_a_source_file(
    engine_root: Path, relative: str, text: str, fails: bool
) -> None:
    _seed(engine_root, "repark-types", relative, text)
    found = datafusion_gate.source_findings(
        engine_root, "repark-types", engine_root / "crates" / "repark-types"
    )
    assert bool(found) is fails


@pytest.mark.parametrize(
    ("crate", "relative", "text", "rule"),
    [
        ("repark-types", "src/lib.rs", "pub fn f() {}\n", "attribute"),
        ("repark-types", "src/lib.rs", "mod inner {\n    " + DENY + "}\n", "attribute"),
        (
            "repark-types",
            "src/lib.rs",
            "#[cfg(test)]\nmod tests {\n    " + DENY + "}\n",
            "attribute",
        ),
        (
            "repark-analyzer",
            "src/bind.rs",
            "#[allow(clippy::wildcard_enum_match_arm)]\npub fn f() {}\n",
            "lowered",
        ),
        (
            "repark-analyzer",
            "src/lib.rs",
            DENY
            + "#[cfg(test)]\nmod tests {\n    #![expect(clippy::wildcard_enum_match_arm)]\n}\n",
            "lowered",
        ),
        (
            "repark-analyzer",
            "tests/it.rs",
            "#![cfg_attr(test, allow(clippy::restriction))]\n",
            "lowered",
        ),
        (
            "repark-plan-spec",
            "src/node.rs",
            "#[derive(Debug)]\n#[non_exhaustive]\npub enum Node {\n    Scan,\n}\n",
            "non-exhaustive",
        ),
    ],
)
def test_a_catch_all_seed_fails(
    engine_root: Path, crate: str, relative: str, text: str, rule: str
) -> None:
    _seed(engine_root, crate, relative, text)
    found, _ = match_gate.findings(engine_root)
    assert [finding.rule for finding in found] == [rule]


@pytest.mark.parametrize(
    ("crate", "relative", "text"),
    [
        (
            "repark-analyzer",
            "src/bind.rs",
            'pub const A: &str = "#[allow(clippy::wildcard_enum_match_arm)]";\n',
        ),
        ("repark-types", "src/lib.rs", "#![forbid(clippy::wildcard_enum_match_arm)]\n"),
        ("repark-types", "src/value.rs", "#[non_exhaustive]\npub enum Value {\n    Int,\n}\n"),
        (
            "repark-plan-spec",
            "src/node.rs",
            "#[non_exhaustive]\npub struct Span {\n    pub start: u32,\n}\n",
        ),
    ],
)
def test_what_the_catch_all_gate_lets_pass(
    engine_root: Path, crate: str, relative: str, text: str
) -> None:
    _seed(engine_root, crate, relative, text)
    assert match_gate.findings(engine_root)[0] == []


@pytest.mark.parametrize(
    ("text", "rule"),
    [
        ("pub static CACHE: std::sync::Mutex<u8> = std::sync::Mutex::new(0);\n", "static-interior"),
        ("static NEXT: AtomicU64 = AtomicU64::new(0);\n", "static-interior"),
        ("static TABLE: OnceLock<Vec<u8>> = OnceLock::new();\n", "static-interior"),
        ("pub static mut COUNT: u32 = 0;\n", "static-mut"),
        ("thread_local! {\n    static X: u8 = 0;\n}\n", "thread-local"),
        ("lazy_static! {\n    static ref X: u8 = 0;\n}\n", "lazy-static"),
        ('pub fn f() -> Option<String> {\n    std::env::var("X").ok()\n}\n', "env-read"),
        ('use std::env::{self, var_os};\npub fn f() {\n    let _ = var_os("X");\n}\n', "env-read"),
    ],
)
def test_ambient_state_fails(engine_root: Path, text: str, rule: str) -> None:
    _seed(engine_root, "repark-conf", "src/snapshot.rs", text)
    errors, _ = state_gate.findings(engine_root, "")
    assert errors
    assert all(f": {rule}: " in error for error in errors), errors


@pytest.mark.parametrize(
    "text",
    [
        'pub const NAME: &str = env!("CARGO_PKG_NAME");\n',
        'pub static GREETING: &str = "thread_local! static mut env::var";\n',
        "pub fn f<T: 'static>(value: &'static str, t: T) -> (&'static str, T) {\n"
        "    (value, t)\n}\n",
        "#[cfg(test)]\nmod tests {\n"
        "    static LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());\n}\n",
    ],
)
def test_what_the_state_gate_lets_pass(engine_root: Path, text: str) -> None:
    _seed(engine_root, "repark-conf", "src/snapshot.rs", text)
    assert state_gate.findings(engine_root, "") == ([], 19)


def test_a_file_backed_test_module_is_not_product_state(engine_root: Path) -> None:
    _seed(engine_root, "repark-conf", "src/lib.rs", DENY + "#[cfg(test)]\nmod tests;\n")
    _seed(engine_root, "repark-conf", "src/tests.rs", "static LOCK: Mutex<()> = Mutex::new(());\n")
    _seed(engine_root, "repark-conf", "src/tests/inner.rs", "thread_local! {}\n")
    assert state_gate.findings(engine_root, "") == ([], 19)


def test_the_state_allow_list(engine_root: Path) -> None:
    _seed(engine_root, "repark-conf", "src/snapshot.rs", "static mut COUNT: u32 = 0;\n")
    row = "crates/repark-conf/src/snapshot.rs\tstatic-mut\tseeded reason\n"
    assert state_gate.findings(engine_root, row) == ([], 19)
    stale = "crates/repark-conf/src/other.rs\tenv-read\tseeded reason\n"
    errors, _ = state_gate.findings(engine_root, row + stale)
    assert errors == [
        "scripts/engine_state_allow.tsv: the row for crates/repark-conf/src/other.rs env-read "
        "matches nothing; delete it"
    ]
    errors, _ = state_gate.findings(engine_root, row + "only-a-path\n")
    assert errors == ["scripts/engine_state_allow.tsv:2: a row is `path<TAB>rule<TAB>reason`"]


def _trait(methods: int) -> str:
    body = "".join(
        f"    fn m{index}(&self) -> u8 {{\n        0\n    }}\n" for index in range(methods)
    )
    return f"pub trait Wide {{\n{body}}}\n"


def test_an_eleven_method_trait_in_ring_one_fails(engine_root: Path) -> None:
    _seed(engine_root, "repark-function-api", "src/wide.rs", _trait(11))
    _, errors = size_gate.measure(engine_root)
    assert len(errors) == 1
    assert "trait Wide has 11 methods (limit 10 in ring 1, rule 4)" in errors[0]
    _seed(engine_root, "repark-function-api", "src/wide.rs", _trait(10))
    _seed(engine_root, "repark-analyzer", "src/wide.rs", _trait(11))
    assert size_gate.measure(engine_root)[1] == []


def test_a_string_and_a_test_module_do_not_count_as_methods(engine_root: Path) -> None:
    text = (
        'pub trait Narrow {\n    fn a(&self);\n    const S: &str = "fn b(); fn c();";\n}\n'
        "#[cfg(test)]\nmod tests {\n" + _trait(11) + "}\n"
    )
    _seed(engine_root, "repark-plan-spec", "src/narrow.rs", text)
    sizes, errors = size_gate.measure(engine_root)
    assert errors == []
    spec = next(size for size in sizes if size.crate == "repark-plan-spec")
    assert (spec.largest_trait, spec.methods, spec.lines) == ("Narrow", 1, 5)


def test_a_crate_over_its_line_limit_fails(engine_root: Path) -> None:
    lines = "".join(f"pub const C{index}: u8 = 0;\n" for index in range(12_000))
    _seed(engine_root, "repark-plan-logical", "src/big.rs", lines)
    _, errors = size_gate.measure(engine_root)
    assert errors == [
        "crates/repark-plan-logical: 12001 lines of Rust under src/ (limit 12000, rules 4 and 12)"
    ]
    tested = "#[cfg(test)]\nmod tests {\n" + lines + "}\n"
    _seed(engine_root, "repark-plan-logical", "src/big.rs", tested)
    assert size_gate.measure(engine_root)[1] == []
    _seed(engine_root, "repark-analyzer", "src/big.rs", lines)
    assert size_gate.measure(engine_root)[1] == []


def test_the_rule_gates_are_dual_wired() -> None:
    makefile = (_REPO / "Makefile").read_text(encoding="utf-8")
    workflow = (_REPO / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    ci_line = next(line for line in makefile.splitlines() if line.startswith("ci: rust-fmt-check"))
    for name in ("datafusion", "match_arms", "state", "size"):
        target = f"check-engine-{name.replace('_', '-')}"
        assert f" {target} " in ci_line
        assert f"{target}:\n\tpython3 scripts/check_engine_{name}.py\n" in makefile
        assert workflow.count(f"run: python3 scripts/check_engine_{name}.py\n") == 1


def test_a_module_declared_inside_an_inline_test_module_is_not_a_product_file(
    engine_root: Path,
) -> None:
    lib = DENY + "mod helper;\n#[cfg(test)]\nmod tests {\n    mod helper;\n}\n"
    _seed(engine_root, "repark-conf", "src/lib.rs", lib)
    _seed(engine_root, "repark-conf", "src/helper.rs", "static CACHE: Mutex<u8> = Mutex::new(0);\n")
    errors, _ = state_gate.findings(engine_root, "")
    assert errors == [
        "crates/repark-conf/src/helper.rs:1: static-interior: static CACHE holds Mutex"
    ]


def test_only_a_file_level_cfg_test_takes_the_whole_file(engine_root: Path) -> None:
    nested = "mod inner {\n    #![cfg(test)]\n}\nstatic CACHE: Mutex<u8> = Mutex::new(0);\n"
    _seed(engine_root, "repark-conf", "src/state.rs", nested)
    errors, _ = state_gate.findings(engine_root, "")
    assert errors == [
        "crates/repark-conf/src/state.rs:4: static-interior: static CACHE holds Mutex"
    ]
    whole = "#![cfg(test)]\nstatic CACHE: Mutex<u8> = Mutex::new(0);\n"
    _seed(engine_root, "repark-conf", "src/state.rs", whole)
    assert state_gate.findings(engine_root, "") == ([], 19)


def test_a_function_pointer_type_is_not_a_method(engine_root: Path) -> None:
    text = _trait(10).replace(
        "pub trait Wide {\n", "pub trait Wide {\n    type Call = fn(u8) -> u8;\n"
    )
    _seed(engine_root, "repark-function-api", "src/wide.rs", text)
    sizes, errors = size_gate.measure(engine_root)
    assert errors == []
    api = next(size for size in sizes if size.crate == "repark-function-api")
    assert (api.largest_trait, api.methods) == ("Wide", 10)
