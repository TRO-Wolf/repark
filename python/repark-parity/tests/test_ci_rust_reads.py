from __future__ import annotations

import hashlib
import http.server
import importlib
import json
import os
import subprocess
import sys
import threading
from collections.abc import Iterator
from pathlib import Path
from types import ModuleType
from typing import ClassVar

import pytest

_REPO = Path(__file__).resolve().parents[3]
_SCRIPTS = _REPO / "scripts"
_ENV = {
    **os.environ,
    "GIT_AUTHOR_NAME": "t",
    "GIT_AUTHOR_EMAIL": "t@t",
    "GIT_COMMITTER_NAME": "t",
    "GIT_COMMITTER_EMAIL": "t@t",
}


def _load(name: str) -> ModuleType:
    if str(_SCRIPTS) not in sys.path:
        sys.path.insert(0, str(_SCRIPTS))
    return importlib.import_module(name)


reads = _load("ci_rust_reads")
fetch = _load("ci_artifact_fetch")
strip = _load("ci_strip_tests")
guard = _load("check_ci_path_filter")


def _write(root: Path, relative: str, text: str) -> None:
    path = root / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


@pytest.fixture
def tree(tmp_path: Path) -> Path:
    root = tmp_path / "repo"
    root.mkdir()
    _write(root, "docs/shared.json", "{}\n")
    _write(root, "docs/own.json", "{}\n")
    _write(root, "docs/message.md", "# m\n")
    _write(root, "docs/included.json", "{}\n")
    _write(
        root,
        "crates/low/src/lib.rs",
        "pub fn table() -> String {\n"
        '    std::fs::read_to_string("../../docs/shared.json").unwrap()\n}\n'
        'pub const WHY: &str = "see docs/message.md for the reason";\n',
    )
    _write(
        root,
        "crates/low/src/tests.rs",
        'const OWN: &str = "../../docs/own.json";\n'
        "fn own() -> String {\n    std::fs::read_to_string(OWN).unwrap()\n}\n",
    )
    _write(root, "crates/high/src/lib.rs", "pub fn f() {}\n")
    _write(root, "crates/high/tests/it.rs", "fn t() {}\n")
    _write(root, "crates/other/src/lib.rs", "pub fn g() {}\n")
    subprocess.run(["git", "init", "-q", "-b", "main"], cwd=root, check=True, env=_ENV)
    subprocess.run(["git", "add", "-A"], cwd=root, check=True, env=_ENV)
    subprocess.run(["git", "commit", "-q", "-m", "seed"], cwd=root, check=True, env=_ENV)
    return root


def _units(root: Path) -> list:
    lib = frozenset({"crates/low/src/lib.rs"})
    return [
        reads.Unit("low", None, lib),
        reads.Unit("low", "low", lib | {"crates/low/src/tests.rs"}),
        reads.Unit("high", None, frozenset({"crates/high/src/lib.rs"})),
        reads.Unit("high", "high", frozenset({"crates/high/src/lib.rs"})),
        reads.Unit(
            "high", "high::it", frozenset({"crates/high/tests/it.rs", "docs/included.json"})
        ),
        reads.Unit("other", "other", frozenset({"crates/other/src/lib.rs"})),
    ]


_GRAPH = {"low": set(), "high": {"low"}, "other": set()}


def test_a_library_read_selects_every_binary_that_links_the_library(tree: Path) -> None:
    assert reads.select(["docs/shared.json"], tree, _units(tree), _GRAPH) == [
        "high",
        "high::it",
        "low",
    ]


def test_a_test_module_read_selects_only_its_own_binary(tree: Path) -> None:
    assert reads.select(["docs/own.json"], tree, _units(tree), _GRAPH) == ["low"]


def test_a_compiled_in_file_selects_the_binaries_that_compile_it(tree: Path) -> None:
    assert reads.select(["docs/included.json"], tree, _units(tree), _GRAPH) == ["high::it"]


def test_a_path_named_only_in_a_message_selects_nothing(tree: Path) -> None:
    assert reads.select(["docs/message.md"], tree, _units(tree), _GRAPH) == []


def test_a_reader_no_unit_lists_runs_every_binary(tree: Path) -> None:
    built = [unit for unit in _units(tree) if unit.package != "low"]
    assert reads.select(["docs/own.json"], tree, built, _GRAPH) is None


def test_the_filterset_names_each_binary_exactly() -> None:
    assert reads.filterset(["a", "b::it"]) == "binary_id(=a) | binary_id(=b::it)"


def test_units_come_from_the_dep_info_of_workspace_artifacts(tmp_path: Path) -> None:
    root = tmp_path / "repo"
    deps = root / "target/debug/deps"
    deps.mkdir(parents=True)
    _write(root, "crates/low/Cargo.toml", '[package]\nname = "low"\n')
    _write(root, "crates/low/src/a b.rs", "\n")
    (deps / "low-1.d").write_text(
        f"{deps}/liblow-1.rlib: {root}/crates/low/src/lib.rs {root}/crates/low/src/a\\ b.rs\n\n"
        f"{root}/crates/low/src/lib.rs:\n",
        encoding="utf-8",
    )
    (deps / "it-2.d").write_text(f"{deps}/it-2: {root}/crates/low/tests/it.rs /opt/std.rs\n")
    manifest = str(root / "crates/low/Cargo.toml")
    messages = [
        {"reason": "build-script-executed"},
        {
            "reason": "compiler-artifact",
            "manifest_path": manifest,
            "target": {"kind": ["lib"], "name": "low"},
            "profile": {"test": False},
            "filenames": [str(deps / "liblow-1.rlib"), str(deps / "liblow-1.rmeta")],
            "executable": None,
        },
        {
            "reason": "compiler-artifact",
            "manifest_path": manifest,
            "target": {"kind": ["test"], "name": "it"},
            "profile": {"test": True},
            "filenames": [str(deps / "it-2")],
            "executable": str(deps / "it-2"),
        },
        {
            "reason": "compiler-artifact",
            "manifest_path": manifest,
            "target": {"kind": ["custom-build"], "name": "build-script-build"},
            "profile": {"test": False},
            "filenames": [str(deps / "build")],
            "executable": None,
        },
    ]
    assert reads.units(messages, {"low"}, root) == [
        reads.Unit("low", None, frozenset({"crates/low/src/lib.rs", "crates/low/src/a b.rs"})),
        reads.Unit("low", "low::it", frozenset({"crates/low/tests/it.rs"})),
    ]
    assert reads.units(messages, {"other"}, root) == []


class _Done:
    def __init__(self, stdout: str = "") -> None:
        self.returncode = 0
        self.stdout = stdout


class _Recorder:
    def __init__(self) -> None:
        self.calls: list[list[str]] = []

    def __call__(self, command: list[str], **_: object) -> _Done:
        self.calls.append(command)
        return _Done()


def test_the_reads_job_takes_the_json_list_the_classifier_prints(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    recorder = _Recorder()
    calls = recorder.calls
    monkeypatch.setattr(reads.subprocess, "run", recorder)
    monkeypatch.setattr(reads, "select", lambda changed, *_: ["repark-spark"])
    assert reads.main(["--json", json.dumps(["docs/spark-sql-iceberg-parity.md"])]) == 0
    assert calls[0][:3] == ["cargo", "test", "--no-run"]
    assert calls[1][:3] == ["cargo", "nextest", "run"]
    assert calls[1][-2:] == ["-E", "binary_id(=repark-spark)"]
    monkeypatch.setattr(reads, "select", lambda changed, *_: [])
    calls.clear()
    assert reads.main(["--json", "[]"]) == 0
    assert [call[:3] for call in calls] == [["cargo", "test", "--no-run"]]


def test_the_strip_list_is_every_binary_of_the_listing() -> None:
    listing = {
        "rust-suites": {
            "a": {"binary-path": "/t/deps/a-1", "testcases": {"x": {"ignored": False}}},
            "a::it": {
                "binary-path": "/t/deps/it-2",
                "testcases": {"y": {"ignored": True}, "z": {"ignored": False}},
            },
            "b": {"binary-path": "/t/deps/a-1", "testcases": {}},
        }
    }
    assert strip.binaries(listing) == ["/t/deps/a-1", "/t/deps/it-2"]
    assert strip.counts(listing) == (2, 1)


class _Store(http.server.BaseHTTPRequestHandler):
    blob = b""
    flaky: ClassVar[set[str]] = set()

    def log_message(self, *args: object) -> None:
        return None

    def do_GET(self) -> None:
        if self.path.endswith("/actions/artifacts/7/zip"):
            assert self.headers["Authorization"] == "Bearer secret"
            if "zip" in self.flaky:
                self.flaky.discard("zip")
                self.send_response(503)
                self.end_headers()
                return
            self.send_response(302)
            self.send_header("Location", f"http://127.0.0.1:{self.server.server_port}/blob")
            self.end_headers()
            return
        start, end = (int(value) for value in self.headers["Range"][6:].split("-"))
        if self.headers["Range"] in self.flaky:
            self.flaky.discard(self.headers["Range"])
            self.send_response(503)
            self.end_headers()
            return
        body = self.blob[start : end + 1]
        self.send_response(206)
        self.send_header("Content-Range", f"bytes {start}-{end}/{len(self.blob)}")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


@pytest.fixture
def store(monkeypatch: pytest.MonkeyPatch) -> Iterator[http.server.HTTPServer]:
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _Store)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    monkeypatch.setenv("GITHUB_API_URL", f"http://127.0.0.1:{server.server_port}")
    monkeypatch.setenv("GITHUB_REPOSITORY", "owner/repo")
    monkeypatch.setenv("GH_TOKEN", "secret")
    monkeypatch.setattr(fetch.time, "sleep", lambda _: None)
    yield server
    server.shutdown()


def test_the_fetch_assembles_every_range_and_checks_the_digest(
    store: http.server.HTTPServer, tmp_path: Path
) -> None:
    _Store.blob = bytes(range(256)) * 4099
    _Store.flaky = {"zip", "bytes=0-0", "bytes=0-65583"}
    destination = tmp_path / "archive.tar.zst"
    digest = hashlib.sha256(_Store.blob).hexdigest()
    assert fetch.main(["7", digest, str(destination)]) == 0
    assert destination.read_bytes() == _Store.blob
    assert not _Store.flaky
    assert fetch.main(["7", f"sha256:{digest.upper()}", str(destination)]) == 0
    assert fetch.main(["7", "0" * 64, str(destination)]) == 1


def test_the_guard_counts_a_message_as_no_read(tmp_path: Path) -> None:
    root = tmp_path / "repo"
    root.mkdir()
    for name in ("docs/a.md", "docs/b.md", "docs/c.md", "docs/d.md", "docs/e.md"):
        _write(root, name, "# x\n")
    _write(
        root,
        "crates/repark-core/src/messages.rs",
        'fn m() -> String { format!("see docs/a.md (row X)") }\n'
        'const ROW: &str = "docs/b.md";\n'
        'fn n() -> String { format!("in {ROW} and more") }\n'
        'const OPENED: &str = "docs/c.md";\n'
        "fn o() -> usize { std::fs::read(OPENED).map(|v| v.len()).unwrap_or(0) }\n",
    )
    _write(
        root,
        "crates/repark-core/src/spawn.rs",
        'fn s() { std::process::Command::new("sh").arg("cat docs/d.md now"); }\n',
    )
    _write(root, "crates/repark-core/src/bare.rs", 'const P: &str = "docs/e.md";\n')
    subprocess.run(["git", "init", "-q", "-b", "main"], cwd=root, check=True, env=_ENV)
    subprocess.run(["git", "add", "-A"], cwd=root, check=True, env=_ENV)
    subprocess.run(["git", "commit", "-q", "-m", "seed"], cwd=root, check=True, env=_ENV)
    found, _ = guard.rust_reads(root, guard._tracked_files(root))
    kinds = {read.target: read.mention for read in found}
    assert kinds == {
        "docs/a.md": True,
        "docs/b.md": True,
        "docs/c.md": False,
        "docs/d.md": False,
        "docs/e.md": True,
    }
    problems, _ = guard.findings(root)
    assert sorted(problem.split(": names ")[1].split("'")[1] for problem in problems) == [
        "docs/c.md",
        "docs/d.md",
    ]


def _seed_workflows(root: Path) -> None:
    _write(
        root,
        ".github/workflows/ci.yml",
        "on: push\njobs:\n  changes:\n    runs-on: x\n"
        "  rust-test:\n    needs: changes\n    if: needs.changes.outputs.rust == 'true'\n"
        "    steps:\n      - run: make strip\n"
        "  rust-test-run:\n    needs: rust-test\n    steps:\n"
        "      - run: python3 scripts/fetch.py\n"
        "  gate:\n    needs: [changes, rust-test]\n    if: always()\n    steps:\n"
        "      - run: python3 scripts/gate.py\n",
    )
    _write(
        root,
        ".github/workflows/smoke.yml",
        "on: push\njobs:\n  build:\n    needs: changes\n"
        "    if: needs.changes.outputs.python_wheel == 'true'\n    steps:\n"
        "      - uses: ./.github/actions/a\n"
        "      - run: pip install ./pkg\n",
    )
    _write(root, ".github/actions/a/action.yml", "runs:\n  steps:\n    - run: ./scripts/a.sh\n")
    _write(root, "scripts/a.sh", "python3 scripts/b.py\n")
    _write(root, "scripts/b.py", "import c\n")
    _write(
        root,
        "scripts/c.py",
        "from pathlib import Path\n\nROOT = Path('.')\nTABLE = ROOT / 'task' / 'table.tsv'\n"
        "HOME = Path.home() / '.cargo'\nWHY = 'see task/why.md for the reason'\n",
    )
    _write(root, "scripts/gate.py", "\n")
    _write(root, "scripts/fetch.py", "\n")
    _write(root, "scripts/strip.py", "\n")
    _write(root, "task/table.tsv", "\n")
    _write(root, "task/why.md", "\n")
    _write(root, "task/extra.json", "\n")
    _write(root, ".cargo/config.toml", "\n")
    _write(
        root,
        "pkg/pyproject.toml",
        '[tool.hatch.build.targets.wheel]\npackages = ["src/p"]\n',
    )
    _write(root, "pkg/src/p/x.py", "\n")
    _write(root, "pkg/tests/test_x.py", "\n")
    _write(
        root,
        "Makefile",
        "strip: ## s\n\tpython3 scripts/strip.py $(EXTRA)\nEXTRA := --data task/extra.json\n",
    )
    subprocess.run(["git", "init", "-q", "-b", "main"], cwd=root, check=True, env=_ENV)
    subprocess.run(["git", "add", "-A"], cwd=root, check=True, env=_ENV)
    subprocess.run(["git", "commit", "-q", "-m", "seed"], cwd=root, check=True, env=_ENV)


def test_the_guard_follows_a_job_into_make_actions_scripts_and_installs(tmp_path: Path) -> None:
    root = tmp_path / "repo"
    _seed_workflows(root)
    files = guard._tracked_files(root)
    makefile = guard.parse_makefile((root / "Makefile").read_text(encoding="utf-8"))
    jobs = guard._gated_jobs((root / ".github/workflows/ci.yml").read_text(encoding="utf-8"))
    assert {name: outputs for name, (outputs, _) in jobs.items()} == {
        "rust-test": frozenset({"rust"}),
        "rust-test-run": frozenset({"rust"}),
    }
    assert guard.workflow_reads(jobs["rust-test"][1], root, files, makefile) == {
        "Makefile",
        "scripts/strip.py",
        "task/extra.json",
    }
    smoke = guard._gated_jobs((root / ".github/workflows/smoke.yml").read_text(encoding="utf-8"))
    assert guard.workflow_reads(smoke["build"][1], root, files, makefile) == {
        ".github/actions/a/action.yml",
        "scripts/a.sh",
        "scripts/b.py",
        "scripts/c.py",
        "task/table.tsv",
        "pkg/pyproject.toml",
        "pkg/src/p/x.py",
    }


def test_the_guard_fails_for_a_job_read_its_class_skips(tmp_path: Path) -> None:
    root = tmp_path / "repo"
    _seed_workflows(root)
    problems, _ = guard.workflow_findings(root)
    found = {
        (problem.split(": job ")[1].split(" ")[0], problem.split(" reads ")[1].split(",")[0])
        for problem in problems
    }
    assert found == {
        ("rust-test", "scripts/strip.py"),
        ("rust-test", "task/extra.json"),
        ("rust-test-run", "scripts/fetch.py"),
        ("build", ".github/actions/a/action.yml"),
        ("build", "scripts/a.sh"),
        ("build", "scripts/b.py"),
        ("build", "scripts/c.py"),
        ("build", "task/table.tsv"),
    }
