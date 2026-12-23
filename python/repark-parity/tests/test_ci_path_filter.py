from __future__ import annotations

import importlib
import itertools
import os
import re
import subprocess
import sys
from pathlib import Path
from types import ModuleType

import pytest

_REPO = Path(__file__).resolve().parents[3]
_SCRIPTS = _REPO / "scripts"
_WORKFLOWS = _REPO / ".github" / "workflows"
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


ci_path_filter = _load("ci_path_filter")
guard = _load("check_ci_path_filter")

ALL = {"rust": True, "python_wheel": True, "engine": True}
BOTH = {"rust": True, "python_wheel": True, "engine": False}
RUST_ONLY = {"rust": True, "python_wheel": False, "engine": False}
WHEEL_ONLY = {"rust": False, "python_wheel": True, "engine": False}
NEITHER = {"rust": False, "python_wheel": False, "engine": False}
ENGINE_ONLY = {"rust": False, "python_wheel": False, "engine": True}
RUST_AND_ENGINE = {"rust": True, "python_wheel": False, "engine": True}

CASES: tuple[tuple[str, tuple[str, ...], dict[str, bool]], ...] = (
    ("pure-rs", ("crates/repark-core/src/session.rs",), BOTH),
    ("pure-facade-source", ("python/repark/src/repark/spark/functions.py",), WHEEL_ONLY),
    ("facade-test-source", ("python/repark/tests/sql/test_merge_into.py",), WHEEL_ONLY),
    ("rust-read-fixture", ("python/repark/tests/writes/u8_write_sql_spark_oracle.json",), BOTH),
    ("task-wo-probe", ("task/wo/some-unit-1/evidence/probes/probe.py",), NEITHER),
    (
        "task-wo-evidence",
        (
            "task/wo/some-unit-1/evidence/raw/cells.jsonl.gz",
            "task/wo/some-unit-1/evidence/raw/cells.tsv",
            "task/wo/some-unit-1/evidence/jar/javap.xml",
        ),
        NEITHER,
    ),
    ("markdown-only", ("README.md", "docs/guide/sql.md", "task/lessons.md"), NEITHER),
    ("ledger-only", ("task/ledgers/staging/some-unit-1-ledger.md",), NEITHER),
    ("aws-acceptance-alone", (".github/workflows/aws-acceptance.yml",), NEITHER),
    ("ci-yml-alone", (".github/workflows/ci.yml",), RUST_AND_ENGINE),
    ("safety-workflow", (".github/workflows/safety.yml",), WHEEL_ONLY),
    ("safety-inputs", ("docs/cutover/m0-qualification-2026-12-20.jsonl",), WHEEL_ONLY),
    ("shadow-grid", ("scripts/engine_rows.py",), WHEEL_ONLY),
    ("shadow-grid-baseline", ("docs/engine/rows-baseline.tsv",), WHEEL_ONLY),
    ("review-corpus", ("docs/cutover/staging-review-2026-12-21.jsonl",), WHEEL_ONLY),
    ("smoke-yml-alone", (".github/workflows/smoke.yml",), WHEEL_ONLY),
    ("smoke-and-rust", (".github/workflows/smoke.yml", "crates/repark-core/src/lib.rs"), BOTH),
    ("cache-action", (".github/actions/rust-cache/action.yml",), ALL),
    ("build-metrics", ("scripts/ci_build_metrics.py",), ALL),
    ("cache-warm-alone", (".github/workflows/cache-warm.yml",), ALL),
    ("parity-harness-test", ("python/repark-parity/tests/test_ci_path_filter.py",), NEITHER),
    ("guard-script", ("scripts/check_docs_links.py",), NEITHER),
    ("example-coverage-script", ("scripts/check_example_coverage.py",), WHEEL_ONLY),
    ("liveness-script", ("scripts/check_matrix_test_liveness.py",), RUST_ONLY),
    ("doctest-guard", ("scripts/run_doctests.py",), RUST_ONLY),
    ("facade-shard-script", ("scripts/facade_shards.py",), WHEEL_ONLY),
    ("facade-shard-table", ("python/repark/tests/facade_shards.tsv",), WHEEL_ONLY),
    ("dbt-adapter", ("python/dbt-repark/src/dbt/adapters/repark/impl.py",), WHEEL_ONLY),
    ("classifier-itself", ("scripts/ci_path_filter.py",), ALL),
    ("unclassified-path", ("tools/new-thing.cfg",), ALL),
    ("workspace-manifest", ("Cargo.lock",), ALL),
    ("empty-diff", (), ALL),
    ("engine-crate-a-shipping-crate-builds", ("crates/repark-types/src/lib.rs",), ALL),
    ("engine-crate-the-shadow-builds", ("crates/repark-bridge-datafusion/src/lib.rs",), ALL),
    ("root-manifest", ("Cargo.toml",), ALL),
    ("vendored-iceberg", ("vendor/iceberg-rust/crates/iceberg/src/lib.rs",), BOTH),
    ("vendored-iceberg-lockfile", ("vendor/iceberg-rust/Cargo.lock",), BOTH),
    ("lint-configuration", ("clippy.toml",), RUST_AND_ENGINE),
    ("crate-graph-gate", ("scripts/check_crate_dag.py",), RUST_AND_ENGINE),
    ("engine-documents", ("docs/engine/architecture.md", "docs/engine/map.md"), NEITHER),
)

INVENTORY: tuple[tuple[str, dict[str, bool]], ...] = (
    ("docs/corpus/commit-cells-2026-11-04.jsonl", BOTH),
    ("docs/corpus/hadoop-discovery-cells-2026-11-03.jsonl", BOTH),
    ("docs/corpus/hadoop-discovery-repark-goldens-2026-11-13.jsonl", BOTH),
    ("docs/corpus/nested-cells-2026-11-03.jsonl", BOTH),
    ("docs/design/python-facade.md", RUST_ONLY),
    ("docs/design/sql-doors.md", RUST_ONLY),
    ("docs/examples/config/map.md", BOTH),
    ("docs/examples/config/read.toml", BOTH),
    ("docs/examples/config/write.toml", BOTH),
    ("docs/spark-sql-iceberg-parity.md", BOTH),
    ("docs/testing.md", RUST_ONLY),
    ("docs/tier2-aws.md", RUST_ONLY),
    ("python/repark-parity/fixtures/torture/data/ice_nested_evo_1/oracle.json", BOTH),
    ("python/repark-parity/fixtures/torture/data/ice_occ_scoped_1/map.md", BOTH),
    ("python/repark-parity/fixtures/torture/data/ice_occ_scoped_1/spark_occ_oracle.json", BOTH),
    ("python/repark-parity/fixtures/torture/data/ice_occ_scoped_1/spark_occ_oracle2.json", BOTH),
    ("python/repark-parity/fixtures/torture/data/ice_occ_scoped_1/spark_occ_oracle3.json", BOTH),
    ("python/repark-parity/fixtures/torture/data/ice_occ_scoped_1/spark_occ_oracle4.json", BOTH),
    ("python/repark-parity/tests/live_spark/c3_stride_grid.txt", RUST_ONLY),
    ("python/repark/tests/iceberg/test_v3_cow_dml.py", BOTH),
    ("python/repark/tests/sql/data/struct_compare_by_position_cells.jsonl", BOTH),
    ("python/repark/tests/sql/data/struct_compare_seat_family_cells.jsonl", BOTH),
    ("python/repark/tests/writes/ice_merge_append_1_truth.json", BOTH),
    ("python/repark/tests/writes/u8_write_sql_nested_spark_oracle.json", BOTH),
    ("python/repark/tests/writes/u8_write_sql_spark_oracle.json", BOTH),
    ("task/ledgers/archive/2026-08/2026-08-31-v3-4-serve-lineage-columns-ledger.md", RUST_ONLY),
    ("task/todo.md", RUST_ONLY),
    ("vendor/iceberg-rust/PROVENANCE.md", BOTH),
)


WHEEL_INVENTORY: tuple[tuple[str, dict[str, bool]], ...] = (
    ("python/repark-parity/pyproject.toml", BOTH),
    ("python/repark-parity/src/repark_parity/compare.py", WHEEL_ONLY),
    ("python/repark-parity/compat/smoke_suite.py", WHEEL_ONLY),
    ("python/repark-parity/bench/tpch/runner.py", WHEEL_ONLY),
    ("python/repark-parity/datasets/map.md", WHEEL_ONLY),
    ("python/repark-parity/fixtures/torture/data/ice_spark_table_1/map.md", WHEEL_ONLY),
    ("python/repark-parity/tests/live_spark/fw1_callback_oracle.json", BOTH),
    ("python/dbt-repark/tests/test_aws_acceptance_gold.py", WHEEL_ONLY),
    ("python/repark/tests/parity/data/write_path_envelope_matrix_1/envelope-table.md", WHEEL_ONLY),
    ("docs/examples/catalog/cache_table.py", WHEEL_ONLY),
    ("docs/examples/inventory.txt", WHEEL_ONLY),
    ("docs/corpus/reaudit-cells-2026-11-05.jsonl", BOTH),
    ("docs/guide/iceberg-guide.md", WHEEL_ONLY),
    ("docs/perf/profiles-1-probe/map.md", WHEEL_ONLY),
    ("task/roadmap/epic-term/v1-0-iceberg-v3-northstar.md", WHEEL_ONLY),
    ("scripts/check_lib_py.py", WHEEL_ONLY),
    ("scripts/check_python_conventions.py", WHEEL_ONLY),
    ("scripts/check_parity_live_dual_wire.py", WHEEL_ONLY),
    (".github/workflows/parity-live.yml", WHEEL_ONLY),
    ("uv.lock", WHEEL_ONLY),
    ("Makefile", ALL),
    ("python/repark-parity/tests/test_ci_path_filter.py", NEITHER),
    ("python/repark-parity/record_ta_goldens.py", NEITHER),
)


def _git(repo: Path, *args: str) -> str:
    return subprocess.run(
        ["git", "-C", str(repo), *args], capture_output=True, check=True, text=True, env=_ENV
    ).stdout


def _commit(repo: Path, message: str) -> str:
    _git(repo, "add", "-A")
    _git(repo, "commit", "-q", "-m", message)
    return _git(repo, "rev-parse", "HEAD").strip()


def _write(repo: Path, relative: str, text: str) -> None:
    path = repo / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    root = tmp_path / "repo"
    root.mkdir()
    _git(root, "init", "-q", "-b", "main")
    _write(root, "crates/repark-core/src/lib.rs", "pub fn f() {}\n")
    _write(root, "crates/repark-core/tests/fixture.json", "{}\n")
    _write(root, "docs/guide/a b.md", "# a\n")
    _write(root, "task/ledgers/staging/x-ledger.md", "# x\n")
    _commit(root, "base")
    return root


@pytest.mark.parametrize(("paths", "expected"), [c[1:] for c in CASES], ids=[c[0] for c in CASES])
def test_classifier_table(paths: tuple[str, ...], expected: dict[str, bool]) -> None:
    assert ci_path_filter.classify(list(paths)) == expected


OUTSIDE = "repark-bridge-datafusion"

OLD_JOBS = ("rust", "python_wheel")

OUTSIDE_CASES: tuple[tuple[str, tuple[str, ...], dict[str, bool]], ...] = (
    ("engine-crate-source", (f"crates/{OUTSIDE}/src/lib.rs",), ENGINE_ONLY),
    ("engine-crate-contract", (f"crates/{OUTSIDE}/map.md",), ENGINE_ONLY),
    ("engine-and-old-crate", (f"crates/{OUTSIDE}/src/lib.rs", "crates/repark-sql/src/lib.rs"), ALL),
)


def _outside_the_shipping_jobs(monkeypatch: pytest.MonkeyPatch) -> None:
    glob = f"crates/{OUTSIDE}/**"
    jobs = tuple(
        job._replace(skips=(*job.skips, glob)) if job.output in OLD_JOBS else job
        for job in ci_path_filter.JOBS
    )
    monkeypatch.setattr(ci_path_filter, "JOBS", jobs)


@pytest.mark.parametrize(
    ("paths", "expected"), [c[1:] for c in OUTSIDE_CASES], ids=[c[0] for c in OUTSIDE_CASES]
)
def test_an_engine_crate_the_shipping_jobs_skip_is_classified_by_its_own_job(
    paths: tuple[str, ...], expected: dict[str, bool], monkeypatch: pytest.MonkeyPatch
) -> None:
    _outside_the_shipping_jobs(monkeypatch)
    assert ci_path_filter.classify(list(paths)) == expected


@pytest.mark.parametrize(("path", "expected"), INVENTORY, ids=[row[0] for row in INVENTORY])
def test_every_inventoried_rust_read_runs_the_rust_jobs(
    path: str, expected: dict[str, bool]
) -> None:
    assert ci_path_filter.classify([path]) == expected


@pytest.mark.parametrize(
    ("path", "expected"), WHEEL_INVENTORY, ids=[row[0] for row in WHEEL_INVENTORY]
)
def test_every_measured_wheel_read_runs_the_wheel_jobs(
    path: str, expected: dict[str, bool]
) -> None:
    assert ci_path_filter.classify([path]) == expected


def test_inventory_table_is_the_tree_derived_read_set() -> None:
    files = guard._tracked_files(_REPO)
    reads, opaque = guard.rust_reads(_REPO, files)
    derived = {path for read in reads for path in guard._required_paths(read, files)}
    assert opaque == []
    assert derived == {path for path, _ in INVENTORY}


def test_a_fourth_output_is_one_more_row(monkeypatch: pytest.MonkeyPatch) -> None:
    server = ci_path_filter.Job("server", ("crates/repark-server/**",))
    monkeypatch.setattr(ci_path_filter, "JOBS", (*ci_path_filter.JOBS, server))
    assert ci_path_filter.classify(["crates/repark-server/src/lib.rs"]) == {**BOTH, "server": True}
    assert ci_path_filter.classify(["task/wo/x/probe.py"]) == {**NEITHER, "server": False}
    assert ci_path_filter.classify(None) == {**ALL, "server": True}


@pytest.mark.parametrize("base", ["", "0" * 40, "1" * 40, "not-a-commit"])
def test_missing_or_unreachable_base_fails_closed(
    repo: Path, monkeypatch: pytest.MonkeyPatch, base: str
) -> None:
    monkeypatch.chdir(repo)
    assert ci_path_filter.changed_paths(base, "HEAD") is None
    assert ci_path_filter.classify(ci_path_filter.changed_paths(base, "HEAD")) == ALL


def test_unreadable_diff_fails_closed(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    assert ci_path_filter.changed_paths("HEAD~1", "HEAD") is None


def test_records_only_push_to_main_skips_both(repo: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    before = _git(repo, "rev-parse", "HEAD").strip()
    _write(repo, "task/ledgers/staging/x-ledger.md", "# x\n\nmore\n")
    _write(repo, "task/wo/x/evidence/probe.py", "print(1)\n")
    after = _commit(repo, "records")
    monkeypatch.chdir(repo)
    paths = ci_path_filter.changed_paths(before, after)
    assert sorted(paths or []) == [
        "task/ledgers/staging/x-ledger.md",
        "task/wo/x/evidence/probe.py",
    ]
    assert ci_path_filter.classify(paths) == NEITHER


def test_rename_across_the_boundary_names_both_sides(
    repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    before = _git(repo, "rev-parse", "HEAD").strip()
    (repo / "docs/archive").mkdir(parents=True)
    _git(repo, "mv", "crates/repark-core/tests/fixture.json", "docs/archive/fixture.json")
    after = _commit(repo, "move a fixture out of crates")
    monkeypatch.chdir(repo)
    paths = ci_path_filter.changed_paths(before, after)
    assert sorted(paths or []) == [
        "crates/repark-core/tests/fixture.json",
        "docs/archive/fixture.json",
    ]
    assert ci_path_filter.classify(paths)["rust"] is True


def test_deleted_file_counts(repo: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    before = _git(repo, "rev-parse", "HEAD").strip()
    _git(repo, "rm", "-q", "crates/repark-core/src/lib.rs")
    after = _commit(repo, "delete")
    monkeypatch.chdir(repo)
    paths = ci_path_filter.changed_paths(before, after)
    assert paths == ["crates/repark-core/src/lib.rs"]
    assert ci_path_filter.classify(paths) == BOTH


def test_path_with_a_space(repo: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    before = _git(repo, "rev-parse", "HEAD").strip()
    _write(repo, "docs/guide/a b.md", "# a\n\nb\n")
    _write(repo, "crates/repark-core/src/new file.rs", "\n")
    after = _commit(repo, "spaces")
    monkeypatch.chdir(repo)
    paths = ci_path_filter.changed_paths(before, after)
    assert sorted(paths or []) == ["crates/repark-core/src/new file.rs", "docs/guide/a b.md"]
    assert ci_path_filter.classify(["docs/guide/a b.md"]) == NEITHER
    assert ci_path_filter.classify(paths) == BOTH


def test_command_line_writes_github_outputs(repo: Path) -> None:
    before = _git(repo, "rev-parse", "HEAD").strip()
    _write(repo, "task/ledgers/staging/x-ledger.md", "# y\n")
    after = _commit(repo, "records")
    script = str(_SCRIPTS / "ci_path_filter.py")
    run = subprocess.run(
        [sys.executable, script, "--base", before, "--head", after],
        capture_output=True,
        text=True,
        check=True,
        cwd=repo,
    )
    assert run.stdout.splitlines() == ["rust=false", "python_wheel=false", "engine=false"]
    missing = subprocess.run(
        [sys.executable, script, "--base", "", "--head", after],
        capture_output=True,
        text=True,
        check=True,
        cwd=repo,
    )
    assert missing.stdout.splitlines() == ["rust=true", "python_wheel=true", "engine=true"]


def test_guard_passes_on_the_tree() -> None:
    problems, covered = guard.findings(_REPO)
    assert problems == []
    assert covered == len(INVENTORY)


def test_guard_fails_when_a_listed_read_leaves_the_filter(monkeypatch: pytest.MonkeyPatch) -> None:
    rust, wheel, engine = ci_path_filter.JOBS
    dropped = "python/repark/tests/iceberg/test_v3_cow_dml.py"
    narrowed = rust._replace(reads=tuple(g for g in rust.reads if g != dropped))
    monkeypatch.setattr(ci_path_filter, "JOBS", (narrowed, wheel, engine))
    problems, _ = guard.findings(_REPO)
    assert len(problems) == 1
    assert "crates/repark-spark/tests/unit/v3_lineage.rs:" in problems[0]
    assert dropped in problems[0]


def test_guard_fails_on_a_seeded_out_of_crate_read(repo: Path) -> None:
    _write(repo, "docs/notes/table.json", "{}\n")
    _write(
        repo,
        "crates/repark-core/src/seeded.rs",
        'const T: &str = include_str!("../../../docs/notes/table.json");\n',
    )
    _commit(repo, "seed")
    problems, _ = guard.findings(repo)
    assert len(problems) == 1
    assert "crates/repark-core/src/seeded.rs:1" in problems[0]
    assert "docs/notes/table.json" in problems[0]


def test_guard_fails_on_a_crate_escape_it_cannot_resolve(repo: Path) -> None:
    _write(
        repo,
        "crates/repark-core/src/opaque.rs",
        "fn p() -> std::path::PathBuf {\n"
        '    std::path::Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap().join(NAME)\n'
        "}\n",
    )
    _commit(repo, "opaque")
    problems, _ = guard.findings(repo)
    assert problems == [
        "crates/repark-core/src/opaque.rs: climbs out of its crate but names no path this "
        "guard can resolve"
    ]


def test_guard_and_classifier_are_dual_wired() -> None:
    makefile = (_REPO / "Makefile").read_text(encoding="utf-8")
    workflow = (_WORKFLOWS / "ci.yml").read_text(encoding="utf-8")
    assert "ci: check-ci-path-filter\n" in makefile
    assert "check-ci-path-filter:\n\tpython3 scripts/check_ci_path_filter.py\n" in makefile
    assert workflow.count("run: python3 scripts/check_ci_path_filter.py\n") == 1
    invocation = (
        'run: python3 scripts/ci_path_filter.py --base "$BASE" --head "$HEAD_SHA" >> '
        '"$GITHUB_OUTPUT"'
    )
    for name in ("ci.yml", "smoke.yml"):
        text = (_WORKFLOWS / name).read_text(encoding="utf-8")
        block = _job_block(text, "changes")
        assert invocation in block
        assert "BASE: ${{ github.event.pull_request.base.sha || github.event.before }}" in block
        assert "filter: blob:none" in block
        assert "fetch-depth: 0" in block
    guards = _job_block(workflow, "guards")
    assert "fetch-depth: 0" in guards
    assert "filter:" not in guards


def _job_block(text: str, job: str) -> str:
    match = re.search(rf"(?ms)^  {re.escape(job)}:\n(.*?)(?=^  [A-Za-z0-9_-]+:\n|\Z)", text)
    assert match is not None, job
    return match.group(1)


def _field(block: str, key: str) -> str:
    match = re.search(rf"(?m)^    {key}:\s*(.+?)\s*$", block)
    assert match is not None, key
    return match.group(1)


def _gate_env(block: str) -> dict[str, str]:
    return dict(re.findall(r"(?m)^ {10}([A-Z_]+): \$\{\{ (.+?) \}\}$", block))


def _gate_script(block: str) -> str:
    match = re.search(r"(?ms)^        run: \|\n(.*?)(?=^ {0,8}\S|\Z)", block)
    assert match is not None
    return "\n".join(line[10:] for line in match.group(1).splitlines())


def _gate_passes(script: str, env: dict[str, str]) -> bool:
    run = subprocess.run(
        ["bash", "-e", "-c", script],
        capture_output=True,
        text=True,
        check=False,
        env={"PATH": os.environ["PATH"], **env},
    )
    return run.returncode == 0


RESULTS = ("success", "failure", "cancelled", "skipped")
CLASSIFIER = ("true", "false", "")

RUST_GATE_TABLE: tuple[tuple[str, str, str, bool], ...] = (
    ("success", "true", "success", True),
    ("success", "true", "failure", False),
    ("success", "true", "cancelled", False),
    ("success", "false", "skipped", True),
    ("success", "", "skipped", False),
    ("failure", "true", "skipped", False),
    ("failure", "false", "skipped", False),
    ("failure", "", "skipped", False),
    ("cancelled", "true", "skipped", False),
    ("cancelled", "false", "skipped", False),
    ("cancelled", "", "skipped", False),
    ("skipped", "true", "skipped", False),
    ("skipped", "false", "skipped", False),
    ("skipped", "", "skipped", False),
)


def _run_job_result(changes: str, output: str, if_line: str, outcome: str) -> str:
    condition = re.fullmatch(r"needs\.changes\.outputs\.\w+ == '(\w+)'", if_line)
    assert condition is not None, if_line
    runs = changes == "success" and output == condition.group(1)
    return outcome if runs else "skipped"


def test_rust_gate_table_covers_every_combination() -> None:
    combos = {(c, o) for c, o, _, _ in RUST_GATE_TABLE}
    assert combos == {(c, o) for c in RESULTS for o in CLASSIFIER}


@pytest.mark.parametrize(("gate", "job"), [("rust-lint-gate", "rust-lint")])
def test_rust_gates_on_the_real_job_graph(gate: str, job: str) -> None:
    text = (_WORKFLOWS / "ci.yml").read_text(encoding="utf-8")
    run_block = _job_block(text, job)
    gate_block = _job_block(text, gate)
    assert _field(run_block, "needs") == "changes"
    if_line = _field(run_block, "if")
    assert if_line == "needs.changes.outputs.rust == 'true'"
    assert _field(gate_block, "needs") == f"[changes, {job}]"
    assert _field(gate_block, "if") == "always()"
    assert _gate_env(gate_block) == {
        "RUST": "needs.changes.outputs.rust",
        "CHANGES": "needs.changes.result",
        "RUN": f"needs.{job}.result",
    }
    script = _gate_script(gate_block)
    for changes, output, outcome, expected in RUST_GATE_TABLE:
        run = _run_job_result(changes, output, if_line, outcome)
        assert run == outcome, (changes, output)
        env = {"CHANGES": changes, "RUST": output, "RUN": run}
        assert _gate_passes(script, env) is expected, (gate, changes, output, run)


SMOKE_GATE_TABLE: tuple[tuple[str, str, str, str, bool], ...] = (
    ("success", "true", "success", "success", True),
    ("success", "true", "success", "failure", False),
    ("success", "true", "failure", "skipped", False),
    ("success", "true", "cancelled", "skipped", False),
    ("success", "false", "skipped", "skipped", True),
    ("success", "", "skipped", "skipped", False),
    ("failure", "true", "skipped", "skipped", False),
    ("failure", "false", "skipped", "skipped", False),
    ("failure", "", "skipped", "skipped", False),
    ("cancelled", "true", "skipped", "skipped", False),
    ("cancelled", "false", "skipped", "skipped", False),
    ("cancelled", "", "skipped", "skipped", False),
    ("skipped", "true", "skipped", "skipped", False),
    ("skipped", "false", "skipped", "skipped", False),
    ("skipped", "", "skipped", "skipped", False),
)


def test_smoke_gate_table_covers_every_combination() -> None:
    combos = {(c, o) for c, o, _, _, _ in SMOKE_GATE_TABLE}
    assert combos == {(c, o) for c in RESULTS for o in CLASSIFIER}


def test_smoke_gate_on_the_real_job_graph() -> None:
    text = (_WORKFLOWS / "smoke.yml").read_text(encoding="utf-8")
    build = _job_block(text, "build")
    if_line = _field(build, "if")
    assert _field(build, "needs") == "changes"
    assert if_line == "needs.changes.outputs.python_wheel == 'true'"
    for downstream in ("import-smoke", "facade", "dbt", "examples", "safety"):
        block = _job_block(text, downstream)
        assert _field(block, "needs") == "build"
        assert re.search(r"(?m)^    if:", block) is None
    gate = _job_block(text, "smoke")
    assert _field(gate, "needs") == "[changes, build, import-smoke, facade, dbt, examples, safety]"
    assert _gate_env(gate) == {
        "PYTHON_WHEEL": "needs.changes.outputs.python_wheel",
        "CHANGES": "needs.changes.result",
        "BUILD": "needs.build.result",
        "IMPORT_SMOKE": "needs.import-smoke.result",
        "FACADE": "needs.facade.result",
        "DBT": "needs.dbt.result",
        "EXAMPLES": "needs.examples.result",
        "SAFETY": "needs.safety.result",
    }
    script = _gate_script(gate)
    for changes, output, built, after, expected in SMOKE_GATE_TABLE:
        assert _run_job_result(changes, output, if_line, built) == built, (changes, output)
        downstream = after if built == "success" else "skipped"
        assert downstream == after, (changes, output, built)
        env = {
            "CHANGES": changes,
            "PYTHON_WHEEL": output,
            "BUILD": built,
            "IMPORT_SMOKE": "success" if downstream != "skipped" else "skipped",
            "FACADE": downstream,
            "DBT": "success" if downstream != "skipped" else "skipped",
            "EXAMPLES": "success" if downstream != "skipped" else "skipped",
            "SAFETY": "success" if downstream != "skipped" else "skipped",
        }
        assert _gate_passes(script, env) is expected, (changes, output, built, downstream)
        if expected and output == "true":
            assert not _gate_passes(script, {**env, "IMPORT_SMOKE": "failure"})
            for status in ("failure", "cancelled", "skipped"):
                assert not _gate_passes(script, {**env, "SAFETY": status})


check_crate_dag = _load("check_crate_dag")
crate_metadata = _load("crate_metadata")
run_doctests = _load("run_doctests")
liveness = _load("check_matrix_test_liveness")

ENGINE = tuple(check_crate_dag.engine_packages())
OUTCOMES = ("success", "failure")


def _test_gate_passes(
    changes: str,
    rust: str,
    run: str,
    partitions: str,
    engine: str,
    engine_run: str,
    bridge_run: str,
) -> bool:
    if changes != "success" or engine not in ("true", "false") or rust not in ("true", "false"):
        return False
    engine_ok = engine == "false" or (engine_run == "success" and bridge_run == "success")
    return engine_ok and (rust == "false" or (run == "success" and partitions == "success"))


def test_rust_test_gate_on_the_real_job_graph_with_both_engine_jobs() -> None:
    text = (_WORKFLOWS / "ci.yml").read_text(encoding="utf-8")
    gate = _job_block(text, "rust-test-gate")
    engine = _job_block(text, "engine")
    bridge = _job_block(text, "engine-bridge")
    partitions = _job_block(text, "rust-test-run")
    rust_if = _field(_job_block(text, "rust-test"), "if")
    engine_if = _field(engine, "if")
    bridge_if = _field(bridge, "if")
    assert rust_if == "needs.changes.outputs.rust == 'true'"
    assert engine_if == "needs.changes.outputs.engine == 'true'"
    assert bridge_if == engine_if
    assert _field(engine, "needs") == "changes"
    assert _field(bridge, "needs") == "changes"
    assert _field(partitions, "needs") == "rust-test"
    assert re.search(r"(?m)^    if:", partitions) is None
    assert "fail-fast: false" in partitions
    assert _field(gate, "needs") == "[changes, rust-test, rust-test-run, engine, engine-bridge]"
    assert _field(gate, "if") == "always()"
    assert _gate_env(gate) == {
        "RUST": "needs.changes.outputs.rust",
        "CHANGES": "needs.changes.result",
        "RUN": "needs.rust-test.result",
        "PARTITIONS": "needs.rust-test-run.result",
        "ENGINE": "needs.changes.outputs.engine",
        "ENGINE_RUN": "needs.engine.result",
        "BRIDGE_RUN": "needs.engine-bridge.result",
    }
    script = _gate_script(gate)
    outcomes = list(itertools.product(OUTCOMES, RESULTS, OUTCOMES, OUTCOMES))
    for changes in RESULTS:
        for rust in CLASSIFIER:
            for engine_output in CLASSIFIER:
                for rust_outcome, part_outcome, engine_outcome, bridge_outcome in outcomes:
                    run = _run_job_result(changes, rust, rust_if, rust_outcome)
                    parts = part_outcome if run == "success" else "skipped"
                    engine_run = _run_job_result(changes, engine_output, engine_if, engine_outcome)
                    bridge_run = _run_job_result(changes, engine_output, bridge_if, bridge_outcome)
                    env = {
                        "CHANGES": changes,
                        "RUST": rust,
                        "RUN": run,
                        "PARTITIONS": parts,
                        "ENGINE": engine_output,
                        "ENGINE_RUN": engine_run,
                        "BRIDGE_RUN": bridge_run,
                    }
                    expected = _test_gate_passes(
                        changes, rust, run, parts, engine_output, engine_run, bridge_run
                    )
                    assert _gate_passes(script, env) is expected, env


def test_the_partitions_cover_every_slice_of_one_archive() -> None:
    text = (_WORKFLOWS / "ci.yml").read_text(encoding="utf-8")
    build = _job_block(text, "rust-test")
    partitions = _job_block(text, "rust-test-run")
    matrix = re.search(r"(?m)^        partition: \[([\d, ]+)\]$", partitions)
    assert matrix is not None
    numbers = [int(number) for number in matrix.group(1).split(",")]
    command = re.search(r'TEST_PARTITION="\$PARTITION/(\d+)"', partitions)
    assert command is not None
    count = int(command.group(1))
    assert numbers == list(range(1, count + 1))
    assert f"partition ${{{{ matrix.partition }}}} of {count})" in partitions
    archive = 'NEXTEST_ARCHIVE="$RUNNER_TEMP/workspace-tests.tar.zst"'
    assert f"run: make rust-test-archive {archive}" in build
    assert "run: python3 scripts/run_doctests.py" in build
    assert "run: ./scripts/check_matrix_test_liveness.sh" in build
    assert "name: rust-tests\n          path: ${{ runner.temp }}/workspace-tests.tar.zst" in build
    assert "name: rust-tests\n          path: ${{ runner.temp }}/rust-tests" in partitions
    assert 'NEXTEST_ARCHIVE="$RUNNER_TEMP/rust-tests/workspace-tests.tar.zst"' in partitions
    makefile = (_REPO / "Makefile").read_text(encoding="utf-8")
    for recipe in (
        "cargo nextest archive --locked --workspace $(ENGINE_EXCLUDES) "
        "--archive-file $(NEXTEST_ARCHIVE)",
        "cargo nextest run --archive-file $(NEXTEST_ARCHIVE) --workspace-remap . "
        "--partition count:$(TEST_PARTITION)",
    ):
        assert f"\t{recipe}\n" in makefile, recipe


def test_rust_test_gate_fails_on_either_engine_job_and_passes_when_both_are_skipped() -> None:
    script = _gate_script(
        _job_block((_WORKFLOWS / "ci.yml").read_text(encoding="utf-8"), "rust-test-gate")
    )
    base = {"CHANGES": "success", "RUST": "false", "RUN": "skipped", "ENGINE": "true"}
    ran = {"ENGINE_RUN": "success", "BRIDGE_RUN": "success"}
    assert _gate_passes(script, {**base, **ran})
    for job in ran:
        for result in ("failure", "cancelled", "skipped"):
            assert not _gate_passes(script, {**base, **ran, job: result}), (job, result)
    skipped = {"ENGINE": "false", "ENGINE_RUN": "skipped", "BRIDGE_RUN": "skipped"}
    assert _gate_passes(script, {**base, **skipped})
    rust = {"CHANGES": "success", "RUST": "true", "RUN": "success", "PARTITIONS": "success"}
    assert _gate_passes(script, {**rust, **skipped})
    for result in ("failure", "cancelled", "skipped"):
        assert not _gate_passes(script, {**rust, **skipped, "PARTITIONS": result}), result


def test_the_engine_jobs_and_their_warm_jobs_spell_no_crate_name() -> None:
    workflow = (_WORKFLOWS / "ci.yml").read_text(encoding="utf-8")
    warm = (_WORKFLOWS / "cache-warm.yml").read_text(encoding="utf-8")
    makefile = (_REPO / "Makefile").read_text(encoding="utf-8")
    jobs = {
        "without-bridge": (
            _job_block(workflow, "engine"),
            _job_block(warm, "warm-engine"),
            "name: engine crates (fmt + clippy + test)",
            "engine",
        ),
        "bridge": (
            _job_block(workflow, "engine-bridge"),
            _job_block(warm, "warm-engine-bridge"),
            "name: engine bridge crate (fmt + clippy + test)",
            "engine-bridge",
        ),
    }
    for selection, (job, warm_job, name, family) in jobs.items():
        assert name in job
        assert [line.strip() for line in job.splitlines() if "run:" in line] == [
            *(
                f"run: make engine-{target} ENGINE_SET={selection}"
                for target in ("fmt", "clippy", "test")
            ),
            "run: python3 scripts/ci_build_metrics.py",
        ]
        assert [line.strip() for line in warm_job.splitlines() if "run:" in line] == [
            f"run: make engine-{target} ENGINE_SET={selection}" for target in ("clippy", "test")
        ]
        for block in (job, warm_job):
            assert f"          family: {family}\n" in block
            assert 'writer: "true"' in block
            assert not any(crate in block for crate in ENGINE)
    start = makefile.index(".PHONY: engine-check")
    targets = makefile[start : makefile.index(".PHONY: rust-test-cluster")]
    assert not any(name in targets for name in ENGINE)
    assert (
        "$(shell python3 scripts/check_crate_dag.py --engine-packages $(ENGINE_SET:%=--%) $(CRATE))"
        in makefile
    )
    assert not any(name in makefile for name in ENGINE)


def test_the_two_engine_sets_split_the_engine_crates() -> None:
    script = str(_SCRIPTS / "check_crate_dag.py")
    printed: dict[str, list[str]] = {}
    for selection in ("bridge", "without-bridge"):
        result = subprocess.run(
            [sys.executable, script, "--engine-packages", f"--{selection}"],
            capture_output=True,
            text=True,
            check=True,
        )
        words = result.stdout.split()
        assert words[::2] == ["-p"] * (len(words) // 2)
        printed[selection] = words[1::2]
        mixed = subprocess.run(
            [sys.executable, script, "--engine-packages", f"--{selection}", ENGINE[0]],
            capture_output=True,
            text=True,
            check=False,
        )
        assert (mixed.returncode, mixed.stdout) == (2, "")
        assert f"not an engine crate: --{selection}" in mixed.stderr
    assert printed["bridge"] == [check_crate_dag.BRIDGE]
    assert check_crate_dag.BRIDGE not in printed["without-bridge"]
    assert sorted(printed["bridge"] + printed["without-bridge"]) == list(ENGINE)


def test_the_old_targets_run_over_the_workspace_minus_the_engine_crates() -> None:
    makefile = (_REPO / "Makefile").read_text(encoding="utf-8")
    warm = (_WORKFLOWS / "cache-warm.yml").read_text(encoding="utf-8")
    assert "$(shell python3 scripts/check_crate_dag.py --engine-excludes)" in makefile
    for recipe in (
        "cargo clippy --locked --workspace $(ENGINE_EXCLUDES) --all-targets -- $(CLIPPY_LINTS)",
        "cargo clippy --locked --workspace $(ENGINE_EXCLUDES) --lib --bins -- $(PANIC_BAN_LINTS)",
        "cargo nextest run --locked --workspace $(ENGINE_EXCLUDES)",
        "cargo clippy --locked $(ENGINE_PACKAGES) --all-targets -- $(CLIPPY_LINTS)",
        "cargo clippy --locked $(ENGINE_PACKAGES) --lib --bins -- $(PANIC_BAN_LINTS)",
    ):
        assert f"\t{recipe}\n" in makefile, recipe
    excludes = tuple(check_crate_dag.engine_exclude_arguments())
    assert excludes == tuple(word for name in ENGINE for word in ("--exclude", name))
    doctests = ("cargo", "test", "--locked", "--workspace", *excludes, "--doc")
    assert doctests == run_doctests.DOCTEST_COMMAND
    assert liveness.CARGO_LIST_CMD[: 4 + len(excludes)] == (
        "cargo",
        "test",
        "--locked",
        "--workspace",
        *excludes,
    )
    test_block = _job_block(warm, "warm-test")
    excluded = "$(python3 scripts/check_crate_dag.py --engine-excludes)"
    assert f"run: cargo test --locked --workspace {excluded} --no-run" in test_block


def test_the_engine_boundary_holds_on_the_tree() -> None:
    assert guard.engine_boundary(_REPO, crate_metadata._metadata(_REPO)) == []


def _without(metadata: dict, target: str) -> dict:
    packages = [
        {
            **package,
            "dependencies": [
                dependency for dependency in package["dependencies"] if dependency["name"] != target
            ],
        }
        for package in metadata["packages"]
    ]
    return {"packages": packages}


def _depends(metadata: dict, source: str, target: str) -> dict:
    packages = [
        {**package, "dependencies": [*package["dependencies"], {"name": target, "kind": "dev"}]}
        if package["name"] == source
        else package
        for package in metadata["packages"]
    ]
    return {"packages": packages}


def test_an_old_crate_that_depends_on_an_engine_crate_fails_until_the_old_rows_read_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _outside_the_shipping_jobs(monkeypatch)
    seeded = _depends(_without(crate_metadata._metadata(_REPO), OUTSIDE), "repark-core", OUTSIDE)
    problems = guard.engine_boundary(_REPO, seeded)
    reached = sorted(problem.split("/")[1] for problem in problems)
    assert reached == [OUTSIDE]
    assert all("repark-core depends on" in problem for problem in problems)
    assert all("BUILT_BY_SHIPPING_CRATES" in problem for problem in problems)
    assert ci_path_filter.classify([f"crates/{OUTSIDE}/src/lib.rs"]) == ENGINE_ONLY
    built = {f"crates/{name}/**" for name in reached}
    jobs = tuple(
        job._replace(skips=tuple(glob for glob in job.skips if glob not in built))
        for job in ci_path_filter.JOBS
    )
    monkeypatch.setattr(ci_path_filter, "JOBS", jobs)
    assert guard.engine_boundary(_REPO, seeded) == []
    assert ci_path_filter.classify([f"crates/{OUTSIDE}/src/lib.rs"]) == ALL


def test_an_engine_crate_that_reads_outside_itself_must_run_the_engine_job(repo: Path) -> None:
    _write(repo, "docs/notes/table.json", "{}\n")
    _write(
        repo,
        "crates/repark-types/src/seeded.rs",
        'const T: &str = include_str!("../../../docs/notes/table.json");\n',
    )
    _commit(repo, "seed")
    problems, _ = guard.findings(repo)
    assert problems == [
        "crates/repark-types/src/seeded.rs:1: names '../../../docs/notes/table.json'; a change "
        "to docs/notes/table.json would skip the engine job (scripts/ci_path_filter.py JOBS)"
    ]
