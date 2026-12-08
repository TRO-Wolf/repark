from __future__ import annotations

import hashlib
import importlib.util
import subprocess
import sys
from pathlib import Path
from types import ModuleType

import pytest

_REPO = Path(__file__).resolve().parents[3]
_GUARD = _REPO / "scripts" / "check_parity_live_dual_wire.py"
_SEEDED = "python/repark/tests/writes/test_seeded_uncovered_live_1.py"


def _load_guard() -> ModuleType:
    spec = importlib.util.spec_from_file_location("check_parity_live_dual_wire", _GUARD)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def _texts(guard: ModuleType) -> tuple[str, str, str]:
    return (
        guard.MAKEFILE.read_text(encoding="utf-8"),
        guard.WORKFLOW.read_text(encoding="utf-8"),
        guard.SHARD_TABLE.read_text(encoding="utf-8"),
    )


def _run_guard(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, str(_GUARD), *args],
        capture_output=True,
        text=True,
        cwd=str(_REPO),
        check=False,
    )


def test_guard_passes_on_the_tree() -> None:
    result = _run_guard()
    assert result.returncode == 0, result.stderr
    assert result.stdout.startswith("parity-live dual-wire: OK")


def test_seeded_uncovered_live_module_fails_the_guard(tmp_path: Path) -> None:
    guard = _load_guard()
    seeded = tmp_path / _SEEDED
    seeded.parent.mkdir(parents=True)
    seeded.write_text(
        'import pytest\n\npyspark = pytest.importorskip("pyspark")\n', encoding="utf-8"
    )
    (seeded.parent / "test_seeded_jvm_free_1.py").write_text(
        "def test_one() -> None:\n    assert 1 == 1\n", encoding="utf-8"
    )
    assert guard._live_modules(tmp_path) == {_SEEDED}
    makefile, workflow, table = _texts(guard)
    live = guard._live_modules(_REPO)
    assert guard._errors(makefile, workflow, table, live) == []
    errors = guard._errors(makefile, workflow, table, live | {_SEEDED})
    assert errors == [
        f"parity-live coverage: live test module {_SEEDED} is in no shard of parity_live_shards.tsv"
    ]


def test_every_live_module_is_in_exactly_one_shard() -> None:
    guard = _load_guard()
    _makefile, workflow, table = _texts(guard)
    shards = guard.parse_workflow(workflow).shards
    selected: list[str] = []
    for shard in shards:
        result = _run_guard("--shard", shard)
        assert result.returncode == 0, result.stderr
        selected.extend(result.stdout.split())
    assert len(selected) == len(set(selected))
    assert set(selected) == guard._live_modules(_REPO)
    rows = guard._read_shard_table(table)
    duplicated = table + "\t".join((shards[0], rows[0][1], "1", "-")) + "\n"
    assert f"parity-live coverage: {rows[0][1]} is in 2 shard rows" in guard._coverage_errors(
        guard._read_shard_table(duplicated), guard._live_modules(_REPO), shards
    )


def test_a_group_stays_in_one_shard() -> None:
    guard = _load_guard()
    _makefile, workflow, table = _texts(guard)
    shards = guard.parse_workflow(workflow).shards
    rows = guard._read_shard_table(table)
    grouped = [row for row in rows if row[3] == "io-udf-oracles"]
    assert {row[1].rsplit("/", 1)[1] for row in grouped} == {
        "test_applyinpandas_oracle.py",
        "test_mapinarrow_oracle.py",
        "test_pandas_udf_oracle.py",
        "test_udf_oracle.py",
    }
    assert len({row[0] for row in grouped}) == 1
    moved = next(shard for shard in shards if shard != grouped[0][0])
    split = [(moved, *row[1:]) if row == grouped[0] else row for row in rows]
    errors = guard._coverage_errors(split, guard._live_modules(_REPO), shards)
    assert any("group io-udf-oracles is split across shards" in error for error in errors)


def test_unknown_shard_is_refused() -> None:
    result = _run_guard("--shard", "99")
    assert result.returncode == 1
    assert result.stdout == ""


def test_seeded_drift_between_workflow_and_makefile_fails() -> None:
    guard = _load_guard()
    makefile, workflow, table = _texts(guard)
    live = guard._live_modules(_REPO)
    drifted = makefile.replace("127.0.0.1 REPARK_PARITY_LIVE=1", "0.0.0.0 REPARK_PARITY_LIVE=1", 1)
    assert drifted != makefile
    errors = guard._errors(drifted, workflow, table, live)
    assert any("drift on env:SPARK_LOCAL_IP" in error for error in errors)
    unprofiled = makefile.replace("develop --profile ci", "develop", 1)
    assert unprofiled != makefile
    errors = guard._errors(unprofiled, workflow, table, live)
    assert any("drift on maturin-profile" in error for error in errors)
    resharded = workflow.replace("shard: [0, 1, 2, 3]", "shard: [0, 1, 2]", 1)
    assert resharded != workflow
    errors = guard._errors(makefile, resharded, table, live)
    assert any("drift on shards" in error for error in errors)
    on_pull_request = workflow.replace("  workflow_dispatch:\n", "  pull_request:\n", 1)
    assert on_pull_request != workflow
    with pytest.raises(guard.ParseError, match="pull_request"):
        guard.parse_workflow(on_pull_request)


def test_pytest_flags_are_read_after_pytest_only() -> None:
    guard = _load_guard()
    makefile, workflow, table = _texts(guard)
    flagged = workflow.replace("pytest $FILES -q", "pytest $FILES -q --durations=25", 1)
    assert flagged != workflow
    surface = guard.parse_workflow(flagged)
    assert surface.uv_run_flags == frozenset({"--locked", "--no-sync"})
    assert surface.pytest_flags == ("--durations=25", "-q")
    errors = guard._errors(makefile, flagged, table, guard._live_modules(_REPO))
    assert any("drift on pytest-flags" in error for error in errors)
    parallel = workflow.replace("pytest $FILES -q", "pytest $FILES -q -n2", 1)
    errors = guard.compare(guard.parse_makefile(makefile), guard.parse_workflow(parallel))
    assert any("narrow or parallelize" in error for error in errors)


def test_every_shard_sees_the_native_module_in_the_source_tree() -> None:
    guard = _load_guard()
    makefile, workflow, table = _texts(guard)
    assert guard.parse_workflow(workflow).native_layout == guard.SOURCE_TREE_NATIVE
    assert guard.parse_makefile(makefile).native_layout == guard.SOURCE_TREE_NATIVE
    unplaced = "\n".join(
        line for line in workflow.splitlines() if "-d python/repark/src/repark" not in line
    )
    assert unplaced != workflow
    errors = guard._errors(makefile, unplaced + "\n", table, guard._live_modules(_REPO))
    assert any("drift on native-layout" in error for error in errors)
    assert any("cannot import repark._native" in error for error in errors)


def test_the_ivy_cache_is_warmed_once_from_the_oracle_pins() -> None:
    guard = _load_guard()
    makefile, workflow, _table = _texts(guard)
    pins = (_REPO / "python" / "repark" / "tests" / "_oracle_pins.py").read_text(encoding="utf-8")
    gav = guard._oracle_gav()
    assert gav.rsplit(":", 1)[1] in pins
    assert guard._ivy_jar(gav).name == f"{gav.replace(':', '_', 1).replace(':', '-')}.jar"
    warm = "uv run --locked --no-sync python scripts/check_parity_live_dual_wire.py --warm-ivy"
    assert guard.parse_workflow(workflow).warm_ivy == warm
    assert guard.parse_makefile(makefile).warm_ivy == warm
    seeded = {
        "no warm step": workflow.replace(" --warm-ivy", " --shard 0", 1),
        "a shard may miss the cache": workflow.replace("fail-on-cache-miss: true", "", 1),
        "a shard resolves": workflow.replace("pytest $FILES -q", "pytest $FILES -q --warm-ivy", 1),
        "no save": workflow.replace("actions/cache/save@", "actions/cache/restore@", 1),
        "shards do not wait": workflow.replace("needs: [build, ivy]", "needs: build", 1),
    }
    for name, text in seeded.items():
        assert text != workflow, name
        with pytest.raises(guard.ParseError):
            guard.parse_workflow(text)
    unwarmed = makefile.replace(" --warm-ivy\n", " --version\n", 1)
    assert unwarmed != makefile
    with pytest.raises(guard.ParseError, match="Ivy warm step"):
        guard.parse_makefile(unwarmed)
    late = unwarmed.replace(
        "done; exit $$status",
        "done; uv run --locked --no-sync python scripts/check_parity_live_dual_wire.py "
        "--warm-ivy; exit $$status",
        1,
    )
    assert late != unwarmed
    with pytest.raises(guard.ParseError, match="before the shard loop"):
        guard.parse_makefile(late)


class _FakeRepositories:
    def __init__(
        self, jar: Path, payload: bytes | None, refused: tuple[str, ...], offline: str
    ) -> None:
        self.jar = jar
        self.payload = payload
        self.refused = refused
        self.offline = offline
        self.asked: list[str] = []

    def __call__(self, gav: str, root: str) -> None:
        self.asked.append(root)
        if root in self.refused:
            raise RuntimeError("unresolved dependency")
        if self.payload is not None and root != self.offline:
            self.jar.parent.mkdir(parents=True, exist_ok=True)
            self.jar.write_bytes(self.payload)


class _RecordedRuns:
    def __init__(self) -> None:
        self.calls: list[tuple[list[str], dict[str, str], bool]] = []

    def __call__(self, command: list[str], *, check: bool, env: dict[str, str]) -> None:
        self.calls.append((command, env, check))


def _warm_fixture(
    guard: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, answer: str
) -> tuple[str, Path]:
    gav = guard._oracle_gav()
    pins = {
        "ICEBERG_SPARK_RUNTIME_GAV": gav,
        "ICEBERG_SPARK_RUNTIME_JAR_SHA256": hashlib.sha256(b"the pinned jar").hexdigest(),
    }
    monkeypatch.setattr(guard, "IVY_HOME", str(tmp_path))
    monkeypatch.setattr(guard, "_oracle_pin", pins.__getitem__)
    monkeypatch.setattr(guard, "_answer", lambda root, gav: answer)
    monkeypatch.setattr(guard.time, "sleep", lambda seconds: None)
    return gav, guard._ivy_jar(gav)


def test_the_warm_step_falls_back_to_a_mirror_under_the_central_name(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    guard = _load_guard()
    assert guard.CENTRAL_ROOT_ENV == "DEFAULT_ARTIFACT_REPOSITORY"
    assert guard.ARTIFACT_ROOTS[0] == "https://repo1.maven.org/maven2/"
    assert len(set(guard.ARTIFACT_ROOTS)) == len(guard.ARTIFACT_ROOTS) >= 2
    assert all(root.startswith("https://") and root.endswith("/") for root in guard.ARTIFACT_ROOTS)
    assert guard.UNREACHABLE_ROOT not in guard.ARTIFACT_ROOTS
    pin = guard._oracle_pin("ICEBERG_SPARK_RUNTIME_JAR_SHA256")
    assert len(pin) == 64 and int(pin, 16) >= 0
    _gav, jar = _warm_fixture(guard, tmp_path, monkeypatch, "HTTP 429")
    offline = guard.UNREACHABLE_ROOT
    central_refuses = _FakeRepositories(jar, b"the pinned jar", (guard.ARTIFACT_ROOTS[0],), offline)
    assert guard._warm_ivy(central_refuses) == 0
    assert central_refuses.asked == [*guard.ARTIFACT_ROOTS[:2], offline]
    captured = capsys.readouterr()
    assert f"via {guard.ARTIFACT_ROOTS[0]} failed (HTTP 429 for the pom)" in captured.err
    assert f"via {guard.ARTIFACT_ROOTS[1]}" in captured.out
    assert "SHA-256 as pinned" in captured.out
    assert "the cache alone resolves" in captured.out
    the_cache_is_not_enough = _FakeRepositories(jar, None, (offline,), offline)
    assert guard._warm_ivy(the_cache_is_not_enough) == 1
    assert the_cache_is_not_enough.asked == [guard.ARTIFACT_ROOTS[0], offline]
    assert "the cache alone does not resolve" in capsys.readouterr().err


def test_the_warm_step_refuses_a_jar_that_is_not_the_pinned_one(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    guard = _load_guard()
    _gav, jar = _warm_fixture(guard, tmp_path, monkeypatch, "HTTP 404")
    offline = guard.UNREACHABLE_ROOT
    another_jar = _FakeRepositories(jar, b"another jar", (), offline)
    assert guard._warm_ivy(another_jar) == 1
    assert another_jar.asked == [guard.ARTIFACT_ROOTS[0]]
    assert f"the pin is {hashlib.sha256(b'the pinned jar').hexdigest()}" in capsys.readouterr().err
    jar.unlink()
    every_repository_refuses = _FakeRepositories(jar, None, guard.ARTIFACT_ROOTS, offline)
    assert guard._warm_ivy(every_repository_refuses) == 1
    assert every_repository_refuses.asked == list(guard.ARTIFACT_ROOTS) * guard.WARM_ATTEMPTS
    assert f"over {len(guard.ARTIFACT_ROOTS)} repositories" in capsys.readouterr().err
    resolves_nothing = _FakeRepositories(jar, None, (), offline)
    assert guard._warm_ivy(resolves_nothing) == 1
    assert resolves_nothing.asked == list(guard.ARTIFACT_ROOTS) * guard.WARM_ATTEMPTS
    assert "left no" in capsys.readouterr().err


def test_each_resolution_is_a_fresh_interpreter_with_the_repository_in_its_environment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    guard = _load_guard()
    runs = _RecordedRuns()
    monkeypatch.setattr(guard.subprocess, "run", runs)
    monkeypatch.setenv("KEPT_FROM_THE_CALLER", "yes")
    guard._resolve_with_spark("group:artifact:1.0", "https://example.invalid/")
    ((command, env, check),) = runs.calls
    assert command == [sys.executable, "-c", guard.RESOLVE, "group:artifact:1.0"]
    assert "spark.jars.packages" in guard.RESOLVE and "sys.argv[1]" in guard.RESOLVE
    assert env[guard.CENTRAL_ROOT_ENV] == "https://example.invalid/"
    assert env["KEPT_FROM_THE_CALLER"] == "yes"
    assert check is True
