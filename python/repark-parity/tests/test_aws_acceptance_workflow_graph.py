from __future__ import annotations

import os
import re
import subprocess
from pathlib import Path
from typing import Any

import pytest
from test_ice_read_perf_bench_workflow import _job_block, _run_script, _steps, _text
from workflow_expr import evaluate, interpolate, job_runs

LEGS = ("acceptance-dbt", "integrity-u", "integrity-x")
SPARK_JOBS = (*LEGS, "flat-matrix")
WHEEL_JOBS = ("build", "fetch-published")
NIGHTLY = {"build", *LEGS, "backstop"}
SHARED_GROUP = "aws-acceptance-aws-acceptance"
LONGEST_FIRST = ["J4b", "J5a", "J1", "J4a", "J3a", "J2", "J3b", "floatkeys", "J5b"]
CACHE = "actions/cache@55cc8345863c7cc4c66a329aec7e433d2d1c52a9"
CREDENTIALS = "aws-actions/configure-aws-credentials@"
SKIP_ON_HIT = "if: steps.wheel-cache.outputs.cache-hit != 'true'"
RELEASE = "1.5.10"
DIGEST = "0123456789abcdef" * 4
PINNED = {"published_version": RELEASE, "published_sha256": DIGEST}
SWEEP = "ORPHAN_SWEEP: ${{ vars.AWS_ACCEPTANCE_ORPHAN_SWEEP || 'report' }}"
IVY_KEY = "ivy-${{ runner.os }}-${{ hashFiles('python/repark/tests/_oracle_pins.py') }}"
STALE_GROUP = "aws-acceptance-stale-append"
STAND_IN = "stand-in-assumptions"
STAND_IN_GROUP = "aws-acceptance-stand-in-assumptions"
REPO = Path(__file__).resolve().parents[3]
PARITY = "python/repark/tests/parity"
DISPATCH_LEGS = {
    "flat-matrix": ("fm", f"{PARITY}/test_aws_acceptance_flat_matrix.py"),
    "ctas-failure": ("cf", f"{PARITY}/test_aws_acceptance_ctas_failure.py"),
    "stale-append": ("sa", f"{PARITY}/test_aws_acceptance_stale_append.py"),
}


def _jobs(text: str) -> list[str]:
    return re.findall(r"(?m)^  ([A-Za-z0-9_-]+):\s*$", text[text.index("\njobs:\n") :])


def _needs(block: str) -> list[str]:
    match = re.search(r"(?m)^    needs:\s*(.+?)\s*$", block)
    if match is None:
        return []
    return [name.strip() for name in match.group(1).strip("[]").split(",")]


def _if(block: str) -> str | None:
    match = re.search(r"(?m)^    if:\s*(.+?)\s*$", block)
    return None if match is None else match.group(1)


def _line(block: str, key: str) -> str:
    match = re.search(rf"(?m)^\s+{re.escape(key)}:\s*(.+?)\s*$", block)
    assert match is not None, key
    return match.group(1)


def _inputs(text: str) -> dict[str, dict[str, Any]]:
    dispatch = text[text.index("  workflow_dispatch:") : text.index("\npermissions:")]
    found: dict[str, dict[str, Any]] = {}
    for name, body in re.findall(r"(?ms)^      (\w+):\s*\n(.*?)(?=^      \w+:\s*$|\Z)", dispatch):
        kind = _line(body, "type")
        raw = _line(body, "default")
        options = re.findall(r'(?m)^          - "?([^"\n]*)"?\s*$', body)
        default: Any = raw == "true" if kind == "boolean" else raw.strip('"')
        found[name] = {"type": kind, "default": default, "options": options}
    return found


def _context(event: str, inputs: dict[str, Any], results: dict[str, str]) -> dict[str, Any]:
    return {
        "github": {"event_name": event, "ref": "refs/heads/main", "workflow": "aws-acceptance"},
        "inputs": inputs,
        "needs": {name: {"result": result} for name, result in results.items()},
        "runner": {"os": "Linux", "arch": "X64"},
        "vars": {},
    }


def _values(event: str, overrides: dict[str, Any]) -> dict[str, Any]:
    if event == "schedule":
        return {}
    inputs = _inputs(_text())
    for name, value in overrides.items():
        spec = inputs[name]
        assert not spec["options"] or value in spec["options"], (name, value)
    return {name: spec["default"] for name, spec in inputs.items()} | overrides


def _simulate(
    event: str,
    overrides: dict[str, Any] | None = None,
    failing: frozenset[str] = frozenset(),
    cancelled: bool = False,
) -> dict[str, str]:
    text = _text()
    values = _values(event, overrides or {})
    results: dict[str, str] = {}
    for job in _jobs(text):
        block = _job_block(text, job)
        needs = {name: results[name] for name in _needs(block)}
        status = {
            "success": not cancelled and all(r == "success" for r in needs.values()),
            "failure": any(r == "failure" for r in needs.values()),
            "cancelled": cancelled,
        }
        runs = job_runs(_if(block), _context(event, values, needs), status)
        results[job] = ("failure" if job in failing else "success") if runs else "skipped"
    return results


def _group(event: str, overrides: dict[str, Any] | None = None) -> str:
    text = _text()
    expression = re.search(r"(?m)^concurrency:\s*\n  group:\s*(.+?)\s*$", text)
    assert expression is not None
    return evaluate(expression.group(1), _context(event, _values(event, overrides or {}), {}))


def _ran(results: dict[str, str]) -> set[str]:
    return {job for job, result in results.items() if result != "skipped"}


def _artifact(block: str, action: str) -> list[tuple[str, str]]:
    found = []
    for step in _steps(block):
        if f"uses: actions/{action}@" in step:
            found.append((_line(step, "name"), _line(step, "path").rstrip("/")))
    return found


SCENARIOS: list[tuple[str, dict[str, Any], set[str], str, str | None]] = [
    ("schedule", {}, NIGHTLY, SHARED_GROUP, "build"),
    ("workflow_dispatch", {}, NIGHTLY, SHARED_GROUP, "build"),
    ("workflow_dispatch", {"catalog": "s3tables"}, NIGHTLY, SHARED_GROUP, "build"),
    (
        "workflow_dispatch",
        PINNED,
        {"fetch-published", *LEGS, "backstop"},
        SHARED_GROUP,
        "fetch-published",
    ),
    (
        "workflow_dispatch",
        {**PINNED, "catalog": "s3tables"},
        {"fetch-published", *LEGS, "backstop"},
        SHARED_GROUP,
        "fetch-published",
    ),
    (
        "workflow_dispatch",
        {"leg": "ice-read-perf-bench"},
        {"ice-read-perf-bench"},
        SHARED_GROUP,
        None,
    ),
    (
        "workflow_dispatch",
        {"leg": "ice-read-perf-bench", "catalog": "s3tables", **PINNED},
        {"ice-read-perf-bench"},
        SHARED_GROUP,
        None,
    ),
    *[
        (
            "workflow_dispatch",
            {
                "leg": leg,
                "catalog": catalog,
                "group": group,
                **PINNED,
                "published_version": version,
            },
            {"fetch-published" if version else "build", "flat-matrix", "flat-matrix-cleanup"},
            f"aws-acceptance-{leg}-{catalog}",
            "fetch-published" if version else "build",
        )
        for leg in ("flat-matrix", "ctas-failure")
        for catalog in ("glue", "s3tables")
        for version, group in (("", "all"), (RELEASE, "pilot"))
    ],
    *[
        (
            "workflow_dispatch",
            {"leg": "stale-append", "catalog": catalog, **PINNED, "published_version": version},
            {"fetch-published" if version else "build", "flat-matrix", "flat-matrix-cleanup"},
            STALE_GROUP,
            "fetch-published" if version else "build",
        )
        for catalog in ("glue", "s3tables")
        for version in ("", RELEASE)
    ],
    *[
        (
            "workflow_dispatch",
            {"leg": STAND_IN, "catalog": catalog, **PINNED, "published_version": version},
            {"fetch-published" if version else "build", STAND_IN},
            STAND_IN_GROUP,
            "fetch-published" if version else "build",
        )
        for catalog in ("glue", "s3tables")
        for version in ("", RELEASE)
    ],
]


@pytest.mark.parametrize(
    ("event", "overrides", "jobs", "group", "uploader"),
    SCENARIOS,
    ids=[f"{event}-{sorted(over.items())}" for event, over, *_ in SCENARIOS],
)
def test_each_trigger_runs_its_jobs_in_its_group_on_one_wheel(
    event: str, overrides: dict[str, Any], jobs: set[str], group: str, uploader: str | None
) -> None:
    text = _text()
    results = _simulate(event, overrides)
    assert _ran(results) == jobs, results
    assert _group(event, overrides) == group
    uploads = {
        job: _artifact(_job_block(text, job), "upload-artifact")
        for job in WHEEL_JOBS
        if job in _ran(results)
    }
    assert list(uploads) == ([uploader] if uploader else [])
    for job in _ran(results) - set(WHEEL_JOBS):
        for download in _artifact(_job_block(text, job), "download-artifact"):
            assert uploads[uploader or ""] == [download], (job, download)


def test_every_leg_that_runs_downloads_the_wheel_and_no_build_runs_twice() -> None:
    text = _text()
    for job in (*LEGS, "flat-matrix", STAND_IN):
        assert _artifact(_job_block(text, job), "download-artifact") == [
            ("acceptance-wheel", "wheel")
        ]
        assert _needs(_job_block(text, job)) == list(WHEEL_JOBS), job
    for job in WHEEL_JOBS:
        assert _artifact(_job_block(text, job), "upload-artifact") == [
            ("acceptance-wheel", "wheel")
        ]
    assert "flat-matrix-build" not in _jobs(text)
    assert text.count("maturin@1.14.1 build") == 1


@pytest.mark.parametrize(
    ("event", "overrides", "failing", "cancelled", "ran"),
    [
        ("schedule", {}, frozenset({"build"}), False, {"build", "backstop"}),
        (
            "workflow_dispatch",
            {"published_version": RELEASE},
            frozenset({"fetch-published"}),
            False,
            {"fetch-published", "backstop"},
        ),
        (
            "workflow_dispatch",
            {"leg": "flat-matrix", "group": "all"},
            frozenset({"build"}),
            False,
            {"build", "flat-matrix-cleanup"},
        ),
        ("workflow_dispatch", {"leg": "ctas-failure"}, frozenset(), True, {"flat-matrix-cleanup"}),
        (
            "workflow_dispatch",
            {"leg": "stale-append"},
            frozenset({"build"}),
            False,
            {"build", "flat-matrix-cleanup"},
        ),
        ("workflow_dispatch", {"leg": "stale-append"}, frozenset(), True, {"flat-matrix-cleanup"}),
        ("workflow_dispatch", {"leg": STAND_IN}, frozenset({"build"}), False, {"build"}),
        (
            "workflow_dispatch",
            {"leg": STAND_IN, "published_version": RELEASE},
            frozenset({"fetch-published"}),
            False,
            {"fetch-published"},
        ),
        ("workflow_dispatch", {"leg": STAND_IN}, frozenset(), True, set()),
        ("schedule", {}, frozenset(), True, {"backstop"}),
    ],
)
def test_a_failed_or_cancelled_wheel_job_starts_no_leg_and_cleanup_still_runs(
    event: str,
    overrides: dict[str, Any],
    failing: frozenset[str],
    cancelled: bool,
    ran: set[str],
) -> None:
    assert _ran(_simulate(event, overrides, failing, cancelled)) == ran


@pytest.mark.parametrize("parallel", ["1", "2", "3", "6", "9"])
def test_the_full_matrix_runs_its_shards_longest_first_at_the_chosen_parallelism(
    parallel: str,
) -> None:
    block = _job_block(_text(), "flat-matrix")
    for leg, group, shards in (
        ("flat-matrix", "all", LONGEST_FIRST),
        ("flat-matrix", "J3b", ["J3b"]),
        ("ctas-failure", "pilot", ["pilot"]),
        ("stale-append", "all", ["all"]),
    ):
        overrides = {"leg": leg, "group": group, "parallel": parallel}
        context = _context("workflow_dispatch", _values("workflow_dispatch", overrides), {})
        assert evaluate(_line(block, "group"), context) == shards
        assert evaluate(_line(block, "max-parallel"), context) == int(parallel)
    assert sorted(LONGEST_FIRST) == sorted(
        ["floatkeys", "J1", "J2", "J3a", "J3b", "J4a", "J4b", "J5a", "J5b"]
    )


def test_the_dispatch_offers_parallel_up_to_nine_and_a_published_version() -> None:
    inputs = _inputs(_text())
    assert inputs["parallel"]["options"] == ["1", "2", "3", "6", "9"]
    assert inputs["parallel"]["default"] == "1"
    for name in ("published_version", "published_sha256"):
        assert inputs[name]["type"] == "string" and inputs[name]["default"] == "", name
    assert "cancel-in-progress: false" in _text()


@pytest.mark.parametrize("job", WHEEL_JOBS)
def test_no_credential_or_environment_reaches_a_wheel_job(job: str) -> None:
    block = _job_block(_text(), job)
    for marker in ("environment:", "id-token", "secrets.", "vars.", CREDENTIALS, "aws "):
        assert marker not in block, (job, marker)
    permissions = re.search(r"(?m)^    permissions:[ ]*\n((?:      [^\n]*\n)+)", block)
    assert permissions is not None
    assert permissions.group(1).split() == ["contents:", "read"]
    assert "if: github.ref != 'refs/heads/main'" in _steps(block)[0]
    assert _line(block, "runs-on") == "ubuntu-24.04"


def test_the_published_wheel_job_checks_the_version_before_it_uploads() -> None:
    block = _job_block(_text(), "fetch-published")
    (fetch,) = [step for step in _steps(block) if "aws_acceptance_published_wheel.py" in step]
    assert "PUBLISHED_VERSION: ${{ inputs.published_version }}" in fetch
    assert "PUBLISHED_SHA256: ${{ inputs.published_sha256 }}" in fetch
    script = _run_script(fetch) or ""
    assert "${{" not in script
    assert script.splitlines() == [
        'python3 scripts/aws_acceptance_published_wheel.py "${PUBLISHED_VERSION}"'
        ' --sha256 "${PUBLISHED_SHA256}" --dest wheel',
        "cp uv.lock wheel/uv.lock",
    ]
    assert "maturin" not in block and "rust" not in block


def test_the_wheel_cache_keys_on_profile_flags_manifests_toolchain_and_sources() -> None:
    block = _job_block(_text(), "build")
    steps = _steps(block)
    (cache,) = [step for step in steps if f"uses: {CACHE}" in step]
    key = _line(cache, "key")
    assert key.startswith("aws-wheel-v1-${{ runner.os }}-${{ runner.arch }}-release-")
    for path in (
        ".github/workflows/aws-acceptance.yml",
        "Cargo.toml",
        "Cargo.lock",
        "rust-toolchain.toml",
        ".cargo/config.toml",
        "crates/**",
        "vendor/iceberg-rust/**",
        "python/repark/pyproject.toml",
        "python/repark/src/**",
    ):
        assert f"'{path}'" in key, path
    assert _line(cache, "path") == "wheel/"
    assert "id: wheel-cache" in cache
    gated = [step for step in steps if SKIP_ON_HIT in step]
    assert [re.split(r"[@\n]", step)[0] for step in gated] == [
        "uses: actions/setup-python",
        "uses: dtolnay/rust-toolchain",
        "uses: Swatinem/rust-cache",
        "uses: astral-sh/setup-uv",
        "name: build the release wheel",
    ]
    assert steps.index(cache) < steps.index(gated[0])
    build = _run_script(gated[-1]) or ""
    assert build == "(cd python/repark && uvx maturin@1.14.1 build --release --out ../../wheel)"
    for step in steps:
        if "cp uv.lock wheel/uv.lock" in step or "upload-artifact@" in step:
            assert "if:" not in step, step
    rust_cache = gated[2]
    for setting in (
        'prefix-key: "v1-df54-r196-aws-release"',
        'shared-key: "aws-release"',
        "add-rust-environment-hash-key: false",
        "cache-workspace-crates: false",
        "save-if: ${{ github.ref == 'refs/heads/main' }}",
    ):
        assert setting in rust_cache, setting
    assert "uv sync" not in block


def test_the_workflow_never_builds_the_ci_profile_or_runs_pytest_in_parallel() -> None:
    text = _text()
    assert "--profile ci" not in text
    assert not re.search(r"pytest[^\n]*\s(?:-n|--numprocesses)\b", text)
    assert "xdist" not in text


@pytest.mark.parametrize("job", SPARK_JOBS)
def test_every_spark_job_restores_the_ivy_cache_before_its_first_credential(job: str) -> None:
    block = _job_block(_text(), job)
    steps = _steps(block)
    caches = [step for step in steps if "uses: actions/cache@" in step]
    assert len(caches) == 1, job
    (ivy,) = caches
    assert f"uses: {CACHE}" in ivy
    assert _line(ivy, "path") == "~/.ivy2.5.2"
    assert _line(ivy, "key") == IVY_KEY
    first_mint = next(index for index, step in enumerate(steps) if CREDENTIALS in step)
    assert steps.index(ivy) < first_mint
    java = next(index for index, step in enumerate(steps) if "actions/setup-java@" in step)
    assert java < steps.index(ivy)


@pytest.mark.parametrize(
    "job", ["flat-matrix-cleanup", "backstop", "ice-read-perf-bench", STAND_IN]
)
def test_a_job_that_starts_no_spark_restores_no_ivy_cache(job: str) -> None:
    assert ".ivy2" not in _job_block(_text(), job)


def test_the_bench_keeps_its_own_release_cache_family() -> None:
    block = _job_block(_text(), "ice-read-perf-bench")
    (rust_cache,) = [step for step in _steps(block) if "Swatinem/rust-cache@" in step]
    for setting in (
        'prefix-key: "v1-df54-r196-bench"',
        'shared-key: "bench"',
        "add-rust-environment-hash-key: false",
    ):
        assert setting in rust_cache, setting


def test_the_expression_reader_follows_the_github_rules() -> None:
    context: dict[str, Any] = {"inputs": {"leg": "Flat-Matrix", "empty": ""}, "github": {}}
    assert evaluate("inputs.leg == 'flat-matrix'", context) is True
    assert evaluate("inputs.missing == ''", context) is True
    assert evaluate("inputs.missing == 'acceptance'", context) is False
    assert evaluate("inputs.empty || 'x'", context) == "x"
    assert evaluate("inputs.leg && 'y'", context) == "y"
    assert evaluate("!inputs.missing && format('a-{0}-{1}', 1, true)", context) == "a-1-true"
    assert evaluate("""fromJSON('["a"]')""", context) == ["a"]
    status = {"success": False, "failure": False, "cancelled": False}
    assert job_runs("inputs.leg != ''", context, status) is False
    assert job_runs("${{ always() && inputs.leg != '' }}", context, status) is True


def test_a_version_without_its_hash_still_runs_the_fetch_job_that_refuses_it() -> None:
    results = _simulate("workflow_dispatch", {"published_version": RELEASE})
    assert _ran(results) == {"fetch-published", *LEGS, "backstop"}
    failed = _simulate(
        "workflow_dispatch", {"published_version": RELEASE}, frozenset({"fetch-published"})
    )
    assert _ran(failed) == {"fetch-published", "backstop"}


@pytest.mark.parametrize(
    ("variable", "mode"), [(None, "report"), ("", "report"), ("delete", "delete")]
)
def test_the_backstop_takes_the_sweep_mode_from_the_owner_variable_only(
    variable: str | None, mode: str
) -> None:
    text = _text()
    block = _job_block(text, "backstop")
    (step,) = [s for s in _steps(block) if "aws_acceptance_cleanup.py" in s]
    assert SWEEP in step
    expression = SWEEP.split(": ", 1)[1]
    context = _context("schedule", {}, {})
    context["vars"] = {} if variable is None else {"AWS_ACCEPTANCE_ORPHAN_SWEEP": variable}
    assert evaluate(expression, context) == mode
    script = _run_script(step) or ""
    assert script.endswith('--older-than-hours 24 --execute --orphans "${ORPHAN_SWEEP}"')
    assert text.count("--orphans") == 1 and text.count('"${ORPHAN_SWEEP}"') == 1
    assert text.count("ORPHAN_SWEEP:") == 1 and text.count("vars.AWS_ACCEPTANCE_ORPHAN_SWEEP") == 1
    assert (
        "--orphan-limit" not in text and "AWS_ACCEPTANCE_ORPHAN_SWEEP" not in text.split("jobs:")[0]
    )


@pytest.mark.parametrize("leg", sorted(DISPATCH_LEGS))
def test_each_dispatch_leg_runs_its_own_module_under_its_own_run_prefix(
    leg: str, tmp_path: Path
) -> None:
    letter, module = DISPATCH_LEGS[leg]
    text = _text()
    block = _job_block(text, "flat-matrix")
    context = _context("workflow_dispatch", _values("workflow_dispatch", {"leg": leg}), {})
    context["github"] |= {"run_id": "77", "run_attempt": "1"}
    assert evaluate(_line(block, "REPARK_ACCEPT_LEG"), context) == letter
    (cleanup,) = [
        step
        for step in _steps(_job_block(text, "flat-matrix-cleanup"))
        if "aws_acceptance_cleanup.py" in step
    ]
    assert interpolate(_line(cleanup, "RUN_PREFIX"), context) == f"testing_r77a1_{letter}_"
    (run,) = [step for step in _steps(block) if "--basetemp=" in step]
    script = _run_script(run) or ""
    stub = 'uv() { printf "%s\\n" "$@"; }'
    shell = subprocess.run(
        ["bash", "-c", f"{stub}\n{script}"],
        env={"PATH": os.environ["PATH"], "LEG": leg, "RUNNER_TEMP": str(tmp_path)},
        capture_output=True,
        text=True,
        check=True,
    )
    assert module in shell.stdout.splitlines(), shell.stdout
    assert (REPO / module).is_file()


def test_the_stale_append_summary_runs_only_on_its_leg_and_after_a_failed_step() -> None:
    steps = _steps(_job_block(_text(), "flat-matrix"))
    (summary,) = [step for step in steps if step.startswith("name: stale-append summary table")]
    (upload,) = [step for step in steps if "uses: actions/upload-artifact@" in step]
    assert steps.index(summary) < steps.index(upload)
    failed = {"success": False, "failure": True, "cancelled": False}
    for leg in DISPATCH_LEGS:
        context = _context("workflow_dispatch", _values("workflow_dispatch", {"leg": leg}), {})
        assert job_runs(_line(summary, "if"), context, failed) is (leg == "stale-append"), leg
    script = _run_script(summary) or ""
    assert "${{" not in script
    assert 'summary="${RUNNER_TEMP}/flat-matrix/stale_append.md"' in script
    source = (REPO / DISPATCH_LEGS["stale-append"][1]).read_text(encoding="utf-8")
    assert 'SUMMARY_NAME = "stale_append.md"' in source
    assert 'RECORDS_NAME = "stale_append.jsonl"' in source
    assert _line(upload, "path") == "${{ runner.temp }}/flat-matrix/*.jsonl"
    assert _line(upload, "if") == "${{ always() }}"


def test_the_stand_in_leg_runs_its_module_under_its_own_prefix_and_cleans_up_always() -> None:
    text = _text()
    block = _job_block(text, STAND_IN)
    context = _context("workflow_dispatch", _values("workflow_dispatch", {"leg": STAND_IN}), {})
    context["github"] |= {"run_id": "77", "run_attempt": "1"}
    assert _line(block, "REPARK_ACCEPT_LEG") == "si"
    assert re.search(r"(?m)^    environment: aws-acceptance\s*$", block)
    assert _needs(block) == list(WHEEL_JOBS)
    steps = _steps(block)
    assert "if: github.ref != 'refs/heads/main'" in steps[0]
    module = f"{PARITY}/test_aws_acceptance_stand_in_assumptions.py"
    (run,) = [step for step in steps if "--basetemp=" in step]
    assert module in (_run_script(run) or "") and (REPO / module).is_file()
    assert 'REPARK_AWS_ACCEPTANCE: "1"' in run
    (cleanup,) = [step for step in steps if "aws_acceptance_cleanup.py" in step]
    assert interpolate(_line(cleanup, "RUN_PREFIX"), context) == "testing_r77a1_si_"
    assert _line(cleanup, "if") == "${{ always() && github.ref == 'refs/heads/main' }}"
    assert steps.index(run) < steps.index(cleanup)
    mints = [step for step in steps if CREDENTIALS in step]
    assert len(mints) == 2 and steps.index(mints[0]) < steps.index(run)
    assert steps.index(run) < steps.index(mints[1]) < steps.index(cleanup)
    assert _line(mints[1], "if") == "${{ always() && github.ref == 'refs/heads/main' }}"
    assert "id-token: write" in block and "persist-credentials: false" in block
    assert "continue-on-error" not in block and "java" not in block


def test_the_stand_in_leg_writes_its_table_and_uploads_its_records_after_any_step() -> None:
    steps = _steps(_job_block(_text(), STAND_IN))
    (summary,) = [step for step in steps if step.startswith("name: stand-in assumption summary")]
    (upload,) = [step for step in steps if "uses: actions/upload-artifact@" in step]
    assert _line(summary, "if") == "${{ always() }}" and _line(upload, "if") == "${{ always() }}"
    script = _run_script(summary) or ""
    assert "${{" not in script
    assert 'summary="${RUNNER_TEMP}/stand-in-assumptions/stand_in_assumptions.md"' in script
    assert _line(upload, "path") == "${{ runner.temp }}/stand-in-assumptions/*.jsonl"
    source = (REPO / PARITY / "test_aws_acceptance_stand_in_assumptions.py").read_text("utf-8")
    assert 'SUMMARY_NAME = "stand_in_assumptions.md"' in source
    assert 'RECORDS_NAME = "stand_in_assumptions.jsonl"' in source
