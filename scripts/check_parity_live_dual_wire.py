#!/usr/bin/env python3
"""Fail loud when `make parity-live` and parity-live.yml drift.

Compares the two surfaces to EACH OTHER — never to a third hand-maintained flag list.
Fail-closed: a parse miss on either side is a failure, not a skip.

Scope: the one Makefile ``parity-live`` target ↔ ``.github/workflows/parity-live.yml`` pair.
Additional dual-wired pairs are deliberately out of scope — no multi-pair framework.

SSOT is the comparison itself. Prose (AGENTS.md / Makefile comments) points here.
"""

from __future__ import annotations

import hashlib
import http.client
import importlib.util
import os
import re
import subprocess
import sys
import time
import urllib.parse
from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
MAKEFILE = REPO_ROOT / "Makefile"
WORKFLOW = REPO_ROOT / ".github" / "workflows" / "parity-live.yml"
SHARD_TABLE = REPO_ROOT / "scripts" / "parity_live_shards.tsv"
FACADE_TESTS = Path("python") / "repark" / "tests"
SELECTOR_SCRIPT = "scripts/check_parity_live_dual_wire.py"
ORACLE_PINS = FACADE_TESTS / "_oracle_pins.py"
IVY_HOME = "~/.ivy2.5.2"
IVY_KEY_INPUT = "hashFiles('python/repark/tests/_oracle_pins.py')"
SOURCE_TREE_NATIVE = "native module in python/repark/src/repark"
WARM_ATTEMPTS = 3
CENTRAL_ROOT_ENV = "DEFAULT_ARTIFACT_REPOSITORY"
ARTIFACT_ROOTS = (
    "https://repo1.maven.org/maven2/",
    "https://maven-central.storage-download.googleapis.com/maven2/",
    "https://repository.apache.org/content/repositories/releases/",
)
UNREACHABLE_ROOT = "https://127.0.0.1:1/"
RESOLVE = (
    "import sys; from pyspark.sql import SparkSession; "
    "SparkSession.builder.master('local[1]').config('spark.jars.packages', sys.argv[1])"
    ".config('spark.ui.enabled', 'false').getOrCreate().stop()"
)

# Floor: both sides must carry these known-critical tokens (fail-closed against coordinated
# drop); the comparison itself is still pairwise, not a substitute for it.
REQUIRED_SYNC_EXTRAS = frozenset({"record", "numpy", "pandas", "polars", "ml-ext"})
REQUIRED_SYNC_FLAGS = frozenset({"--locked", "--no-install-package"})
REQUIRED_UV_RUN_FLAGS = frozenset({"--locked", "--no-sync"})
REQUIRED_ENV = frozenset({"REPARK_PARITY_LIVE", "SPARK_LOCAL_IP"})
REQUIRED_MATURIN_PROFILE = "ci"
NARROWING_PYTEST_FLAGS = frozenset(
    {
        "-k",
        "-m",
        "-n",
        "-x",
        "--deselect",
        "--dist",
        "--exitfirst",
        "--ignore",
        "--ignore-glob",
        "--last-failed",
        "--lf",
        "--maxfail",
        "--numprocesses",
        "--stepwise",
        "--sw",
    }
)
SHARD_TABLE_HEADER = ("shard", "module", "seconds", "group")
ShardRow = tuple[str, str, float, str]
LIVE_MARKERS = re.compile(
    r"REPARK_PARITY_LIVE"
    r"|\bspark_engine\b"
    r"|\b(?:lp|_live_parity)\.(?:LIVE|live_enabled|LIVE_SKIP_REASON|build_\w*spark\w*)\b"
    r"|^from\s+\w+\s+import\s+(?:\([^)]*|[^\n]*)\b(?:_?LIVE|live_enabled|build_\w*spark\w*)\b"
    r"|importorskip\(\s*[\"'](?:pyspark|duckdb)\b"
    r"|^[ \t]*(?:from|import)\s+(?:pyspark|duckdb)\b",
    re.MULTILINE,
)


@dataclass(frozen=True)
class Surface:
    """Normalized load-bearing command surface for one side of the dual-wire pair."""

    side: str
    sync_flags: frozenset[str]
    sync_extras: frozenset[str]
    no_install_package: str
    maturin_version: str
    maturin_profile: str
    uv_run_flags: frozenset[str]
    pytest_flags: tuple[str, ...]
    pytest_args: tuple[str, ...]
    selector: str
    shards: tuple[str, ...]
    env: dict[str, str]
    native_layout: str
    warm_ivy: str


class ParseError(Exception):
    """A required token could not be extracted — fail closed, never skip."""


def _require(condition: bool, message: str) -> None:
    if not condition:
        raise ParseError(message)


def _unique_match(pattern: str, text: str, flags: int = 0) -> re.Match[str] | None:
    """Return the sole match of ``pattern`` in ``text``; None if zero; raise ParseError if >1."""
    matches = list(re.finditer(pattern, text, flags))
    if len(matches) > 1:
        raise ParseError(
            f"ambiguous load-bearing token (expected exactly one match for {pattern!r}; "
            f"found {len(matches)}) — a decoy or duplicate step would greenwash; fail-closed"
        )
    return matches[0] if matches else None


def _strip_shell_trailing_comment(line: str) -> str:
    """Drop trailing ``# …`` comments that shell would ignore (not mid-string-aware)."""
    if "#" not in line:
        return line
    # Only treat `#` as comment when preceded by whitespace or start (simple shell form).
    return re.sub(r"(^|\s)#.*$", r"\1", line).rstrip()


def _is_shell_decoy(line: str) -> bool:
    return re.search(r"(?:^|&&|;)\s*(?:echo|printf|:|true|false)\b", line) is not None


def _join_logical_lines(physical: list[str]) -> str:
    logical: list[str] = []
    pending: list[str] = []
    for line in physical:
        pending.append(line.removesuffix("\\").strip())
        if not line.endswith("\\"):
            logical.append(re.sub(r"\s+", " ", " ".join(pending)).strip())
            pending = []
    if pending:
        logical.append(re.sub(r"\s+", " ", " ".join(pending)).strip())
    return "\n".join(line for line in logical if line)


def _shell_word(token: str) -> str:
    word = token.strip("\"'").replace("$$", "$")
    return re.sub(r"\$\{(\w+)\}", r"$\1", word)


def _makefile_maturin_global_pin(makefile_text: str) -> str:
    """Exactly one ``MATURIN := uvx maturin@X.Y.Z`` — Make's last assignment would otherwise
    diverge from a first-match pin.
    """
    match = _unique_match(r"(?m)^MATURIN\s*:=\s*uvx\s+maturin@([0-9.]+)\s*$", makefile_text)
    _require(match is not None, "Makefile: MATURIN := uvx maturin@X.Y.Z pin not found")
    assert match is not None
    return match.group(1)


def _makefile_parity_live_recipe(makefile_text: str) -> str:
    """Extract the recipe body of the unique single-colon ``parity-live:`` target.

    Exactly one ``parity-live:`` rule (not ``parity-live::``) — multi-fire ``::`` recipes and
    redefinitions are fail-closed so the checker cannot greenwash a stripped executable body
    against a decoy twin.
    """
    if re.search(r"(?m)^parity-live::", makefile_text):
        raise ParseError(
            "Makefile: parity-live:: double-colon rules are refuse-loud "
            "(Make runs every :: recipe; the checker would only see one body)"
        )
    matches = list(
        re.finditer(
            r"(?m)^parity-live:[^\n]*\n((?:[ \t]+[^\n]*\n|[\t][^\n]*\n|\n)*)",
            makefile_text,
        )
    )
    _require(bool(matches), "Makefile: parity-live target recipe not found")
    if len(matches) > 1:
        raise ParseError(
            f"Makefile: expected exactly one parity-live: recipe, found {len(matches)} "
            "(redefinitions greenwash; fail-closed)"
        )
    match = matches[0]
    body = match.group(1)
    _require(body.strip() != "", "Makefile: parity-live recipe is empty")
    lines: list[str] = []
    for raw in body.splitlines():
        stripped = raw.lstrip("\t ").rstrip()
        if not stripped or stripped.startswith("@#") or stripped.startswith("#"):
            continue
        if stripped.startswith("@"):
            stripped = stripped[1:]
        stripped = _strip_shell_trailing_comment(stripped)
        if not stripped:
            continue
        # Shell no-ops / documentation decoys must not supply load-bearing tokens.
        # Drop any line that *contains* a leading decoy head after `;` split, and pure heads.
        if _is_shell_decoy(stripped):
            continue
        lines.append(stripped)
    return _join_logical_lines(lines)


def parse_makefile(makefile_text: str) -> Surface:
    global_pin = _makefile_maturin_global_pin(makefile_text)
    shards = _makefile_shards(makefile_text)
    recipe = _makefile_parity_live_recipe(makefile_text)
    maturin_version, maturin_profile = _makefile_maturin(recipe, global_pin)

    # Unique `uv sync` (exactly one).
    sync_match = _unique_match(r"\buv\s+sync\b([^;&|\n]+)", recipe)
    _require(sync_match is not None, "Makefile parity-live: `uv sync` invocation not found")
    assert sync_match is not None
    sync_flags, sync_extras, no_install = _sync_tokens(sync_match.group(1), "Makefile parity-live")

    run_match = _uv_run_pytest(recipe, "Makefile parity-live")
    run_prefix = run_match.group(1)
    uv_run_flags = frozenset(re.findall(r"--[a-z0-9-]+", run_match.group(2)))
    pytest_flags, pytest_args = _pytest_tokens(run_match.group(3))

    files_var, selector, shard_var = _shard_selector(recipe, "Makefile parity-live")
    warm_ivy = _warm_invocation(recipe, "Makefile parity-live")
    _require(
        recipe.index("--warm-ivy") < recipe.index("$(PARITY_LIVE_SHARDS)"),
        "Makefile parity-live: the Ivy warm step must run before the shard loop",
    )
    loop = _unique_match(r"\bfor\s+(\w+)\s+in\s+\$\(PARITY_LIVE_SHARDS\)", recipe)
    _require(
        loop is not None and loop.group(1) == shard_var,
        "Makefile parity-live: the shard selector must take the loop variable of "
        "`for <var> in $(PARITY_LIVE_SHARDS)`",
    )
    _require(
        pytest_args == (f"${files_var}",),
        f"Makefile parity-live: pytest must take exactly ${files_var}, got {pytest_args!r}",
    )

    # Env pins MUST sit on the same invocation as `uv run … pytest` (Make is not .ONESHELL).
    env: dict[str, str] = {}
    for key in REQUIRED_ENV:
        env_match = re.search(rf"\b{key}=(\S+)", run_prefix)
        _require(
            env_match is not None,
            f"Makefile parity-live: env pin {key}=… must prefix the uv-run-pytest invocation "
            "(a pin on a different recipe line does not arm the live tier under Make)",
        )
        assert env_match is not None
        env[key] = env_match.group(1).strip("\"'")

    return Surface(
        side="Makefile parity-live",
        sync_flags=sync_flags,
        sync_extras=sync_extras,
        no_install_package=no_install,
        maturin_version=maturin_version,
        maturin_profile=maturin_profile,
        uv_run_flags=uv_run_flags,
        pytest_flags=pytest_flags,
        pytest_args=pytest_args,
        selector=selector,
        shards=shards,
        env=env,
        native_layout=SOURCE_TREE_NATIVE,
        warm_ivy=warm_ivy,
    )


@dataclass(frozen=True)
class _WorkflowStep:
    """One GHA step, in document order, with optional env map and run body text."""

    start: int
    env: dict[str, str]
    run_body: str
    uses: str
    inputs: dict[str, str]


def _yaml_mapping(chunk: str, key: str) -> dict[str, str]:
    block = re.search(
        rf"(?m)^[ \t]+{key}:\s*\n((?:[ \t]+[A-Za-z_][A-Za-z0-9_-]*:[^\n]*\n)+)", chunk
    )
    mapping: dict[str, str] = {}
    if block is not None:
        for line in block.group(1).splitlines():
            pair = re.match(r"^\s*([A-Za-z_][A-Za-z0-9_-]*)\s*:\s*(.*?)\s*$", line)
            if pair is not None:
                value = pair.group(2)
                quoted = len(value) > 1 and value[0] == value[-1] and value[0] in "\"'"
                mapping[pair.group(1)] = value[1:-1] if quoted else value
    return mapping


def _parse_workflow_steps(workflow_text: str) -> list[_WorkflowStep]:
    """Parse top-level job steps roughly enough to get env + run in document order.

    Fail-closed: if we cannot find any run bodies, callers raise ParseError.
    """
    steps: list[_WorkflowStep] = []
    # Split on step starts: lines like `      - name:` or `      - uses:` at the steps indent.
    step_starts = list(re.finditer(r"(?m)^([ \t]+)-\s+[A-Za-z][A-Za-z0-9_-]*:", workflow_text))
    for index, start_match in enumerate(step_starts):
        start = start_match.start()
        end = step_starts[index + 1].start() if index + 1 < len(step_starts) else len(workflow_text)
        chunk = workflow_text[start:end]
        uses = re.search(r"(?m)^[ \t]+(?:-[ \t]+)?uses:[ \t]*(\S+)", chunk)

        multi = re.search(r"(?m)^([ \t]+)run:\s*\|\s*\n((?:\1[ \t]+.*\n)+)", chunk)
        kept_lines: list[str] = []
        if multi is not None:
            for line in multi.group(2).splitlines():
                stripped = line.strip()
                if stripped.startswith("#"):
                    continue
                stripped = _strip_shell_trailing_comment(stripped)
                if not stripped or _is_shell_decoy(stripped):
                    continue
                kept_lines.append(stripped)
        else:
            single = re.search(r"(?m)^[ \t]+run:\s+([^|\n][^\n]*)$", chunk)
            if single is not None:
                stripped = _strip_shell_trailing_comment(single.group(1).strip())
                if stripped and not _is_shell_decoy(stripped):
                    kept_lines.append(stripped)
        steps.append(
            _WorkflowStep(
                start=start,
                env=_yaml_mapping(chunk, "env"),
                run_body=_join_logical_lines(kept_lines),
                uses=uses.group(1) if uses is not None else "",
                inputs=_yaml_mapping(chunk, "with"),
            )
        )
    return steps


def _workflow_maturin(steps: list[_WorkflowStep]) -> tuple[str, str]:
    builds = [step for step in steps if step.uses.startswith("PyO3/maturin-action@")]
    _require(
        len(builds) == 1,
        f"parity-live.yml: expected exactly one PyO3/maturin-action step, found {len(builds)}",
    )
    inputs = builds[0].inputs
    version = inputs.get("maturin-version", "").removeprefix("v")
    _require(
        re.fullmatch(r"[0-9]+(?:\.[0-9]+)+", version) is not None,
        "parity-live.yml: maturin-action `maturin-version: vX.Y.Z` pin not found",
    )
    _require(
        inputs.get("command") == "build",
        "parity-live.yml: the maturin-action step must run `command: build`",
    )
    profile = re.search(r"--profile\s+(\S+)", inputs.get("args", ""))
    return version, profile.group(1) if profile else ""


def parse_workflow(workflow_text: str) -> Surface:
    _require(
        re.search(r"\bpull_request", workflow_text) is None,
        "parity-live.yml: a pull_request trigger would run the live tier on unmerged code",
    )
    jobs = _workflow_jobs(workflow_text)
    steps = _parse_workflow_steps(jobs["live"])
    bodies_in_order = [step.run_body for step in steps if step.run_body]
    _require(bool(bodies_in_order), "parity-live.yml: no `run:` step bodies found")
    run_bodies = "\n".join(bodies_in_order)
    maturin_version, maturin_profile = _workflow_maturin(_parse_workflow_steps(jobs["build"]))
    warm_ivy = _workflow_ivy(jobs, steps, run_bodies)
    native = _unique_match(
        r"\bunzip\s+-o\s+-j\s+python/repark/dist/\S*\.whl\s+'repark/_native\*'\s+"
        r"-d\s+python/repark/src/repark\b",
        run_bodies,
    )

    sync_match = _unique_match(r"\buv\s+sync\b([^;&|\n]+)", run_bodies)
    _require(
        sync_match is not None,
        "parity-live.yml: `uv sync` invocation not found in run bodies",
    )
    assert sync_match is not None
    sync_flags, sync_extras, no_install = _sync_tokens(sync_match.group(1), "parity-live.yml")
    _require(
        _unique_match(r"\buv\s+pip\s+install\s+--no-deps\s+python/repark/dist/", run_bodies)
        is not None,
        "parity-live.yml: the live job must install the build job's wheel with "
        "`uv pip install --no-deps python/repark/dist/…`",
    )

    run_match = _uv_run_pytest(run_bodies, "parity-live.yml")
    uv_run_flags = frozenset(re.findall(r"--[a-z0-9-]+", run_match.group(2)))
    pytest_flags, pytest_args = _pytest_tokens(run_match.group(3))
    files_var, selector, shard_var = _shard_selector(run_bodies, "parity-live.yml")
    _require(
        pytest_args == (f"${files_var}",),
        f"parity-live.yml: pytest must take exactly ${files_var}, got {pytest_args!r}",
    )

    # Env from the unique step whose run body contains `uv run … pytest`.
    pytest_steps = [
        step
        for step in steps
        if re.search(r"\buv\s+run\b[^\n]*\bpytest\b", step.run_body) is not None
    ]
    _require(
        bool(pytest_steps),
        "parity-live.yml: no step with `uv run … pytest` found for env extraction",
    )
    if len(pytest_steps) > 1:
        raise ParseError(
            f"parity-live.yml: expected exactly one uv-run-pytest step, found {len(pytest_steps)}"
        )
    pytest_env = pytest_steps[0].env
    _require(
        pytest_env.get(shard_var) == "${{ matrix.shard }}",
        f"parity-live.yml: the pytest step must set {shard_var}: ${{{{ matrix.shard }}}}",
    )
    env: dict[str, str] = {}
    for key in REQUIRED_ENV:
        _require(
            key in pytest_env,
            f"parity-live.yml: env pin {key} missing on the uv-run-pytest step",
        )
        env[key] = pytest_env[key]

    shard_match = _unique_match(r"(?m)^[ \t]+shard:\s*\[([^\]\n]*)\]", jobs["live"])
    _require(shard_match is not None, "parity-live.yml: matrix `shard: [...]` not found")
    assert shard_match is not None

    return Surface(
        side="parity-live.yml",
        sync_flags=sync_flags,
        sync_extras=sync_extras,
        no_install_package=no_install,
        maturin_version=maturin_version,
        maturin_profile=maturin_profile,
        uv_run_flags=uv_run_flags,
        pytest_flags=pytest_flags,
        pytest_args=pytest_args,
        selector=selector,
        shards=tuple(cell.strip() for cell in shard_match.group(1).split(",")),
        env=env,
        native_layout=SOURCE_TREE_NATIVE if native is not None else "site-packages only",
        warm_ivy=warm_ivy,
    )


def _makefile_shards(makefile_text: str) -> tuple[str, ...]:
    match = _unique_match(r"(?m)^PARITY_LIVE_SHARDS\s*\?=\s*([0-9 ]+?)\s*$", makefile_text)
    _require(match is not None, "Makefile: PARITY_LIVE_SHARDS ?= <shard ids> not found")
    assert match is not None
    return tuple(match.group(1).split())


def _makefile_maturin(recipe: str, global_pin: str) -> tuple[str, str]:
    match = _unique_match(
        r"(?:\$\(MATURIN\)|uvx\s+maturin@([0-9.]+))\s+develop\b([^;&|\n]*)",
        recipe,
    )
    _require(
        match is not None,
        "Makefile parity-live: maturin develop step not found (via $(MATURIN) or uvx maturin@…)",
    )
    assert match is not None
    profile = re.search(r"--profile\s+(\S+)", match.group(2))
    return match.group(1) or global_pin, profile.group(1) if profile else ""


def _sync_tokens(sync_tail: str, side: str) -> tuple[frozenset[str], frozenset[str], str]:
    sync_flags = frozenset(
        flag for flag in re.findall(r"--[a-z0-9-]+", sync_tail) if flag != "--extra"
    )
    sync_extras = frozenset(re.findall(r"--extra\s+(\S+)", sync_tail))
    no_install = re.search(r"--no-install-package\s+(\S+)", sync_tail)
    _require(no_install is not None, f"{side}: --no-install-package <pkg> not found")
    assert no_install is not None
    return sync_flags, sync_extras, no_install.group(1)


def _uv_run_pytest(text: str, side: str) -> re.Match[str]:
    run_match = _unique_match(
        r"((?:[A-Z_][A-Z0-9_]*=\S+\s+)*)\buv\s+run\b([^;&|\n]*?)\bpytest\b([^;&|\n]*)",
        text,
    )
    _require(run_match is not None, f"{side}: `uv run … pytest …` invocation not found")
    assert run_match is not None
    return run_match


def _pytest_tokens(pytest_tail: str) -> tuple[tuple[str, ...], tuple[str, ...]]:
    tokens = pytest_tail.split()
    flags = tuple(sorted(token for token in tokens if token.startswith("-")))
    args = tuple(_shell_word(token) for token in tokens if not token.startswith("-"))
    return flags, args


def _shard_selector(text: str, side: str) -> tuple[str, str, str]:
    match = _unique_match(r"\b(\w+)=\$\$?\(python3\s+(\S+)\s+--shard\s+(\S+?)\)", text)
    _require(
        match is not None,
        f"{side}: shard selector `FILES=$(python3 {SELECTOR_SCRIPT} --shard <id>)` not found",
    )
    assert match is not None
    _require(
        match.group(2) == SELECTOR_SCRIPT,
        f"{side}: the shard selector runs {match.group(2)!r}, not {SELECTOR_SCRIPT!r}",
    )
    return match.group(1), match.group(2), _shell_word(match.group(3)).removeprefix("$")


def _warm_invocation(text: str, side: str) -> str:
    match = _unique_match(r"\buv\s+run\b([^;&|\n]*?)\bpython\s+(\S+)\s+--warm-ivy(?![\w-])", text)
    _require(
        match is not None,
        f"{side}: the Ivy warm step `uv run … python {SELECTOR_SCRIPT} --warm-ivy` not found",
    )
    assert match is not None
    flags = " ".join(sorted(re.findall(r"--[a-z0-9-]+", match.group(1))))
    return f"uv run {flags} python {match.group(2)} --warm-ivy"


def _workflow_jobs(workflow_text: str) -> dict[str, str]:
    jobs_at = re.search(r"(?m)^jobs:\s*$", workflow_text)
    _require(jobs_at is not None, "parity-live.yml: no `jobs:` block")
    assert jobs_at is not None
    body = workflow_text[jobs_at.end() :]
    starts = list(re.finditer(r"(?m)^  ([A-Za-z0-9_-]+):\s*$", body))
    ends = [start.start() for start in starts[1:]] + [len(body)]
    jobs = {
        start.group(1): body[start.start() : end] for start, end in zip(starts, ends, strict=True)
    }
    missing = sorted({"build", "ivy", "live"} - set(jobs))
    _require(not missing, f"parity-live.yml: jobs {missing} not found")
    return jobs


def _cache_steps(steps: list[_WorkflowStep], action: str) -> list[_WorkflowStep]:
    return [
        step
        for step in steps
        if step.uses.startswith(f"{action}@")
        and step.inputs.get("path") == IVY_HOME
        and IVY_KEY_INPUT in step.inputs.get("key", "")
    ]


def _workflow_ivy(jobs: dict[str, str], live_steps: list[_WorkflowStep], live_bodies: str) -> str:
    ivy_steps = _parse_workflow_steps(jobs["ivy"])
    ivy_bodies = "\n".join(step.run_body for step in ivy_steps if step.run_body)
    warm = _warm_invocation(ivy_bodies, "parity-live.yml ivy job")
    _require(
        "--warm-ivy" not in live_bodies,
        "parity-live.yml: a live shard must not resolve Spark packages itself",
    )
    _require(
        len(_cache_steps(ivy_steps, "actions/cache/restore")) == 1
        and len(_cache_steps(ivy_steps, "actions/cache/save")) == 1,
        f"parity-live.yml: the ivy job must restore and save {IVY_HOME} keyed on {IVY_KEY_INPUT}",
    )
    restores = _cache_steps(live_steps, "actions/cache/restore")
    _require(
        len(restores) == 1
        and restores[0].inputs.get("fail-on-cache-miss") == "true"
        and not any(step.uses.startswith("actions/cache@") for step in live_steps),
        f"parity-live.yml: each live shard must restore {IVY_HOME} with fail-on-cache-miss: true "
        "and save nothing",
    )
    needs = re.search(r"(?m)^    needs:\s*\[([^\]\n]*)\]", jobs["live"])
    _require(
        needs is not None
        and {"build", "ivy"} <= {job.strip() for job in needs.group(1).split(",")},
        "parity-live.yml: the live job must need [build, ivy]",
    )
    return warm


def _oracle_pin(name: str) -> str:
    spec = importlib.util.spec_from_file_location("_oracle_pins", REPO_ROOT / ORACLE_PINS)
    _require(spec is not None and spec.loader is not None, f"{ORACLE_PINS}: cannot load")
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return str(getattr(module, name))


def _oracle_gav() -> str:
    return _oracle_pin("ICEBERG_SPARK_RUNTIME_GAV")


def _ivy_jar(gav: str) -> Path:
    group, artifact, version = gav.split(":")
    return Path(IVY_HOME).expanduser() / "jars" / f"{group}_{artifact}-{version}.jar"


def _answer(root: str, gav: str) -> str:
    group, artifact, version = gav.split(":")
    pom = f"{root}{group.replace('.', '/')}/{artifact}/{version}/{artifact}-{version}.pom"
    address = urllib.parse.urlsplit(pom)
    connection = http.client.HTTPSConnection(address.netloc, timeout=10)
    try:
        connection.request("HEAD", address.path)
        return f"HTTP {connection.getresponse().status}"
    except (OSError, http.client.HTTPException) as error:
        return type(error).__name__
    finally:
        connection.close()


def _resolve_with_spark(gav: str, root: str) -> None:
    subprocess.run(
        [sys.executable, "-c", RESOLVE, gav],
        check=True,
        env={**os.environ, CENTRAL_ROOT_ENV: root},
    )


def _warm_ivy(resolve: Callable[[str, str], None] = _resolve_with_spark) -> int:
    gav = _oracle_gav()
    pinned = _oracle_pin("ICEBERG_SPARK_RUNTIME_JAR_SHA256")
    jar = _ivy_jar(gav)
    for attempt in range(1, WARM_ATTEMPTS + 1):
        for root in ARTIFACT_ROOTS:
            try:
                resolve(gav, root)
            except Exception as error:
                print(
                    f"warm-ivy: attempt {attempt} via {root} failed "
                    f"({_answer(root, gav)} for the pom): {error}",
                    file=sys.stderr,
                )
                continue
            if not jar.is_file():
                print(f"warm-ivy: attempt {attempt} via {root} left no {jar}", file=sys.stderr)
                continue
            digest = hashlib.sha256(jar.read_bytes()).hexdigest()
            if digest != pinned:
                print(
                    f"warm-ivy: FAIL, {jar} has SHA-256 {digest}, the pin is {pinned}",
                    file=sys.stderr,
                )
                return 1
            print(
                f"warm-ivy: {gav} resolved into {jar} via {root} "
                f"(attempt {attempt}), SHA-256 as pinned"
            )
            try:
                resolve(gav, UNREACHABLE_ROOT)
            except Exception as error:
                print(
                    f"warm-ivy: FAIL, the cache alone does not resolve {gav}: {error}",
                    file=sys.stderr,
                )
                return 1
            print(f"warm-ivy: the cache alone resolves {gav}")
            return 0
        if attempt < WARM_ATTEMPTS:
            time.sleep(20 * attempt)
    print(
        f"warm-ivy: FAIL, {gav} unresolved after {WARM_ATTEMPTS} attempts "
        f"over {len(ARTIFACT_ROOTS)} repositories",
        file=sys.stderr,
    )
    return 1


def compare(left: Surface, right: Surface) -> list[str]:
    """Return human-readable drift lines naming the side and the differing token."""
    errors: list[str] = []

    def field(  # nested-def: comparator closes over both surfaces and the error list
        name: str, left_value: object, right_value: object
    ) -> None:
        if left_value != right_value:
            errors.append(
                f"parity-live dual-wire drift on {name}: "
                f"{left.side}={left_value!r}  {right.side}={right_value!r}"
            )

    for surface in (left, right):
        missing_sync = REQUIRED_SYNC_FLAGS - surface.sync_flags
        if missing_sync:
            errors.append(
                f"parity-live dual-wire parse incomplete on {surface.side}: "
                f"uv sync missing flags {sorted(missing_sync)}"
            )
        missing_extras = REQUIRED_SYNC_EXTRAS - surface.sync_extras
        if missing_extras:
            errors.append(
                f"parity-live dual-wire parse incomplete on {surface.side}: "
                f"uv sync missing --extra {sorted(missing_extras)}"
            )
        missing_run = REQUIRED_UV_RUN_FLAGS - surface.uv_run_flags
        if missing_run:
            errors.append(
                f"parity-live dual-wire parse incomplete on {surface.side}: "
                f"uv run missing flags {sorted(missing_run)}"
            )
        if surface.no_install_package != "repark":
            errors.append(
                f"parity-live dual-wire unexpected --no-install-package on {surface.side}: "
                f"{surface.no_install_package!r} (expected 'repark')"
            )
        if surface.native_layout != SOURCE_TREE_NATIVE:
            errors.append(
                f"parity-live dual-wire absolute floor on {surface.side}: the {SOURCE_TREE_NATIVE} "
                f"is missing (got {surface.native_layout!r}), so a subprocess that puts the "
                "source tree first cannot import repark._native"
            )
        if surface.maturin_profile != REQUIRED_MATURIN_PROFILE:
            errors.append(
                f"parity-live dual-wire absolute floor on {surface.side}: maturin must build "
                f"--profile {REQUIRED_MATURIN_PROFILE} (got {surface.maturin_profile!r})"
            )
        narrowing = sorted(
            flag
            for flag in surface.pytest_flags
            if flag.split("=", 1)[0] in NARROWING_PYTEST_FLAGS
            or (not flag.startswith("--") and flag[:2] in NARROWING_PYTEST_FLAGS)
        )
        if narrowing:
            errors.append(
                f"parity-live dual-wire absolute floor on {surface.side}: pytest flags "
                f"{narrowing} narrow or parallelize a serial live shard"
            )

    field("uv-sync-flags", sorted(left.sync_flags), sorted(right.sync_flags))
    field("uv-sync-extras", sorted(left.sync_extras), sorted(right.sync_extras))
    field("no-install-package", left.no_install_package, right.no_install_package)
    field("maturin-version", left.maturin_version, right.maturin_version)
    field("maturin-profile", left.maturin_profile, right.maturin_profile)
    field("uv-run-flags", sorted(left.uv_run_flags), sorted(right.uv_run_flags))
    field("pytest-flags", left.pytest_flags, right.pytest_flags)
    field("pytest-args", left.pytest_args, right.pytest_args)
    field("shard-selector", left.selector, right.selector)
    field("shards", left.shards, right.shards)
    field("native-layout", left.native_layout, right.native_layout)
    field("warm-ivy", left.warm_ivy, right.warm_ivy)
    for key in sorted(REQUIRED_ENV):
        field(f"env:{key}", left.env.get(key), right.env.get(key))

    # Absolute value floors (coordinated disarm / denominator shrink must not green).
    for surface in (left, right):
        if surface.env.get("REPARK_PARITY_LIVE") != "1":
            errors.append(
                f"parity-live dual-wire absolute floor on {surface.side}: "
                f"REPARK_PARITY_LIVE must be '1' (got {surface.env.get('REPARK_PARITY_LIVE')!r})"
            )
        if surface.env.get("SPARK_LOCAL_IP") != "127.0.0.1":
            errors.append(
                f"parity-live dual-wire absolute floor on {surface.side}: "
                f"SPARK_LOCAL_IP must be '127.0.0.1' "
                f"(got {surface.env.get('SPARK_LOCAL_IP')!r})"
            )
    return errors


def _read_shard_table(table_text: str) -> list[ShardRow]:
    lines = table_text.splitlines()
    _require(
        bool(lines) and tuple(lines[0].split("\t")) == SHARD_TABLE_HEADER,
        f"{SHARD_TABLE.name}: the header must be {SHARD_TABLE_HEADER!r}, tab-separated",
    )
    rows: list[ShardRow] = []
    for number, line in enumerate(lines[1:], start=2):
        cells = line.split("\t")
        _require(
            len(cells) == len(SHARD_TABLE_HEADER)
            and cells[0].isdigit()
            and re.fullmatch(r"[0-9]+(?:\.[0-9]+)?", cells[2]) is not None
            and re.fullmatch(r"-|[a-z0-9]+(?:-[a-z0-9]+)*", cells[3]) is not None,
            f"{SHARD_TABLE.name}:{number}: expected shard, module, seconds, group (or -)",
        )
        rows.append((cells[0], cells[1], float(cells[2]), cells[3]))
    _require(bool(rows), f"{SHARD_TABLE.name}: no shard rows")
    return rows


def _shard_units(rows: list[ShardRow]) -> list[tuple[float, str, list[str]]]:
    units: dict[str, tuple[float, list[str]]] = {}
    for _shard, module, seconds, group in rows:
        key = module if group == "-" else f"group:{group}"
        total, members = units.get(key, (0.0, []))
        units[key] = (total + seconds, [*members, module])
    return sorted((total, min(members), members) for total, members in units.values())


def _balanced_shards(rows: list[ShardRow], shards: tuple[str, ...]) -> dict[str, str]:
    load = dict.fromkeys(shards, 0.0)
    assignment: dict[str, str] = {}
    for seconds, _first, members in sorted(
        _shard_units(rows), key=lambda unit: (-unit[0], unit[1])
    ):
        target = min(shards, key=lambda shard: (load[shard], int(shard)))
        assignment.update(dict.fromkeys(members, target))
        load[target] += seconds
    return assignment


def _is_live_source(source: str) -> bool:
    return LIVE_MARKERS.search(source) is not None


def _live_modules(repo_root: Path) -> set[str]:
    tests_root = repo_root / FACADE_TESTS
    modules = sorted(tests_root.rglob("test_*.py"))
    _require(bool(modules), f"{FACADE_TESTS}: no test modules found")
    return {
        module.relative_to(repo_root).as_posix()
        for module in modules
        if _is_live_source(module.read_text(encoding="utf-8"))
    }


def _coverage_errors(
    rows: list[ShardRow], live_modules: set[str], shards: tuple[str, ...]
) -> list[str]:
    errors: list[str] = []
    counts = Counter(row[1] for row in rows)
    for module, count in sorted(counts.items()):
        if count > 1:
            errors.append(f"parity-live coverage: {module} is in {count} shard rows")
    for module in sorted(live_modules - set(counts)):
        errors.append(
            f"parity-live coverage: live test module {module} is in no shard of {SHARD_TABLE.name}"
        )
    for module in sorted(set(counts) - live_modules):
        errors.append(
            f"parity-live coverage: {SHARD_TABLE.name} names {module}, which is not a live "
            "test module"
        )
    for shard in sorted({row[0] for row in rows} - set(shards)):
        errors.append(f"parity-live coverage: shard {shard} is not in the matrix {shards}")
    for shard in shards:
        if not any(row[0] == shard for row in rows):
            errors.append(f"parity-live coverage: matrix shard {shard} has no module")
    for group in sorted({row[3] for row in rows} - {"-"}):
        split = sorted({row[0] for row in rows if row[3] == group})
        if len(split) > 1:
            errors.append(f"parity-live coverage: group {group} is split across shards {split}")
    if not errors:
        balanced = _balanced_shards(rows, shards)
        moved = sorted(row[1] for row in rows if balanced[row[1]] != row[0])
        if moved:
            errors.append(
                f"parity-live coverage: {len(moved)} rows differ from the balanced split "
                f"(first {moved[0]}); run `python3 {SELECTOR_SCRIPT} --rebalance`"
            )
    return errors


def _errors(
    makefile_text: str, workflow_text: str, table_text: str, live_modules: set[str]
) -> list[str]:
    workflow_surface = parse_workflow(workflow_text)
    errors = compare(parse_makefile(makefile_text), workflow_surface)
    rows = _read_shard_table(table_text)
    return errors + _coverage_errors(rows, live_modules, workflow_surface.shards)


def _rebalanced_table(table_text: str, shards: tuple[str, ...]) -> str:
    rows = _read_shard_table(table_text)
    balanced = _balanced_shards(rows, shards)
    ordered = sorted(rows, key=lambda row: (int(balanced[row[1]]), row[1]))
    lines = ["\t".join(SHARD_TABLE_HEADER)]
    lines.extend(f"{balanced[row[1]]}\t{row[1]}\t{row[2]:g}\t{row[3]}" for row in ordered)
    return "\n".join(lines) + "\n"


def _shard_modules(table_text: str, shard: str) -> list[str]:
    rows = _read_shard_table(table_text)
    modules = [row[1] for row in rows if row[0] == shard]
    _require(bool(modules), f"{SHARD_TABLE.name}: shard {shard!r} has no module")
    return modules


def _run(argv: list[str], table_text: str) -> int:
    workflow_text = WORKFLOW.read_text(encoding="utf-8")
    if len(argv) == 2 and argv[0] == "--shard":
        print("\n".join(_shard_modules(table_text, argv[1])))
        return 0
    if argv == ["--warm-ivy"]:
        return _warm_ivy()
    if argv == ["--rebalance"]:
        sys.stdout.write(_rebalanced_table(table_text, parse_workflow(workflow_text).shards))
        return 0
    if argv:
        print(
            f"usage: {SELECTOR_SCRIPT} [--shard <id> | --rebalance | --warm-ivy]", file=sys.stderr
        )
        return 2
    makefile_surface = parse_makefile(MAKEFILE.read_text(encoding="utf-8"))
    errors = _errors(
        MAKEFILE.read_text(encoding="utf-8"),
        workflow_text,
        table_text,
        _live_modules(REPO_ROOT),
    )
    if errors:
        for line in errors:
            print(f"ERROR: {line}", file=sys.stderr)
        print(
            "parity-live dual-wire: FAIL — Makefile `parity-live`, "
            ".github/workflows/parity-live.yml and scripts/parity_live_shards.tsv disagree "
            "(change one, change the others).",
            file=sys.stderr,
        )
        return 1
    print(
        "parity-live dual-wire: OK "
        f"(maturin@{makefile_surface.maturin_version}, "
        f"extras={sorted(makefile_surface.sync_extras)}, "
        f"uv-run={sorted(makefile_surface.uv_run_flags)}, "
        f"shards={list(makefile_surface.shards)})"
    )
    return 0


def main(argv: list[str]) -> int:
    for path in (MAKEFILE, WORKFLOW, SHARD_TABLE):
        if not path.is_file():
            print(f"ERROR: {path} not found", file=sys.stderr)
            return 2
    try:
        return _run(argv, SHARD_TABLE.read_text(encoding="utf-8"))
    except ParseError as error:
        print(f"ERROR: {error}", file=sys.stderr)
        print(
            "parity-live dual-wire: FAIL (parse miss — fail-closed; fix the surface or the "
            "extractor in scripts/check_parity_live_dual_wire.py)",
            file=sys.stderr,
        )
        return 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
