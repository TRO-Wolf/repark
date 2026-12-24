from __future__ import annotations

import re
from pathlib import Path

_REPO = Path(__file__).resolve().parents[3]
_TIMING_YML = _REPO / ".github" / "workflows" / "timing-wheel.yml"

EXPECTED_CONDITION = (
    "github.event_name != 'pull_request' || github.event.label.name == 'timing-wheel'"
)
EXPECTED_GROUP = "timing-wheel-${{ github.ref }}-${{ github.sha }}-${{ github.event.label.name }}"
EXPECTED_PRODUCT_PATHS: tuple[str, ...] = (
    "crates/**",
    "vendor/**",
    "python/repark/src/**",
    "python/repark/pyproject.toml",
    "Cargo.toml",
    "Cargo.lock",
    "rust-toolchain.toml",
    ".cargo/**",
    ".github/workflows/timing-wheel.yml",
)
SAMPLER = (
    "          before-script-linux: |\n"
    '            (while true; do echo "memory $(date -u +%H:%M:%S) '
    "$(grep -E '^(MemAvailable|SwapFree):' /proc/meminfo | tr -s ' ' | tr '\\n' ' ')"
    "load $(cut -d' ' -f1 /proc/loadavg)\"; sleep 30; done) &\n"
)
FORBIDDEN_PATTERNS: tuple[tuple[str, str], ...] = (
    ("pull_request_target", r"pull_request_target"),
    ("a tag trigger", r"(?m)^\s+tags:"),
    ("a schedule", r"(?m)^ {2}schedule:"),
    ("a secret", r"\bsecrets\b"),
    ("an identity token", r"id-token"),
    ("a write permission", r"(?m)^\s+[a-z-]+:\s*write\s*$"),
    ("a cache restore", r"rust-cache|actions/cache"),
    ("pypa/gh-action-pypi-publish", r"pypa/gh-action-pypi-publish"),
    ("maturin publish", r"maturin\s+(publish|upload)\b"),
    ("a maturin-action publish command", r"(?m)^\s+command:\s*[\"']?(publish|upload)\b"),
    ("twine", r"\btwine\b"),
    ("a release action", r"action-gh-release|release-action|actions/create-release"),
    ("gh release", r"\bgh\s+release\s+(create|upload)\b"),
)
REQUIRED_LINES: tuple[tuple[str, str], ...] = (
    ("the job does not ask for the `timing-wheel` label", f"    if: {EXPECTED_CONDITION}\n"),
    ("the concurrency group is not per commit and label", f"  group: {EXPECTED_GROUP}\n"),
    ("a run may cancel another", "  cancel-in-progress: false\n"),
    ("the checkout keeps credentials", "          persist-credentials: false\n"),
    ("the checkout does not fetch the parents", "          fetch-depth: 2\n"),
    (
        "the wheel is not a locked release build on two jobs",
        "          args: --release --locked --jobs 2 --out dist\n",
    ),
    ("no swap is added before the build", 'sudo swapon "$target/timing-swap"'),
    ("a refused swap file is left on the disk", 'sudo rm -f "$target/timing-swap" || true\n'),
    ("the build does not print the free memory every 30 seconds", SAMPLER),
    (
        "the memory is not printed after a failure",
        "      - name: memory after the build\n        if: always()\n",
    ),
    ("the build is not in the manylinux container", "          manylinux: auto\n"),
    ("the compiler cache is not off", '          sccache: "false"\n'),
    ("the smoke step does not refuse debug assertions", "assert not _native.__debug_assertions__;"),
    (
        "the built commit is not recorded",
        "git rev-list --parents -n 1 HEAD > timing-wheel/commit.txt\n",
    ),
    ("the checksum is not recorded", "sha256sum repark-*.whl > sha256.txt\n"),
    ("the record is not uploaded", "          path: timing-wheel/\n"),
    ("an empty upload is not an error", "          if-no-files-found: error\n"),
)


def _findings(text: str) -> list[str]:
    findings = [name for name, pattern in FORBIDDEN_PATTERNS if re.search(pattern, text)]
    findings.extend(name for name, line in REQUIRED_LINES if text.count(line) != 1)
    triggers = re.search(r"(?ms)^on:\s*\n(.*?)(?=^\S|\Z)", text)
    block = triggers.group(1) if triggers is not None else ""
    if not re.search(r"(?m)^ {2}push:\s*\n {4}branches:\s*\[staging\]\s*$", block):
        findings.append("push is not `branches: [staging]`")
    if tuple(re.findall(r'(?m)^ {6}- "([^"]+)"\s*$', block)) != EXPECTED_PRODUCT_PATHS:
        findings.append("the push paths are not the product paths")
    if not re.search(r"(?m)^ {2}pull_request:\s*\n {4}types:\s*\[labeled\]\s*$", block):
        findings.append("pull_request is not `types: [labeled]`")
    if not re.search(r"(?m)^ {2}workflow_dispatch:\s*$", block):
        findings.append("no workflow_dispatch trigger")
    if not re.search(r"(?m)^permissions:\s*\n {2}contents: read\s*\n\S", text):
        findings.append("permissions are not `contents: read` alone")
    return findings


def test_timing_wheel_builds_a_release_wheel_and_publishes_nothing() -> None:
    assert _findings(_TIMING_YML.read_text(encoding="utf-8")) == []


def test_doctored_timing_wheel_fails() -> None:
    text = _TIMING_YML.read_text(encoding="utf-8")
    cache_step = "      - uses: Swatinem/rust-cache@v2\n"
    for old, new, expected in (
        ("    branches: [staging]\n", "    branches: [staging, main]\n", "push is not"),
        ("    types: [labeled]\n", "    types: [labeled, synchronize]\n", "pull_request is not"),
        ("  pull_request:\n", "  pull_request_target:\n", "pull_request_target"),
        ("  contents: read\n", "  contents: write\n", "a write permission"),
        ("  contents: read\n", "  contents: read\n  id-token: write\n", "an identity token"),
        (f"    if: {EXPECTED_CONDITION}\n", "", "the job does not ask"),
        ("-${{ github.event.label.name }}\n", "\n", "the concurrency group"),
        ("  cancel-in-progress: false\n", "  cancel-in-progress: true\n", "a run may cancel"),
        ("          persist-credentials: false\n", "", "the checkout keeps credentials"),
        ("          fetch-depth: 2\n", "", "the checkout does not fetch"),
        ("--release --locked --jobs 2", "--locked --jobs 2", "not a locked release"),
        ("--release --locked --jobs 2", "--release --jobs 2", "not a locked release"),
        ("--locked --jobs 2 --out", "--locked --out", "not a locked release"),
        ("--locked --jobs 2 --out", "--locked --jobs 4 --out", "not a locked release"),
        (' && sudo swapon "$target/timing-swap"', "", "no swap is added"),
        ("grep -E '^(MemAvailable|SwapFree):' /proc/meminfo", "true", "the free memory"),
        ("sleep 30; done) &\n", "sleep 30; done)\n", "the free memory"),
        ("sleep 30; done", "sleep 3000; done", "the free memory"),
        ("            (while true; do", "            # (while true; do", "the free memory"),
        ("        if: always()\n", "", "after a failure"),
        ('            sudo rm -f "$target/timing-swap" || true\n', "", "left on the disk"),
        ('          sccache: "false"\n', '          sccache: "true"\n', "the compiler cache"),
        ("assert not _native.__debug_assertions__; ", "", "debug assertions"),
        ('      - "vendor/**"\n', "", "the push paths"),
        ("    steps:\n", "    steps:\n" + cache_step, "a cache restore"),
        ("          command: build\n", "          command: publish\n", "publish command"),
        ("  workflow_dispatch:\n", "  workflow_dispatch:\n  schedule:\n", "a schedule"),
        ("    steps:\n", "    secrets: inherit\n    steps:\n", "a secret"),
        (
            "          path: timing-wheel/\n",
            "          path: python/repark/dist/\n",
            "not uploaded",
        ),
    ):
        doctored = text.replace(old, new, 1)
        assert doctored != text, old
        found = _findings(doctored)
        assert any(expected in finding for finding in found), (old, found)
