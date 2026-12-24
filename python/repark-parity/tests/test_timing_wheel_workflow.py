from __future__ import annotations

import re
from pathlib import Path

_REPO = Path(__file__).resolve().parents[3]
_TIMING_YML = _REPO / ".github" / "workflows" / "timing-wheel.yml"

EXPECTED_CONDITION = (
    "github.event_name != 'pull_request' || github.event.label.name == 'timing-wheel'"
)
EXPECTED_PRODUCT_PATHS: tuple[str, ...] = (
    "crates/**",
    "vendor/**",
    "python/repark/src/**",
    "python/repark/pyproject.toml",
    "Cargo.toml",
    "Cargo.lock",
    "rust-toolchain.toml",
    ".github/workflows/timing-wheel.yml",
)
FORBIDDEN_PATTERNS: tuple[tuple[str, str], ...] = (
    ("pull_request_target", r"pull_request_target"),
    ("a tag trigger", r"(?m)^\s+tags:"),
    ("a schedule", r"(?m)^ {2}schedule:"),
    ("a secret", r"secrets\."),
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


def _findings(text: str) -> list[str]:
    findings = [
        f"timing-wheel.yml: {name}"
        for name, pattern in FORBIDDEN_PATTERNS
        if re.search(pattern, text)
    ]
    triggers = re.search(r"(?ms)^on:\s*\n(.*?)(?=^\S|\Z)", text)
    block = triggers.group(1) if triggers is not None else ""
    if not re.search(r"(?m)^ {2}push:\s*\n {4}branches:\s*\[staging\]\s*$", block):
        findings.append("timing-wheel.yml: push is not `branches: [staging]`")
    listed = tuple(re.findall(r'(?m)^ {6}- "([^"]+)"\s*$', block))
    if listed != EXPECTED_PRODUCT_PATHS:
        findings.append(f"timing-wheel.yml: push paths are {listed}")
    if not re.search(r"(?m)^ {2}pull_request:\s*\n {4}types:\s*\[labeled\]\s*$", block):
        findings.append("timing-wheel.yml: pull_request is not `types: [labeled]`")
    if not re.search(r"(?m)^ {2}workflow_dispatch:\s*$", block):
        findings.append("timing-wheel.yml: no workflow_dispatch trigger")
    if not re.search(r"(?m)^permissions:\s*\n {2}contents: read\s*\n\S", text):
        findings.append("timing-wheel.yml: permissions are not `contents: read` alone")
    condition = re.search(r"(?m)^ {4}if:\s*(.+?)\s*$", text)
    if condition is None or condition.group(1) != EXPECTED_CONDITION:
        findings.append("timing-wheel.yml: the job does not ask for the `timing-wheel` label")
    if not re.search(r"(?m)^ {10}args: --release --out dist\s*$", text):
        findings.append("timing-wheel.yml: the wheel is not built with `--release`")
    if "assert not _native.__debug_assertions__" not in text:
        findings.append("timing-wheel.yml: the smoke step does not refuse debug assertions")
    return findings


def test_timing_wheel_builds_a_release_wheel_and_publishes_nothing() -> None:
    assert _findings(_TIMING_YML.read_text(encoding="utf-8")) == []


def test_doctored_timing_wheel_fails() -> None:
    text = _TIMING_YML.read_text(encoding="utf-8")
    for old, new in (
        ("    branches: [staging]\n", "    branches: [staging, main]\n"),
        ("    types: [labeled]\n", "    types: [labeled, synchronize]\n"),
        ("  pull_request:\n", "  pull_request_target:\n"),
        ("  contents: read\n", "  contents: write\n"),
        ("  contents: read\n", "  contents: read\n  id-token: write\n"),
        (f"    if: {EXPECTED_CONDITION}\n", ""),
        ("args: --release --out dist\n", "args: --out dist\n"),
        ("assert not _native.__debug_assertions__; ", ""),
        ('      - "vendor/**"\n', ""),
        ('          sccache: "false"\n', "      - uses: Swatinem/rust-cache@v2\n"),
        ("          command: build\n", "          command: publish\n"),
        ("  workflow_dispatch:\n", '  workflow_dispatch:\n  schedule:\n    - cron: "43 6 * * *"\n'),
    ):
        doctored = text.replace(old, new, 1)
        assert doctored != text, old
        assert _findings(doctored) != [], old
