"""PLATFORM-1 abi3 wheel-matrix pins over the workflow YAML and the release doc."""

from __future__ import annotations

import re
from pathlib import Path

_REPO = Path(__file__).resolve().parents[3]
_RELEASE_YML = _REPO / ".github" / "workflows" / "release.yml"
_WHEELS_YML = _REPO / ".github" / "workflows" / "wheels.yml"
_SMOKE_YML = _REPO / ".github" / "workflows" / "smoke.yml"
_RELEASE_DOC = _REPO / "docs" / "release.md"

EXPECTED_RELEASE_LEGS: dict[str, str] = {
    "manylinux-x86_64": "ubuntu-latest",
    "manylinux-aarch64": "ubuntu-24.04-arm",
    "macos-arm64": "macos-latest",
    "macos-x86_64": "macos-latest",
    "windows-x86_64": "windows-latest",
}
EXPECTED_NIGHTLY_LEGS: dict[str, str] = {
    "manylinux-aarch64": "ubuntu-24.04-arm",
    "macos-arm64": "macos-latest",
    "macos-x86_64": "macos-latest",
    "windows-x86_64": "windows-latest",
}
CROSS_LEG = "macos-x86_64"
CROSS_LEG_ONLY = re.compile(rf"(?m)^ {{8}}if: matrix\.leg == '{CROSS_LEG}'\s*$")
CROSS_LEG_EXCLUDED = f"matrix.leg != '{CROSS_LEG}'"
CACHE_SETTING_LINE = re.compile(r"(?m)^ +sccache:[^\n]*\n")
CACHE_ACTIONS: tuple[str, ...] = (
    "Swatinem/rust-cache@",
    "actions/cache@",
    "mozilla-actions/sccache-action@",
)
CROSS_LEG_FRAGMENTS: tuple[str, ...] = (
    "          target: x86_64-apple-darwin\n",
    '          MACOSX_DEPLOYMENT_TARGET: "10.12"\n',
    "          args: --release --out dist\n",
    "python/repark/dist/repark-*-cp312-abi3-macosx_10_12_x86_64.whl) ;;\n",
    '[ "$archs" = "x86_64" ] ||',
    "sudo softwareupdate --install-rosetta --agree-to-license\n",
    "          architecture: x64\n",
    'assert machine == "x86_64", machine\n',
    "GROUP BY id % 3 ORDER BY k",
)
MAIN_RELEASE_TRIGGERS = 'on:\n  push:\n    tags: ["v*"]\n\npermissions:\n  contents: read\n\n'
MAIN_PUBLISH_JOB = (
    "  publish-pypi:\n"
    "    name: publish to PyPI (trusted publishing)\n"
    "    needs: build-wheel\n"
    "    runs-on: ubuntu-latest\n"
    "    timeout-minutes: 15\n"
    "    environment: release\n"
    "    permissions:\n"
    "      id-token: write\n"
    "    steps:\n"
    "      - uses: actions/download-artifact@9000827ccba6bdab643e8b6fd33ac0654aef8333\n"
    "        with:\n"
    "          pattern: release-wheel-*\n"
    "          path: dist\n"
    "          merge-multiple: true\n"
    "      - uses: pypa/gh-action-pypi-publish@7245906fb61fa33a13554f9d5fb856fe61758086 # v1.14.3\n"
    "        with:\n"
    "          packages-dir: dist\n"
)
EXPECTED_MATRIX_CONDITION = (
    "github.event_name == 'schedule' || github.event_name == 'workflow_dispatch'"
)
EXPECTED_PR_CONDITION = "github.event_name == 'pull_request' || github.ref == 'refs/heads/main'"
ADMITTED_SMOKE_CONDITIONS: tuple[str, ...] = (
    EXPECTED_PR_CONDITION,
    f"always() && ({EXPECTED_PR_CONDITION})",
)
FORBIDDEN_SMOKE_TRIGGERS: tuple[tuple[str, str], ...] = (
    ("tags", r"(?m)^\s+tags:"),
    ("schedule", r"(?m)^ {2}schedule:"),
    ("workflow_dispatch", r"(?m)^ {2}workflow_dispatch:"),
)
PUBLISHING_PATTERNS: tuple[tuple[str, str], ...] = (
    ("pypa/gh-action-pypi-publish", r"pypa/gh-action-pypi-publish"),
    ("maturin publish", r"maturin\s+(publish|upload)\b"),
    ("maturin-action publish command", r"(?m)^\s+command:\s*[\"']?(publish|upload)\b"),
    ("twine", r"\btwine\b"),
    ("softprops/action-gh-release", r"softprops/action-gh-release"),
    ("ncipollo/release-action", r"ncipollo/release-action"),
    ("actions/create-release", r"actions/create-release"),
    ("gh release create", r"\bgh\s+release\s+(create|upload)\b"),
)


def _job_block(text: str, job: str) -> str | None:
    match = re.search(rf"(?ms)^  {re.escape(job)}:\s*\n(.*?)(?=^  \S|\Z)", text)
    return match.group(1) if match is not None else None


def _matrix_leg_entries(job_block: str) -> dict[str, str] | None:
    matrix = re.search(r"(?ms)^ {6}matrix:\s*\n((?: {8,}[^\n]*\n?)+)", job_block)
    if matrix is None:
        return None
    entries: dict[str, str] = {}
    for entry in re.finditer(
        r"(?ms)^ {10}- leg:\s*(\S+)\s*\n((?: {12,}[^\n]*\n?)*)", matrix.group(1)
    ):
        runs_on = re.search(r"(?m)^ {12}runs-on:\s*(\S+)\s*$", entry.group(2))
        entries[entry.group(1)] = runs_on.group(1) if runs_on is not None else ""
    return entries


def _leg_findings(where: str, legs: dict[str, str] | None, expected: dict[str, str]) -> list[str]:
    if legs is None:
        return [f"{where}: no matrix include block"]
    findings: list[str] = []
    if list(legs) != list(expected):
        findings.append(f"{where}: legs {list(legs)} != expected {list(expected)}")
        return findings
    for leg, runs_on in expected.items():
        if legs[leg] != runs_on:
            findings.append(f"{where}: leg {leg} runs-on {legs[leg]!r} != {runs_on!r}")
    return findings


def _release_findings(text: str) -> list[str]:
    block = _job_block(text, "build-wheel")
    if block is None:
        return ["release.yml: no build-wheel job"]
    findings = _leg_findings(
        "release.yml build-wheel", _matrix_leg_entries(block), EXPECTED_RELEASE_LEGS
    )
    publish = _job_block(text, "publish-pypi")
    if publish is None:
        findings.append("release.yml: no publish-pypi job")
        return findings
    if not re.search(r"(?m)^\s+pattern:\s*release-wheel-\*\s*$", publish):
        findings.append("release.yml publish-pypi: download lacks `pattern: release-wheel-*`")
    if not re.search(r"(?m)^\s+merge-multiple:\s*true\s*$", publish):
        findings.append("release.yml publish-pypi: download lacks `merge-multiple: true`")
    return findings


def _nightly_findings(text: str) -> list[str]:
    triggers = re.search(r"(?ms)^on:\s*\n(.*?)(?=^\S|\Z)", text)
    findings: list[str] = []
    if triggers is None or not re.search(
        r"(?m)^ {2}schedule:\s*\n {4}- cron:\s*\S", triggers.group(1)
    ):
        findings.append("wheels.yml: no nightly schedule cron trigger")
    if triggers is None or not re.search(r"(?m)^ {2}workflow_dispatch:", triggers.group(1)):
        findings.append("wheels.yml: no workflow_dispatch trigger")
    block = _job_block(text, "platform-matrix")
    if block is None:
        findings.append("wheels.yml: no platform-matrix job")
        return findings
    condition = re.search(r"(?m)^ {4}if:\s*(.+?)\s*$", block)
    if condition is None or condition.group(1) != EXPECTED_MATRIX_CONDITION:
        found = condition.group(1) if condition is not None else "none"
        findings.append(f"wheels.yml platform-matrix: `if:` is {found!r}, not schedule-or-dispatch")
    findings.extend(
        _leg_findings(
            "wheels.yml platform-matrix", _matrix_leg_entries(block), EXPECTED_NIGHTLY_LEGS
        )
    )
    return findings


def _smoke_findings(text: str) -> list[str]:
    block = _job_block(text, "smoke")
    if block is None:
        return ["smoke.yml: no smoke job"]
    findings: list[str] = []
    condition = re.search(r"(?m)^ {4}if:\s*(.+?)\s*$", block)
    if condition is None or condition.group(1) not in ADMITTED_SMOKE_CONDITIONS:
        found = condition.group(1) if condition is not None else "none"
        findings.append(f"smoke.yml smoke: `if:` is {found!r}, not one of the two admitted forms")
    if re.search(r"(?m)^ {4}runs-on:\s*ubuntu-latest\s*$", block) is None:
        findings.append("smoke.yml smoke: `runs-on` is not ubuntu-latest")
    return findings


def _smoke_workflow_findings(text: str) -> list[str]:
    triggers = re.search(r"(?ms)^on:\s*\n(.*?)(?=^\S|\Z)", text)
    if triggers is None:
        return ["smoke.yml: no `on:` block"]
    findings: list[str] = []
    for name, pattern in FORBIDDEN_SMOKE_TRIGGERS:
        if re.search(pattern, triggers.group(1)):
            findings.append(f"smoke.yml: `{name}` trigger")
    if not re.search(r"(?m)^ {2}pull_request:", triggers.group(1)):
        findings.append("smoke.yml: no pull_request trigger")
    if not re.search(r"(?m)^ {2}push:\s*\n {4}branches:\s*\[main\]\s*$", triggers.group(1)):
        findings.append("smoke.yml: push is not `branches: [main]`")
    for name, pattern in PUBLISHING_PATTERNS:
        if re.search(pattern, text):
            findings.append(f"smoke.yml: publishing step ({name})")
    return findings


def _job_steps(job_block: str) -> list[str]:
    steps = re.search(r"(?ms)^ {4}steps:\s*\n(.*)", job_block)
    if steps is None:
        return []
    return re.findall(r"(?ms)^ {6}- .*?(?=^ {6}- |\Z)", steps.group(1))


def _cross_leg(text: str, job: str) -> tuple[str | None, list[str]]:
    block = _job_block(text, job)
    if block is None:
        return None, []
    entry = re.search(
        rf"(?m)^ {{10}}- leg: {re.escape(CROSS_LEG)}\s*\n(?: {{12,}}[^\n]*\n)*", block
    )
    steps = [
        CACHE_SETTING_LINE.sub("", step)
        for step in _job_steps(block)
        if CROSS_LEG_ONLY.search(step) and not any(action in step for action in CACHE_ACTIONS)
    ]
    return (entry.group(0) if entry is not None else None), steps


def _cross_leg_parity_findings(release: str, wheels: str) -> list[str]:
    release_entry, release_steps = _cross_leg(release, "build-wheel")
    wheels_entry, wheels_steps = _cross_leg(wheels, "platform-matrix")
    findings: list[str] = []
    if release_entry is None or release_entry != wheels_entry:
        findings.append(f"{CROSS_LEG} matrix entries differ: {release_entry!r} {wheels_entry!r}")
    if not release_steps:
        findings.append(f"release.yml: no step runs only on {CROSS_LEG}")
    if release_steps != wheels_steps:
        findings.append(f"{CROSS_LEG} steps differ between release.yml and wheels.yml")
    joined = "".join(release_steps)
    findings.extend(
        f"{CROSS_LEG} steps lack {fragment!r}"
        for fragment in CROSS_LEG_FRAGMENTS
        if fragment not in joined
    )
    return findings


def _cross_leg_routing_findings(where: str, text: str, job: str) -> list[str]:
    block = _job_block(text, job)
    if block is None:
        return [f"{where}: no {job} job"]
    findings: list[str] = []
    for step in _job_steps(block):
        if CROSS_LEG_ONLY.search(step):
            continue
        builds = "PyO3/maturin-action@" in step and "if: matrix.manylinux == 'auto'" not in step
        if (builds or "pip install" in step) and CROSS_LEG_EXCLUDED not in step:
            findings.append(f"{where}: a shared build or smoke step also runs on {CROSS_LEG}")
    return findings


def _release_cache_findings(text: str) -> list[str]:
    findings = [f"release.yml: cache action {action}" for action in CACHE_ACTIONS if action in text]
    findings.extend(
        f"release.yml: {line.strip()}"
        for line in CACHE_SETTING_LINE.findall(text)
        if line.strip() != 'sccache: "false"'
    )
    return findings


def _publish_findings(text: str) -> list[str]:
    findings: list[str] = []
    triggers = re.search(r"(?ms)^on:\n.*?(?=^jobs:)", text)
    if triggers is None or triggers.group(0) != MAIN_RELEASE_TRIGGERS:
        findings.append("release.yml: triggers or workflow permissions differ from main")
    publish = re.search(r"(?ms)^  publish-pypi:\s*\n.*?(?=^  \S|\Z)", text)
    if publish is None or publish.group(0) != MAIN_PUBLISH_JOB:
        findings.append("release.yml: publish-pypi differs from main")
    return findings


def test_release_matrix_names_exactly_the_five_legs() -> None:
    """pins: platform-1/C-003."""
    assert _release_findings(_RELEASE_YML.read_text(encoding="utf-8")) == []


def test_doctored_release_matrix_fails() -> None:
    """pins: platform-1/C-004."""
    text = _RELEASE_YML.read_text(encoding="utf-8")
    dropped = text.replace("          - leg: macos-arm64\n", "", 1)
    assert _release_findings(dropped) != []
    renamed = text.replace("          - leg: macos-arm64\n", "          - leg: mac-arm64\n", 1)
    assert _release_findings(renamed) != []
    runs_on = text.replace(
        "          - leg: macos-x86_64\n            runs-on: macos-latest\n",
        "          - leg: macos-x86_64\n            runs-on: macos-15-intel\n",
        1,
    )
    assert runs_on != text
    assert _release_findings(runs_on) != []
    merged_off = text.replace("          merge-multiple: true\n", "", 1)
    assert _release_findings(merged_off) != []
    appended = text.replace(
        "            runs-on: windows-latest\n",
        "            runs-on: windows-latest\n"
        "          - leg: linux-riscv64\n"
        "            runs-on: ubuntu-latest\n",
        1,
    )
    assert _release_findings(appended) != []


def test_nightly_matrix_names_the_four_new_legs_off_pull_request() -> None:
    """pins: platform-1/C-001, C-002."""
    assert _nightly_findings(_WHEELS_YML.read_text(encoding="utf-8")) == []


def test_doctored_nightly_matrix_fails() -> None:
    """pins: platform-1/C-004."""
    text = _WHEELS_YML.read_text(encoding="utf-8")
    dropped = text.replace("          - leg: windows-x86_64\n", "", 1)
    assert _nightly_findings(dropped) != []
    on_pr = text.replace(EXPECTED_MATRIX_CONDITION, "github.event_name == 'pull_request'", 1)
    assert _nightly_findings(on_pr) != []
    no_cron = text.replace("  schedule:\n    - cron:", "  weekly:\n    - cron:", 1)
    assert _nightly_findings(no_cron) != []


def test_pull_request_smoke_job_keeps_its_gate_and_host() -> None:
    """pins: platform-1/C-002."""
    assert _smoke_findings(_SMOKE_YML.read_text(encoding="utf-8")) == []


def test_smoke_workflow_has_no_tag_trigger_and_no_publishing_step() -> None:
    """pins: platform-1/C-002."""
    assert _smoke_workflow_findings(_SMOKE_YML.read_text(encoding="utf-8")) == []


def test_doctored_smoke_workflow_fails() -> None:
    """pins: platform-1/C-002."""
    text = _SMOKE_YML.read_text(encoding="utf-8")
    push = "  push:\n    branches: [main]\n"
    assert push in text
    for injected in (
        '  push:\n    branches: [main]\n    tags: ["v*"]\n',
        push + '  schedule:\n    - cron: "43 6 * * *"\n',
        push + "  workflow_dispatch:\n",
        "  push:\n    branches: [main, release]\n",
    ):
        mutated = text.replace(push, injected, 1)
        assert mutated != text
        assert _smoke_workflow_findings(mutated) != [], injected
    no_pr = text.replace("  pull_request:\n", "", 1)
    assert no_pr != text
    assert _smoke_workflow_findings(no_pr) != []
    block = _job_block(text, "build")
    assert block is not None
    for step in (
        "      - uses: pypa/gh-action-pypi-publish@76f52bc884231f62b9a034ebfe128415bbaabdfc\n",
        "      - run: maturin publish --skip-existing\n",
        "      - run: maturin upload dist/*\n",
        "      - uses: PyO3/maturin-action@e83996d129638aa358a18fbd1dfb82f0b0fb5d3b\n"
        "        with:\n          command: upload\n",
        "      - run: twine upload dist/*\n",
        "      - uses: softprops/action-gh-release@72f2c25fcb47643c292f7107632f7a47c1df5cd8\n",
        "      - run: gh release create v0 dist/*\n",
    ):
        mutated = text.replace(block, block + step, 1)
        assert mutated != text
        assert _smoke_workflow_findings(mutated) != [], step


def test_doctored_smoke_gate_fails() -> None:
    """pins: platform-1/C-002."""
    text = _SMOKE_YML.read_text(encoding="utf-8")
    block = _job_block(text, "smoke")
    assert block is not None
    condition = re.search(r"(?m)^ {4}if:\s*(.+?)\s*$", block)
    assert condition is not None
    current = condition.group(0) + "\n"
    for form in ADMITTED_SMOKE_CONDITIONS:
        admitted = text.replace(block, block.replace(current, f"    if: {form}\n", 1), 1)
        assert _smoke_findings(admitted) == [], form
    for doctored in (
        "always()",
        "github.event_name == 'pull_request'",
        "always() || (github.event_name == 'pull_request' || github.ref == 'refs/heads/main')",
        "!cancelled() && (github.event_name == 'pull_request' || github.ref == 'refs/heads/main')",
    ):
        mutated = text.replace(block, block.replace(current, f"    if: {doctored}\n", 1), 1)
        assert mutated != text
        assert _smoke_findings(mutated) != [], doctored
    ungated = text.replace(block, block.replace(current, "", 1), 1)
    assert ungated != text
    assert _smoke_findings(ungated) != []
    rehosted = text.replace(
        block,
        block.replace("    runs-on: ubuntu-latest\n", "    runs-on: macos-latest\n", 1),
        1,
    )
    assert rehosted != text
    assert _smoke_findings(rehosted) != []


def test_release_doc_lists_the_five_wheels() -> None:
    """pins: platform-1/C-005."""
    doc = _RELEASE_DOC.read_text(encoding="utf-8")
    for token in EXPECTED_RELEASE_LEGS:
        assert token in doc, token


def test_platform_1_dispatch_runs_are_not_cancelled_by_pushes() -> None:
    """The wheels concurrency group keys on the event: a push never cancels a matrix run."""
    text = (_REPO / ".github" / "workflows" / "wheels.yml").read_text(encoding="utf-8")
    assert "group: wheels-${{ github.workflow }}-${{ github.event_name }}-${{ github.ref }}" in text


def test_cross_built_x86_64_leg_is_the_same_in_both_workflows() -> None:
    release = _RELEASE_YML.read_text(encoding="utf-8")
    wheels = _WHEELS_YML.read_text(encoding="utf-8")
    assert _cross_leg_parity_findings(release, wheels) == []
    assert _cross_leg_routing_findings("release.yml", release, "build-wheel") == []
    assert _cross_leg_routing_findings("wheels.yml", wheels, "platform-matrix") == []
    assert _release_cache_findings(release) == []


def test_doctored_cross_leg_fails() -> None:
    release = _RELEASE_YML.read_text(encoding="utf-8")
    wheels = _WHEELS_YML.read_text(encoding="utf-8")
    entry = "          - leg: macos-x86_64\n            runs-on: macos-latest\n"
    for old, new in (
        (entry, "          - leg: macos-x86_64\n            runs-on: macos-15-intel\n"),
        (entry, entry + "            target: x86_64-apple-darwin\n"),
        ("          target: x86_64-apple-darwin\n", "          target: aarch64-apple-darwin\n"),
        ('MACOSX_DEPLOYMENT_TARGET: "10.12"\n', 'MACOSX_DEPLOYMENT_TARGET: "11.0"\n'),
        ('TARGET: "10.12"\n', 'TARGET: "10.12"\n          CMAKE_OSX_ARCHITECTURES: arm64\n'),
        (
            "          target: x86_64-apple-darwin\n          args: --release --out dist\n",
            "          target: x86_64-apple-darwin\n          args: --out dist\n",
        ),
        ("          architecture: x64\n", "          architecture: arm64\n"),
        ('          assert machine == "x86_64", machine\n', ""),
        ("FROM range(100000)", "FROM range(10)"),
    ):
        mutated = wheels.replace(old, new, 1)
        assert mutated != wheels, old
        assert _cross_leg_parity_findings(release, mutated) != [], old
    rosetta = re.search(r"(?ms)^      - name: Rosetta 2 for the .*?(?=^      - )", wheels)
    assert rosetta is not None
    assert _cross_leg_parity_findings(release, wheels.replace(rosetta.group(0), "", 1)) != []
    for old in ('          assert machine == "x86_64", machine\n', "          architecture: x64\n"):
        both = (release.replace(old, "", 1), wheels.replace(old, "", 1))
        assert both != (release, wheels), old
        assert _cross_leg_parity_findings(*both) != [], old


def test_cross_leg_cache_settings_are_the_only_admitted_difference() -> None:
    release = _RELEASE_YML.read_text(encoding="utf-8")
    wheels = _WHEELS_YML.read_text(encoding="utf-8")
    cache_step = (
        "      - uses: Swatinem/rust-cache@d1527c8f67ef9af357290475d4af4b0fab8f12e0\n"
        "        if: matrix.leg == 'macos-x86_64'\n"
        "        with:\n"
        "          shared-key: wheel-macos-x86_64\n"
    )
    for text, after in (
        (wheels, "      - name: macos-x86_64 wheel filename"),
        (release, "      - name: tag/version consistency"),
    ):
        sccache_on = text.replace(
            f'          sccache: "false"\n{after}', f'          sccache: "true"\n{after}', 1
        )
        for workflow in (sccache_on, text + cache_step):
            assert workflow != text, after
            if text is wheels:
                assert _cross_leg_parity_findings(release, workflow) == [], after
            else:
                assert _cross_leg_parity_findings(workflow, wheels) == [], after
                assert _release_cache_findings(workflow) != [], after


def test_doctored_cross_leg_routing_fails() -> None:
    for path, job in ((_RELEASE_YML, "build-wheel"), (_WHEELS_YML, "platform-matrix")):
        text = path.read_text(encoding="utf-8")
        shared_build = text.replace(
            "if: matrix.manylinux != 'auto' && matrix.leg != 'macos-x86_64'\n",
            "if: matrix.manylinux != 'auto'\n",
            1,
        )
        shared_smoke = text.replace(
            "        if: matrix.leg != 'macos-x86_64'\n        shell: bash\n",
            "        shell: bash\n",
            1,
        )
        for mutated in (shared_build, shared_smoke):
            assert mutated != text, path.name
            assert _cross_leg_routing_findings(path.name, mutated, job) != [], path.name


def test_release_publish_job_and_triggers_match_main() -> None:
    assert _publish_findings(_RELEASE_YML.read_text(encoding="utf-8")) == []


def test_doctored_publish_job_fails() -> None:
    text = _RELEASE_YML.read_text(encoding="utf-8")
    for old, new in (
        ("    environment: release\n", "    environment: staging\n"),
        ("      id-token: write\n", "      id-token: write\n      contents: write\n"),
        ("    needs: build-wheel\n", "    needs: [build-wheel, attest]\n"),
        ("          pattern: release-wheel-*\n", "          pattern: wheels-*\n"),
        ("          packages-dir: dist\n", "          packages-dir: dist\n          verbose: 1\n"),
        ('    tags: ["v*"]\n', '    tags: ["*"]\n'),
        ("permissions:\n  contents: read\n", "permissions:\n  contents: write\n"),
    ):
        mutated = text.replace(old, new, 1)
        assert mutated != text, old
        assert _publish_findings(mutated) != [], old
