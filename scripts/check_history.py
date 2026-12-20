"""Check the integrity of completed evidence independently of archive maintenance."""

from __future__ import annotations

import argparse
import re
import subprocess
import sys
from pathlib import Path

COMPLETED = "task/ledgers/completed"
ARCHIVE_DIR = "task/ledgers/archive"
FROZEN_DIRS = (COMPLETED, ARCHIVE_DIR)
BASE_REFS = ("origin/staging", "origin/main", "staging", "main")
LINK_TARGET = re.compile(r"\]\([^)\s]*\)")


def git(repo: Path, *arguments: str) -> str:
    """Run one git command in `repo` and return its stdout."""
    completed = subprocess.run(
        ["git", "-C", str(repo), *arguments], capture_output=True, check=True, text=True
    )
    return completed.stdout


def _base_commit(repo: Path, base: str | None) -> str | None:
    """Use the given reference or the local integration branch to find the merge base."""
    candidates = [base] if base else list(BASE_REFS)
    for ref in candidates:
        try:
            return git(repo, "merge-base", "HEAD", ref).strip()
        except subprocess.CalledProcessError:
            continue
    return None


def _frozen(path: str) -> bool:
    """Protect archived records while allowing index and cross-reference updates."""
    name = Path(path).name
    in_bin = any(path.startswith(d + "/") for d in FROZEN_DIRS)
    return in_bin and name != "map.md" and not name.endswith("-pins.md")


def _archived_twins(repo: Path, path: str) -> list[str]:
    """Find dated copies of a completed record in the archive."""
    if not path.startswith(COMPLETED + "/"):
        return []
    twins = sorted((repo / ARCHIVE_DIR).glob(f"*/????-??-??-{Path(path).name}"))
    return [twin.relative_to(repo).as_posix() for twin in twins]


def _beyond_repair(repo: Path, base: str, old: str, new: str) -> bool:
    """True if `new` differs from `base:old` by more than link targets or a prepended note."""
    before = LINK_TARGET.sub("]()", git(repo, "show", f"{base}:{old}"))
    after = LINK_TARGET.sub("]()", (repo / new).read_text(encoding="utf-8"))
    return not after.endswith(before)


def frozen_findings(repo: Path, base: str) -> list[str]:
    """Frozen files changed since `base` beyond a link repair or a prepended errata note.

    No rename heuristics: a `completed/` file may disappear only into its dated
    archive twin, found by name, and the twin must carry the same text.
    """
    findings: list[str] = []
    status = git(repo, "diff", "-z", "--no-renames", "--name-status", base, "--", *FROZEN_DIRS)
    fields = status.split("\0")[:-1]
    for kind, old in zip(fields[::2], fields[1::2], strict=True):
        if not _frozen(old) or kind == "A":
            continue
        homes = [old] if kind == "M" else _archived_twins(repo, old)
        if not homes:
            findings.append(f"{old}: deleted without an archived copy")
        elif all(_beyond_repair(repo, base, old, new) for new in homes):
            findings.append(
                f"{homes[-1]}: frozen ledger edited beyond a link repair or a prepended errata note"
            )
    return findings


def check_history(repo: Path, base: str | None, findings: list[str] | None = None) -> int:
    """Reject edits to completed evidence without requiring new process records."""
    if findings is None:
        findings = []
    base_commit = _base_commit(repo, base)
    if base_commit is None:
        wanted = base or " or ".join(BASE_REFS)
        print(
            f"ERROR: no base commit — {wanted} does not resolve; refuse to pass closed",
            file=sys.stderr,
        )
        return 2
    findings.extend(frozen_findings(repo, base_commit))

    if findings:
        for finding in findings:
            print(finding, file=sys.stderr)
        print(f"history: FAIL — {len(findings)} finding(s)", file=sys.stderr)
        return 1
    print("Archived evidence is intact.")
    return 0


def main() -> int:
    """Compare protected records with the integration base."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo", type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument("--base", help="base revision of the pull request or push")
    arguments = parser.parse_args()
    try:
        return check_history(arguments.repo.resolve(), arguments.base)
    except (subprocess.CalledProcessError, OSError) as error:
        print(f"ERROR: {error}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
