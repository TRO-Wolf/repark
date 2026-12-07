from __future__ import annotations

import argparse
import os
import re
import stat
import subprocess
import sys
from pathlib import Path

ALLOWLIST_PATH = "scripts/docs_links_allowlist.txt"
LEDGERS_PREFIX = "task/ledgers/"
ROADMAP_PREFIX = "task/roadmap/"
HISTORY_PREFIX = "docs/history/"
EXTERNAL_PREFIXES = ("http://", "https://", "mailto:", "ftp://")
DESCRIPTION = (
    "Check every tracked markdown file: each relative link resolves to a tracked file, an"
    " anchor matches the target's GitHub-style heading slug, and docs: evidence cells under"
    " task/ledgers follow the same rule. Exit 0 clean, 1 findings, 2 environment error."
)
MISSING = "does not exist"
UNTRACKED = "exists but is not tracked"
ESCAPED = "resolves outside the repository"
UNCLOSED = "unclosed fenced code block"

LINK_PATTERN = re.compile(
    r"\[[^\]]*\]\(\s*(<[^<>]*>|(?:[^()\s]|\([^()]*\))*)(?:\s+\"[^\"]*\")?\s*\)"
)
CODE_SPAN_PATTERN = re.compile(r"`[^`]*`")
FENCE_PATTERN = re.compile(r"^ {0,3}(?:```|~~~)")
HEADING_PATTERN = re.compile(r"^\s{0,3}#{1,6}\s+(.+?)\s*#*\s*$")
HEADING_LINK_PATTERN = re.compile(r"!?\[([^\]]*)\]\([^()]*\)")
DOCS_CELL_PATTERN = re.compile(r"(?<![\w./-])docs:\s*([^\s|`]+)")
ALLOWLIST_ENTRY = re.compile(r"[^\s:]+:\S+")
_LINKS: dict[str, bool] = {}
_TARGETS: dict[str, tuple[bool, bool]] = {}
_CANONICAL: dict[str, bool] = {}


def tracked_paths(repo: Path) -> list[str]:
    """Every path git tracks, repo-relative posix, sorted."""
    completed = subprocess.run(
        ["git", "-C", str(repo), "ls-files", "-z"], capture_output=True, check=True, text=True
    )
    return sorted(entry for entry in completed.stdout.split("\0") if entry)


def load_allowlist(repo: Path) -> frozenset[str]:
    """The seeded path:link entries; blank lines and #-prefixed header lines are ignored."""
    path = repo / ALLOWLIST_PATH
    if not path.exists():
        return frozenset()
    entries: set[str] = set()
    for number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
        entry = line.strip()
        if not entry or entry.startswith("#"):
            continue
        if ALLOWLIST_ENTRY.fullmatch(entry) is None:
            raise ValueError(f"{ALLOWLIST_PATH}:{number}: malformed allowlist entry {entry!r}")
        entries.add(entry)
    return frozenset(entries)


def slug_text(text: str) -> str:
    """The GitHub heading slug: lower-case, spaces to hyphens, punctuation dropped."""
    parts: list[str] = []
    for char in text.lower():
        if char.isspace():
            parts.append("-")
        elif char.isalnum() or char in "-_":
            parts.append(char)
    return "".join(parts)


def heading_anchors(path: Path) -> frozenset[str]:
    """Every GitHub anchor of the file's ATX headings outside fenced blocks, duplicates suffixed."""
    anchors: set[str] = set()
    counts: dict[str, int] = {}
    in_fence = False
    for line in path.read_text(encoding="utf-8").splitlines():
        if FENCE_PATTERN.match(line):
            in_fence = not in_fence
            continue
        if in_fence:
            continue
        match = HEADING_PATTERN.match(line)
        if match is None:
            continue
        slug = slug_text(HEADING_LINK_PATTERN.sub(r"\1", match.group(1)))
        seen = counts.get(slug, 0)
        final = slug if seen == 0 else f"{slug}-{seen}"
        while final in anchors:
            seen += 1
            final = f"{slug}-{seen}"
        counts[slug] = seen + 1
        anchors.add(final)
    return frozenset(anchors)


def resolve_target(repo: Path, base: Path, local: str) -> tuple[str | None, bool, bool]:
    """The target's repo-relative posix path, whether it exists, whether it is a directory."""
    resolved = (base / local).resolve()
    try:
        relative = resolved.relative_to(repo.resolve()).as_posix()
    except ValueError:
        return None, False, False
    return relative, resolved.exists(), resolved.is_dir()


def _is_link(absolute: str) -> bool:
    if absolute not in _LINKS:
        try:
            _LINKS[absolute] = stat.S_ISLNK(Path(absolute).lstat().st_mode)
        except OSError:
            _LINKS[absolute] = False
    return _LINKS[absolute]


def _is_canonical(root: str) -> bool:
    if root not in _CANONICAL:
        _CANONICAL[root] = root != "/" and os.path.realpath(root) == root
    return _CANONICAL[root]


def _resolve_cached(repo: Path, base: Path, local: str) -> tuple[str | None, bool, bool]:
    root, start = str(repo), str(base)
    if (
        "\0" in local
        or local.startswith("/")
        or not _is_canonical(root)
        or not (start == root or start.startswith(f"{root}/"))
    ):
        return resolve_target(repo, base, local)
    parts: list[str] = []
    for name in f"{start[len(root) :]}/{local}".split("/"):
        if not name or name == ".":
            continue
        if name == "..":
            if not parts:
                return resolve_target(repo, base, local)
            parts.pop()
            continue
        parts.append(name)
        if _is_link(f"{root}/{'/'.join(parts)}"):
            return resolve_target(repo, base, local)
    absolute = f"{root}/{'/'.join(parts)}" if parts else root
    if absolute not in _TARGETS:
        _TARGETS[absolute] = (Path(absolute).exists(), Path(absolute).is_dir())
    exists, is_directory = _TARGETS[absolute]
    return "/".join(parts) or ".", exists, is_directory


def local_target(target: str) -> str:
    """The on-disk part of a link target: angle brackets and title stripped."""
    cleaned = target.strip()
    if cleaned.startswith("<") and cleaned.endswith(">"):
        cleaned = cleaned[1:-1].strip()
    else:
        cleaned = cleaned.split(" ", 1)[0]
    return cleaned


def _is_tracked_target(
    relative: str, is_directory: bool, tracked: frozenset[str], directories: frozenset[str]
) -> bool:
    """Whether git tracks the target: a file by name, a directory by anything beneath it."""
    if not is_directory:
        return relative in tracked
    return relative in directories


def _tracked_directories(tracked_list: list[str]) -> frozenset[str]:
    return frozenset(
        entry[:index] for entry in tracked_list for index, char in enumerate(entry) if char == "/"
    )


def scan_file(
    repo: Path,
    relative: str,
    tracked: frozenset[str],
    directories: frozenset[str],
    anchors: dict[str, frozenset[str]],
) -> tuple[list[tuple[int, str, str]], int]:
    """(line, raw target, reason) findings for one tracked markdown file, and links checked."""
    findings: list[tuple[int, str, str]] = []
    checked = 0
    source = repo / relative
    in_fence = False
    fence_open = 0
    fence_text = ""
    for number, line in enumerate(source.read_text(encoding="utf-8").splitlines(), 1):
        if FENCE_PATTERN.match(line):
            in_fence = not in_fence
            if in_fence:
                fence_open = number
                fence_text = line.strip()
            continue
        if in_fence:
            continue
        stripped = CODE_SPAN_PATTERN.sub("", line)
        for raw in LINK_PATTERN.findall(stripped):
            local = local_target(raw)
            fragment = ""
            if "#" in local:
                local, fragment = local.split("#", 1)
            if not local:
                if fragment:
                    checked += 1
                    if relative not in anchors:
                        anchors[relative] = heading_anchors(source)
                    if fragment not in anchors[relative]:
                        findings.append(
                            (number, raw, f"anchor #{fragment} does not match a heading")
                        )
                continue
            if local.startswith("/") or local.lower().startswith(EXTERNAL_PREFIXES):
                continue
            checked += 1
            posix, exists, is_directory = _resolve_cached(repo, source.parent, local)
            if posix is None:
                findings.append((number, raw, ESCAPED))
                continue
            if not exists:
                if relative.startswith(HISTORY_PREFIX) and (
                    posix.startswith(LEDGERS_PREFIX) or posix.startswith(ROADMAP_PREFIX)
                ):
                    continue
                findings.append((number, raw, MISSING))
                continue
            if not _is_tracked_target(posix, is_directory, tracked, directories):
                findings.append((number, raw, UNTRACKED))
                continue
            if fragment and posix.endswith(".md"):
                if posix not in anchors:
                    anchors[posix] = heading_anchors(repo / posix)
                if fragment not in anchors[posix]:
                    findings.append((number, raw, f"anchor #{fragment} does not match a heading"))
        if relative.startswith(LEDGERS_PREFIX) and stripped.lstrip().startswith("|"):
            for match in DOCS_CELL_PATTERN.finditer(stripped):
                token = match.group(1).rstrip(".,;:!?")
                if "<" in token or ">" in token:
                    continue
                checked += 1
                local, fragment = token.partition("#")[0], token.partition("#")[2]
                posix, exists, is_directory = _resolve_cached(repo, repo, local)
                if posix is None:
                    findings.append((number, token, ESCAPED))
                    continue
                if not exists:
                    findings.append((number, token, MISSING))
                    continue
                if not _is_tracked_target(posix, is_directory, tracked, directories):
                    findings.append((number, token, UNTRACKED))
                    continue
                if fragment and posix.endswith(".md"):
                    if posix not in anchors:
                        anchors[posix] = heading_anchors(repo / posix)
                    if fragment not in anchors[posix]:
                        findings.append(
                            (number, token, f"anchor #{fragment} does not match a heading")
                        )
    if in_fence:
        findings.append((fence_open, fence_text, UNCLOSED))
    return findings, checked


def run(repo: Path) -> int:
    """Exit 0 with the counts of files and links checked, 1 with one line per finding."""
    try:
        allowlist = load_allowlist(repo)
        tracked_list = tracked_paths(repo)
        tracked = frozenset(tracked_list)
        directories = _tracked_directories(tracked_list)
        documents = [path for path in tracked_list if path.endswith(".md")]
        anchors: dict[str, frozenset[str]] = {}
        broken: list[str] = []
        matched: set[str] = set()
        checked = 0
        for relative in documents:
            findings, links = scan_file(repo, relative, tracked, directories, anchors)
            checked += links
            for number, raw, reason in findings:
                key = f"{relative}:{raw}"
                if key in allowlist:
                    matched.add(key)
                    continue
                broken.append(f"{relative}:{number}: {raw} -> {reason}")
        stale = [
            f"{ALLOWLIST_PATH}: stale entry {entry} — the link is no longer broken; remove this row"
            for entry in sorted(allowlist - matched)
        ]
    except (subprocess.CalledProcessError, OSError, UnicodeDecodeError, ValueError) as error:
        print(f"ERROR: {error}", file=sys.stderr)
        return 2
    if broken or stale:
        for line in broken:
            print(line, file=sys.stderr)
        for line in stale:
            print(line, file=sys.stderr)
        print(
            f"docs-links: FAIL — {len(broken)} broken link(s), "
            f"{len(stale)} stale allowlist entr{'y' if len(stale) == 1 else 'ies'}",
            file=sys.stderr,
        )
        return 1
    print(f"docs-links: {len(documents)} files, {checked} links checked — clean")
    return 0


def main() -> int:
    """CLI entry point; --repo is a hidden override the provocation tests use."""
    parser = argparse.ArgumentParser(prog="check_docs_links.py", description=DESCRIPTION)
    parser.add_argument(
        "--repo", type=Path, default=Path(__file__).resolve().parent.parent, help=argparse.SUPPRESS
    )
    arguments = parser.parse_args()
    return run(arguments.repo.resolve())


if __name__ == "__main__":
    sys.exit(main())
