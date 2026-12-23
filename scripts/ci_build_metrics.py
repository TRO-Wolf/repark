"""Report compiler activity since dependency restore without modifying Cargo's invocation."""

from __future__ import annotations

import os
from pathlib import Path

REBUILD_WARNING = 10


def measure_build(target: Path, restored_ns: int) -> tuple[float, dict[str, float]]:
    """Return active build seconds and the longest completed unit per package in seconds."""
    intervals: list[tuple[int, int]] = []
    longest: dict[str, float] = {}
    for marker in target.glob("*/.fingerprint/*/invoked.timestamp"):
        start = marker.stat().st_mtime_ns
        if start < restored_ns:
            continue
        unit = marker.parent
        end = max((path.stat().st_mtime_ns for path in unit.glob("*.json")), default=0)
        if end < start:
            continue
        intervals.append((start, end))
        package = unit.name.rsplit("-", 1)[0]
        longest[package] = max(longest.get(package, 0.0), (end - start) / 1e9)

    elapsed = 0
    previous_end = 0
    for start, end in sorted(intervals):
        elapsed += max(0, end - max(previous_end, start))
        previous_end = max(previous_end, end)
    return elapsed / 1e9, longest


def main() -> None:
    """Write the cache and build measurements to the job summary and log."""
    marker = Path(os.environ["RUNNER_TEMP"]) / "repark-cache-restored"
    target = Path(os.environ.get("CARGO_TARGET_DIR", "target"))
    seconds, packages = measure_build(target, marker.stat().st_mtime_ns)
    workspace = {path.parent.name for path in Path("crates").glob("*/Cargo.toml")}
    dependencies = len(packages.keys() - workspace)
    exact = os.environ.get("CACHE_HIT") == "true"
    memory = os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES") / 2**30
    summary = (
        "### Rust build\n\n"
        "| Exact cache hit | Active build time | Packages | External | CPUs | RAM |\n"
        "|---|---:|---:|---:|---:|---:|\n"
        f"| {'Yes' if exact else 'No'} | {seconds:.1f} s | {len(packages)} | {dependencies} "
        f"| {len(os.sched_getaffinity(0))} | {memory:.1f} GiB |\n"
    )
    if packages:
        summary += "\nLongest completed Cargo unit per package (intervals can overlap)\n\n"
        summary += "| Package | Duration |\n|---|---:|\n"
        for package in sorted(packages, key=lambda name: (-packages[name], name))[:5]:
            summary += f"| `{package}` | {packages[package]:.1f} s |\n"
    print(summary)
    with Path(os.environ["GITHUB_STEP_SUMMARY"]).open("a", encoding="utf-8") as output:
        output.write(summary)
    if not packages:
        print("::warning::No Cargo units measured. Check the build and fingerprint layout.")
    elif exact and dependencies >= REBUILD_WARNING:
        print(f"::warning::Rebuilt {dependencies} external packages after an exact Rust cache hit.")


if __name__ == "__main__":
    main()
