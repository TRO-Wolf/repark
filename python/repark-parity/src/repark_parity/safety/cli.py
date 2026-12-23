"""Run the M0 corpus from a checkout, never from an implicitly installed candidate."""

from __future__ import annotations

import argparse
import json
import logging
import os
import subprocess
import tempfile
import time
from contextlib import chdir
from pathlib import Path

from .corpus import CASE_COUNT, DIGEST, INTEGER, JAR_DIGEST, ROOT, Case, Record, load_cases
from .run import execute
from .verdict import evaluate

LOG = logging.getLogger(__name__)
GROUPING = {"f1", "f2", "f3", "chain", "grouping", "xor"}
COVERAGE = {
    "python/repark/tests/types/test_integer_negation_parity.py": {INTEGER},
    "python/repark/tests/writes/test_ice_wap_branch_1.py": {"refs"},
    "python/repark/tests/writes/test_standard_grouping_keys.py": GROUPING,
    "python/repark-parity/bench/writepath/probe_grouping_sets.py": GROUPING,
}


def affected(paths: list[str]) -> set[str] | None:
    """Only narrow known, isolated changes. Unknown and empty diffs run everything."""
    families: set[str] = set()
    for path in paths:
        if path not in COVERAGE:
            return None
        families.update(COVERAGE[path])
    return families or None


def _changes(base: str) -> list[str]:
    try:
        result = subprocess.check_output(
            ["git", "diff", "--no-renames", "--name-only", "-z", "--end-of-options", base, "--"],
            cwd=ROOT,
        )
        result += subprocess.check_output(
            ["git", "ls-files", "--others", "--exclude-standard", "-z"], cwd=ROOT
        )
    except (subprocess.CalledProcessError, OSError):
        LOG.warning("No usable diff. Running the full suite.")
        return []
    return [os.fsdecode(x) for x in result.split(b"\0") if x]


def select_cases(mode: str, case: str, family: str, base: str) -> list[Case]:
    """Keep selection explicit and refuse to silently downgrade full live qualification."""
    if sum((bool(case), bool(family), mode in {"live", "affected"})) > 1:
        raise ValueError("Choose one of CASE, FAMILY, MODE=affected or MODE=live")
    cases = load_cases()
    if case:
        cases = [r for r in cases if r.key == case]
    elif family:
        cases = [r for r in cases if r.family == family]
    elif mode == "affected" and (families := affected(_changes(base))):
        cases = [r for r in cases if r.family in families]
    if not cases:
        raise ValueError("No cases matched the selector")
    return cases


def choose_workers() -> int:
    """Keep small machines conservative and cap parallelism on large hosts."""
    cpus = len(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else os.cpu_count()
    return max(1, min(4, (cpus or 1) // 2))


def main() -> int:
    """Write a fresh machine-readable report and fail on drift or missing evidence."""
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--wheel", type=Path, required=True)
    parser.add_argument("--mode", choices=("full", "live", "affected"), default="full")
    parser.add_argument("--base", default="origin/staging")
    parser.add_argument("--case", default="")
    parser.add_argument("--family", default="")
    parser.add_argument("--workers", type=int, choices=range(1, 9), default=choose_workers())
    parser.add_argument("--report", type=Path, default=Path("safety-report.json"))
    parser.add_argument("--no-reuse", action="store_true")
    args = parser.parse_args()
    start = time.perf_counter()
    wheel = args.wheel.resolve()
    report: Record = {
        "passed": False,
        "mode": "case" if args.case else "family" if args.family else args.mode,
        "spark_version": "4.1.2",
        "iceberg_version": "1.11.0",
        "iceberg_jar_sha256": JAR_DIGEST,
        "wheel": wheel.name,
        "corpus_sha256": DIGEST,
        "reuse": not args.no_reuse,
    }
    try:
        cases = select_cases(args.mode, args.case, args.family, args.base)
        report.update(selected=len(cases), complete_suite=len(cases) == CASE_COUNT)
        LOG.info("M0 %s: %d cases on %s", args.mode, len(cases), wheel.name)
        with tempfile.TemporaryDirectory(prefix="m0-") as temp, chdir(temp):
            observed, live = execute(
                cases,
                wheel,
                Path(temp).resolve(),
                args.workers,
                args.mode == "live",
                not args.no_reuse,
                report,
            )
        report.update(evaluate(cases, observed, live if args.mode == "live" else None))
    except Exception as exc:
        LOG.exception("Qualification incomplete")
        report["error"] = str(exc)
    report["elapsed_s"] = round(time.perf_counter() - start, 3)
    path = args.report
    path.parent.mkdir(exist_ok=True, parents=True)
    with tempfile.NamedTemporaryFile(mode="w", dir=path.parent, delete=False) as f:
        json.dump(report, f, indent=2)
        f.write("\n")
    Path(f.name).replace(path)
    LOG.info(
        "%s in %.2fs %s — %s",
        "PASS" if report["passed"] else "FAIL",
        report["elapsed_s"],
        report.get("counts", {}),
        path,
    )
    for item in report.get("differences_from_spark", []):
        LOG.warning("Differs from Spark: %s (%s)", item["id"], "; ".join(item["reasons"]))
    for key in report.get("failures", [])[:10]:
        LOG.error("Reproduce with CASE=%s", key)
    return 0 if report["passed"] else 1
