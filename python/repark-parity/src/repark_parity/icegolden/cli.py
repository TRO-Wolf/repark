from __future__ import annotations

import argparse
import logging
import tempfile
import time
from collections.abc import Collection
from contextlib import chdir
from pathlib import Path

from repark_parity.safety.cli import choose_workers
from repark_parity.safety.corpus import JAR_DIGEST
from repark_parity.safety.run import install_wheel

from . import store
from .compare import LEVELS, compare, reduce, report
from .decode import Record
from .record import record_spark, record_wheel

LOGGER = logging.getLogger(__name__)
ENGINES = ("repark", "spark")


def findings(content: Record) -> list[str]:
    """Return every point at which stored files, metadata and engine reads disagreed."""
    return [
        f"{name} step {number}: {text}"
        for name, steps in content["tables"].items()
        for number, step in enumerate(steps)
        for text in step.get("findings", [])
    ]


def _record(args: argparse.Namespace) -> tuple[Record, Record]:
    only = tuple(args.only.split(",")) if args.only else ()
    about: Record = {"engine": args.engine, "commit": args.commit}
    started = time.perf_counter()
    with tempfile.TemporaryDirectory(prefix="golden-") as folder, chdir(folder):
        root = Path(folder).resolve()
        if args.engine == "spark":
            about |= {"spark_version": "4.1.2", "iceberg_version": "1.11.0"}
            about["iceberg_jar_sha256"] = JAR_DIGEST
            content = record_spark(root / "tables", only)
        else:
            about |= {"wheel": args.wheel.name}
            about["wheel_sha256"] = install_wheel(args.wheel, root / "candidate")
            content = record_wheel(root / "candidate", root / "tables", args.workers, only)
    steps = sum(len(item) for item in content["tables"].values())
    LOGGER.info(
        "Recorded %d tables and %d steps in %.1fs",
        len(content["tables"]),
        steps,
        time.perf_counter() - started,
    )
    for line in findings(content):
        LOGGER.warning("Inconsistent: %s", line)
    return about, content


def _show(title: str, left: Record, right: Record, level: str) -> int:
    found = compare(left, right, level)
    for line in report(found):
        LOGGER.info("%s", line)
    if not found:
        LOGGER.info("%s: EQUAL (%s)", title, level)
        return 0
    tables = {item.table for item in found}
    LOGGER.info("%s: DIFFERENT, %d steps in %d tables (%s)", title, len(found), len(tables), level)
    return 1


def _check(content: Record, level: str) -> int:
    names = content["tables"].keys()
    reference = store.read_committed("spark")[1]
    shared = names & reference["tables"].keys()
    if shared:
        _show("Spark", _subset(reference, shared), _subset(content, shared), "logical")
    return _show("Baseline", _subset(store.read_committed("staging")[1], names), content, level)


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m repark_parity.icegolden")
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("record", "check"):
        command = commands.add_parser(name)
        command.add_argument("--wheel", type=lambda text: Path(text).resolve())
        command.add_argument("--engine", choices=ENGINES, default="repark")
        command.add_argument("--commit", default="")
        command.add_argument("--only", default="")
        command.add_argument("--workers", type=int, choices=range(1, 9), default=choose_workers())
        command.add_argument("--out", type=lambda text: Path(text).resolve())
        if name == "check":
            command.add_argument("--level", choices=LEVELS, default="exact")
        else:
            command.add_argument("--baseline", action="store_true")
    command = commands.add_parser("compare")
    command.add_argument("left", type=Path)
    command.add_argument("right", type=Path)
    command.add_argument("--level", choices=LEVELS, default="exact")
    command.add_argument("--common", action="store_true")
    return parser


def _subset(content: Record, tables: Collection[str]) -> Record:
    kept = {name: steps for name, steps in content["tables"].items() if name in tables}
    return {**content, "tables": kept}


def main() -> int:
    """Record a wheel, compare two recordings, or check a wheel against the baseline."""
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    parser = _parser()
    args = parser.parse_args()
    if args.command == "compare":
        left, right = store.read(args.left)[1], store.read(args.right)[1]
        if args.common:
            both = left["tables"].keys() & right["tables"].keys()
            left, right = _subset(left, both), _subset(right, both)
        return _show("Recordings", left, right, args.level)
    if (args.engine == "repark") != bool(args.wheel):
        parser.error("Give --wheel for RePark and only for RePark")
    if args.command == "record" and args.baseline == bool(args.out):
        parser.error("Give either --out or --baseline")
    if args.command == "record" and args.baseline and args.only:
        parser.error("A committed recording holds the whole script")
    about, content = _record(args)
    if args.out:
        store.write(args.out, content, about)
    if args.command == "check":
        return _check(content, args.level)
    if args.baseline:
        if findings(content):
            LOGGER.error("A committed recording cannot hold inconsistent files")
            return 1
        if args.engine == "spark":
            store.write_committed("spark", reduce(content), about)
        else:
            store.write_committed("staging", content, about)
    return 0
