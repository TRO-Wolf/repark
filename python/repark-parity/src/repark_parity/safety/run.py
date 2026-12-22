"""Batch execution with independent candidate processes and one local Spark driver."""

from __future__ import annotations

import hashlib
import multiprocessing
import os
import subprocess
import sys
import time
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path
from typing import Any

from repark_parity.icematrix.runner import spark_session
from repark_parity.scoreboard.launch import THREAD_LIMITS

from .corpus import JAR_DIGEST, Case, Record, group_cases
from .engine import inspect_writes, run_group

type Batch = list[tuple[int, list[Case]]]


def file_digest(path: Path) -> str:
    """Compute the SHA-256 of an input artifact."""
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def install_wheel(wheel: Path, package: Path) -> str:
    """Install one wheel offline into a private directory and return its SHA-256."""
    if not wheel.name.startswith("repark-") or wheel.suffix != ".whl":
        raise ValueError("Supply a repark wheel using WHEEL=/path/to/repark-....whl")
    digest = file_digest(wheel)
    subprocess.run(
        [
            "uv",
            "pip",
            "install",
            "--offline",
            "--no-config",
            "--cache-dir",
            str(Path(os.environ.get("SAFETY_CACHE", package.parent / "cache")) / digest),
            "--link-mode",
            "copy",
            "--no-index",
            "--no-deps",
            "--python",
            sys.executable,
            "--target",
            str(package),
            str(wheel),
        ],
        check=True,
    )
    if digest != file_digest(wheel):
        raise ValueError("Wheel changed during installation")
    return digest


def _worker(batch: Batch, package: Path, warehouse: Path) -> dict[str, Record]:
    sys.path.insert(0, str(package))
    import repark
    from repark import _native

    for module in (repark, _native):
        if not Path(module.__file__).resolve().is_relative_to(package):
            raise RuntimeError(f"Wrong package loaded: {module.__file__}")
    session = (
        repark.ReparkSession.builder.appName("m0-safety")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.caseSensitive", "false")
        .config("spark.sql.catalog.hc.type", "hadoop")
        .config("spark.sql.catalog.hc.warehouse", str(warehouse))
        .config("repark.sql.allowCreateFormatVersion3", "true")
        .getOrCreate()
    )
    try:
        return _run_batch(batch, session, warehouse, False)
    finally:
        session.stop()


def _run_batch(batch: Batch, session: Any, warehouse: Path, oracle: bool) -> dict[str, Record]:
    answers = {}
    for number, group in batch:
        try:
            answers.update(run_group(session, warehouse, f"c{number}", group, oracle))
        except Exception as exc:
            raise RuntimeError(f"Fixture or validation error in {group[0].key}: {exc}") from exc
    return answers


def pinned_spark(root: Path, warehouse: Path) -> Any:
    """Start Spark on one core with the pinned runtime and the candidate's warehouse as `rp`."""
    import pyspark

    if pyspark.__version__ != "4.1.2":
        raise ValueError("Require pyspark==4.1.2")
    jar = Path(os.environ["SPARK_ICEBERG_JAR"])
    if file_digest(jar) != JAR_DIGEST:
        raise ValueError("Expected pinned Iceberg Spark runtime 4.1_2.13-1.11.0.jar")
    session = spark_session(root, str(jar))
    if session.version != "4.1.2":
        raise ValueError("Spark runtime version mismatch")
    session.conf.set("spark.sql.catalog.rp", "org.apache.iceberg.spark.SparkCatalog")
    session.conf.set("spark.sql.catalog.rp.type", "hadoop")
    session.conf.set("spark.sql.catalog.rp.warehouse", str(warehouse))
    session.conf.set("spark.sql.catalog.rp.cache-enabled", "false")
    return session


def execute(
    cases: list[Case],
    wheel: Path,
    root: Path,
    workers: int,
    live: bool,
    reuse: bool,
    report: Record,
) -> tuple[dict[str, Record], dict[str, Record]]:
    """Execute all selected cases and read every attempted write with Spark."""
    start = time.perf_counter()
    package = root / "candidate"
    warehouse = root / "tables"
    report["wheel_sha256"] = install_wheel(wheel, package)
    report["install_s"] = round(time.perf_counter() - start, 3)
    groups = list(enumerate(group_cases(cases, reuse)))
    jobs = min(workers, len(groups))
    report.update(workers=jobs, groups=len(groups))
    os.environ.update(THREAD_LIMITS)
    spark = None
    observed = {}
    reference = {}
    try:
        with ProcessPoolExecutor(
            max_workers=jobs, mp_context=multiprocessing.get_context("spawn")
        ) as pool:
            tasks = [pool.submit(_worker, groups[i::jobs], package, warehouse) for i in range(jobs)]
            if live or any(c.target for c in cases):
                spark = pinned_spark(root, warehouse)
            if live:
                reference = _run_batch(groups, spark, root / "hc", True)
                inspect_writes(spark, "hc", cases, reference)
            for task in tasks:
                observed.update(task.result())
        report["execution_s"] = round(time.perf_counter() - start, 3)
        inspect_writes(spark, "rp", cases, observed)
        return observed, reference
    finally:
        if spark is not None:
            spark.stop()
