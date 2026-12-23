from __future__ import annotations

import argparse
import json
import logging
import os
from collections.abc import Sequence
from pathlib import Path

from repark_parity.icematrix.cells import FAMILIES, load_cells, source_digest
from repark_parity.icematrix.corpus import check_corpus, ingest
from repark_parity.icematrix.runner import ENGINES, run_families
from repark_parity.icematrix.service_verdict import judge_all, render_judgements
from repark_parity.icematrix.services import KINDS, run_service_families
from repark_parity.icematrix.store import (
    OVERRIDES,
    SPARK_ANSWERS,
    file_digest,
    read_answers,
    read_json,
    read_overrides,
    write_checksums,
    write_json,
    write_text,
)
from repark_parity.icematrix.summary import (
    agree,
    compare_matrices,
    render_comparison,
    render_summary,
)
from repark_parity.icematrix.verdict import REGISTRY_PATH, build_matrix, check_bound, read_registry

LOGGER = logging.getLogger("repark_parity.icematrix")
LOCAL = "local"


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m repark_parity.icematrix")
    commands = parser.add_subparsers(dest="command", required=True)
    run = commands.add_parser("run", help="run cells on one engine and write its answers")
    run.add_argument("--engine", choices=ENGINES, required=True)
    run.add_argument("--families", nargs="+", choices=FAMILIES, default=list(FAMILIES))
    run.add_argument("--out", type=Path, required=True, help="new JSON-lines answer file")
    run.add_argument(
        "--root", type=Path, required=True, help="scratch root; tables go under <root>/wh"
    )
    run.add_argument("--only", default="", help="comma-separated cell ids or groups")
    run.add_argument(
        "--catalog",
        choices=(LOCAL, *KINDS),
        default=LOCAL,
        help="local catalogs, or a service's client on the local stand-in",
    )
    run.add_argument("--iceberg-jar", default=os.environ.get("SPARK_ICEBERG_JAR"))
    compare = commands.add_parser("compare", help="classify every cell into a new matrix file")
    compare.add_argument("--repark", type=Path, nargs="+", required=True)
    compare.add_argument("--spark", type=Path, nargs="+", default=[SPARK_ANSWERS])
    compare.add_argument("--registry", type=Path, default=REGISTRY_PATH)
    compare.add_argument("--overrides", type=Path, default=OVERRIDES)
    compare.add_argument(
        "--out", type=Path, required=True, help="new matrix file, .json or .json.gz"
    )
    compare.add_argument("--markdown", type=Path, help="also write the summary here")
    compare.add_argument("--date", required=True, help="UTC date of the RePark answers")
    compare.add_argument("--commit", required=True, help="RePark commit the package was built from")
    compare.add_argument("--profile", required=True, help="package build profile")
    judged = commands.add_parser("judge", help="compare a service's answers with the local ones")
    judged.add_argument("--catalog", choices=tuple(KINDS), required=True)
    judged.add_argument("--local", type=Path, nargs="+", required=True)
    judged.add_argument("--service", type=Path, nargs="+", required=True)
    summary = commands.add_parser("summary", help="print a matrix's counts, percentages and splits")
    summary.add_argument("matrix", type=Path)
    diff = commands.add_parser("diff", help="compare two matrices cell by cell")
    diff.add_argument("base", type=Path)
    diff.add_argument("head", type=Path)
    pair = commands.add_parser("agree", help="compare two answer sets of one engine cell by cell")
    pair.add_argument("left", type=Path)
    pair.add_argument("right", type=Path)
    pair.add_argument("--families", nargs="+", choices=FAMILIES, default=list(FAMILIES))
    cells = commands.add_parser("cells", help="list the cells of some families")
    cells.add_argument("--families", nargs="+", choices=FAMILIES, default=list(FAMILIES))
    commands.add_parser(
        "check-corpus", help="verify the stored cells, answers, overrides, matrices"
    )
    store = commands.add_parser(
        "ingest", help="store a whole Spark recording as the committed answers"
    )
    store.add_argument("answers", type=Path, nargs="+")
    store.add_argument("--replace", action="store_true")
    commands.add_parser("checksums", help="rewrite the checksum manifest after filing a matrix")
    return parser


def _run(args: argparse.Namespace) -> int:
    only = [i for i in args.only.split(",") if i]
    if args.catalog != LOCAL:
        jars = (args.iceberg_jar or "") if args.engine == "spark" else ""
        if args.engine == "spark" and (KINDS[args.catalog] != "glue" or "," not in jars):
            raise ValueError("Spark needs stand-in-glue, and --iceberg-jar RUNTIME,AWS_BUNDLE")
        count = run_service_families(args.catalog, args.families, args.out, args.root, only, jars)
        LOGGER.info("%s: %d answers in %s", args.catalog, count, args.out)
        return 0
    count = run_families(args.engine, args.families, args.out, args.root, args.iceberg_jar, only)
    LOGGER.info("%s: %d answers in %s", args.engine, count, args.out)
    return 0


def _compare(args: argparse.Namespace) -> int:
    if args.out.exists():
        raise FileExistsError(f"{args.out} exists; a matrix is never overwritten")
    cells = load_cells(FAMILIES)
    digests = {f: source_digest(f) for f in FAMILIES}
    spark, repark = read_answers(args.spark), read_answers(args.repark)
    check_bound(cells, spark, digests, "spark")
    check_bound(cells, repark, digests, "repark")
    meta = {
        "date": args.date,
        "commit": args.commit,
        "profile": args.profile,
        "spark": "4.1.2 with Iceberg 1.11.0",
        "spark_answers": ", ".join(f"{p.name} {file_digest(p)[:12]}" for p in args.spark),
        "registry_sha256": file_digest(args.registry),
        "overrides_sha256": file_digest(args.overrides),
    }
    matrix = build_matrix(
        cells, spark, repark, read_overrides(args.overrides), read_registry(args.registry), meta
    )
    write_json(args.out, matrix)
    text = render_summary(matrix)
    if args.markdown:
        write_text(args.markdown, text + "\n")
    print(text)
    return 0


def _judge(args: argparse.Namespace) -> int:
    local, service = read_answers(args.local), read_answers(args.service)
    rows = judge_all(KINDS[args.catalog], load_cells(FAMILIES), local, service)
    print(render_judgements(args.catalog, rows))
    return 1 if any(row.unexpected() for row in rows) else 0


def _agree(args: argparse.Namespace) -> int:
    ids = [c["id"] for c in load_cells(args.families)]
    result = agree(read_answers([args.left]), read_answers([args.right]), read_overrides(), ids)
    for key in ("same", "normalised", "layout", "different", "missing"):
        print(f"{key}: {len(result[key])}")
    for key in ("normalised", "layout", "different"):
        for entry in result[key]:
            after = entry["after_overrides"]
            print(f"  {key} {entry['id']}: raw {entry['keys']}; after overrides {after}")
    print("missing:", ", ".join(result["missing"]) or "none")
    return 0


def _cells(args: argparse.Namespace) -> int:
    for cell in load_cells(args.families):
        print(f"{cell['id']}\t{cell['family']}\t{cell['group']}\tv{cell['v']}\t{cell['title']}")
    return 0


def _check_corpus(_: argparse.Namespace) -> int:
    problems = check_corpus(read_registry())
    for problem in problems:
        print(problem)
    print(f"check-corpus: {len(problems)} problems")
    return 1 if problems else 0


def _ingest(args: argparse.Namespace) -> int:
    count = ingest(load_cells(FAMILIES), read_answers(args.answers), args.replace)
    print(f"stored {count} Spark answers in {SPARK_ANSWERS.name}")
    return 0


def _checksums(_: argparse.Namespace) -> int:
    print(f"checksums: {len(write_checksums())} files")
    return 0


def _summary(args: argparse.Namespace) -> int:
    print(render_summary(read_json(args.matrix)))
    return 0


def _diff(args: argparse.Namespace) -> int:
    print(render_comparison(compare_matrices(read_json(args.base), read_json(args.head))))
    return 0


HANDLERS = {
    "run": _run,
    "compare": _compare,
    "summary": _summary,
    "diff": _diff,
    "agree": _agree,
    "judge": _judge,
    "cells": _cells,
    "check-corpus": _check_corpus,
    "ingest": _ingest,
    "checksums": _checksums,
}


def main(argv: Sequence[str] | None = None) -> int:
    """Run one command of the Iceberg parity matrix."""
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    args = _parser().parse_args(argv)
    try:
        return HANDLERS[args.command](args)
    except (FileExistsError, ValueError, json.JSONDecodeError) as exc:
        LOGGER.error("%s: %s", args.command, exc)
        return 2
