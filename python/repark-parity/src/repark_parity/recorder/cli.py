from __future__ import annotations

import argparse
import difflib
import sys
import tempfile
from pathlib import Path

from repark_parity.recorder.form import (
    FormError,
    Request,
    answer_request_digest,
    blocks,
    check_answer,
    parse_requests,
    stable_lines,
)


def read_answers(path: Path) -> dict[str, list[str]]:
    """Read an answers file keyed by cell id, checking every digest and refusing duplicates."""
    answers: dict[str, list[str]] = {}
    for block in blocks(path.read_text(encoding="utf-8")):
        cell = check_answer(block)
        if cell in answers:
            raise FormError(f"duplicate answer for cell {cell}")
        answers[cell] = block
    return answers


def check_binding(requests: list[Request], answers: dict[str, list[str]]) -> list[str]:
    """Return one problem per missing, stale or orphan answer."""
    problems = []
    known = {request["id"] for request in requests}
    for request in requests:
        block = answers.get(request["id"])
        if block is None:
            problems.append(f"cell {request['id']}: no answer recorded")
        elif answer_request_digest(block) != request["digest"]:
            problems.append(f"cell {request['id']}: the answer was recorded for another request")
    problems.extend(
        f"cell {cell}: an answer with no request" for cell in answers if cell not in known
    )
    return problems


def write_text(path: Path, cells: list[list[str]]) -> None:
    """Write answer blocks through a partial file, so a reader never sees half a file."""
    partial = path.with_name(path.name + ".partial")
    partial.write_text("".join(raw + "\n" for block in cells for raw in block), encoding="utf-8")
    partial.replace(path)


def show_change(cell: str, old: list[str], new: list[str]) -> None:
    """Print both answers of a cell whose answer changed, as a line diff."""
    print(f"cell {cell}: Spark answers differently now", file=sys.stderr)
    diff = difflib.unified_diff(old, new, "stored", "asked now", lineterm="")
    for raw in diff:
        print(raw, file=sys.stderr)


def merge(
    requests: list[Request],
    stored: dict[str, list[str]],
    fresh: dict[str, list[str]],
    replace: bool,
) -> tuple[list[list[str]], list[list[str]], int]:
    """Return the kept file, the file with every new answer, and the count of changed answers."""
    kept, renewed, changed = [], [], 0
    for request in requests:
        old, new = stored.get(request["id"]), fresh.get(request["id"])
        if new is None:
            if old is not None:
                kept.append(old)
                renewed.append(old)
            continue
        if old is not None and stable_lines(old) == stable_lines(new):
            kept.append(old)
            renewed.append(old)
            continue
        if old is not None:
            changed += 1
            show_change(request["id"], stable_lines(old), stable_lines(new))
        kept.append(new if replace or old is None else old)
        renewed.append(new)
    return kept, renewed, changed


def command_record(args: argparse.Namespace) -> int:
    """Ask Spark and write the answers; a changed answer is never written silently."""
    from repark_parity.recorder.session import record_cells

    requests = parse_requests(args.requests.read_text(encoding="utf-8"))
    only = set(args.only.split(",")) if args.only else None
    chosen = [request for request in requests if only is None or request["id"] in only]
    work = Path(tempfile.mkdtemp(prefix="recorder-", dir=args.work))
    fresh = record_cells(chosen, work)
    if not args.answers.exists():
        write_text(args.answers, [fresh[r["id"]] for r in requests if r["id"] in fresh])
        print(f"recorded {len(fresh)} cells into {args.answers.name}")
        return 0
    stored = read_answers(args.answers)
    kept, renewed, changed = merge(requests, stored, fresh, args.replace)
    orphans = [cell for cell in stored if cell not in {r["id"] for r in requests}]
    if orphans and not args.replace:
        print(f"answers with no request (kept; --replace drops them): {orphans}", file=sys.stderr)
        kept.extend(stored[cell] for cell in orphans)
    if changed and not args.replace:
        target = args.answers.with_name(args.answers.name + ".new")
        write_text(target, renewed)
        print(f"{changed} answers changed; nothing replaced; new answers in {target.name}")
        return 1
    write_text(args.answers, kept)
    print(f"asked {len(fresh)} cells; {changed} changed answers written")
    return 1 if orphans and not args.replace else 0


def command_check(args: argparse.Namespace) -> int:
    """Check every digest and that each request has exactly its own answer; no Spark is started."""
    requests = parse_requests(args.requests.read_text(encoding="utf-8"))
    problems = check_binding(requests, read_answers(args.answers))
    for problem in problems:
        print(problem, file=sys.stderr)
    print(f"{len(requests)} requests, {len(problems)} problems")
    return 1 if problems else 0


def command_verify(args: argparse.Namespace) -> int:
    """Ask Spark again and compare with the stored answers; never write."""
    from repark_parity.recorder.session import record_cells

    requests = parse_requests(args.requests.read_text(encoding="utf-8"))
    only = set(args.only.split(",")) if args.only else None
    chosen = [request for request in requests if only is None or request["id"] in only]
    stored = read_answers(args.answers)
    work = Path(tempfile.mkdtemp(prefix="verify-", dir=args.work))
    fresh = record_cells(chosen, work)
    _, _, changed = merge(chosen, stored, fresh, replace=False)
    missing = [r["id"] for r in chosen if r["id"] not in stored]
    print(f"verified {len(fresh)} cells: {changed} changed, {len(missing)} without a stored answer")
    return 1 if changed or missing else 0


def command_generate(args: argparse.Namespace) -> int:
    """Write a requests file of calls drawn from a seed, or of the stored corpus forms."""
    from repark_parity.recorder import generator

    declared = generator.read_declared(args.fixtures / "declared.tsv")
    if args.command == "generate":
        calls = generator.draw_calls(args.seed, args.count, declared)
        cells = [(f"{args.set}.s{args.seed}.d{at}", call) for at, call in enumerate(calls)]
    else:
        calls = generator.form_calls(args.fixtures / "corpus-forms.tsv", declared)
        cells = [(f"{args.set}.f{at}", call) for at, call in enumerate(calls)]
    args.requests.write_text(generator.requests_text(cells), encoding="utf-8")
    print(" ".join(f"{key}={value}" for key, value in generator.tally(calls).items()))
    return 0


def command_statements(args: argparse.Namespace) -> int:
    """Write a requests file of statements drawn from a seed, the pair views and corpus lines."""
    from repark_parity.recorder import (
        aggregating,
        correlating,
        generating,
        joining,
        sorting,
        statements,
        subquerying,
        windowing,
    )

    sorted_family = args.family != "relations"
    drawn = statements.draw_statements(args.seed, args.count) if not sorted_family else []
    if args.family == "sorted":
        drawn = sorting.draw_sorted(args.seed, args.count)
    if args.family == "aggregated":
        drawn = aggregating.each_function() + aggregating.draw_aggregated(args.seed, args.count)
    if args.family == "joined":
        drawn = joining.every_type() + joining.draw_joined(args.seed, args.count)
        drawn += joining.every_kind()
    if args.family == "windowed":
        drawn = windowing.each_function() + windowing.draw_windowed(args.seed, args.count)
        drawn += windowing.every_frame() + windowing.every_range_type()
        drawn += windowing.every_checked() + windowing.every_clause()
    if args.family == "subqueried":
        drawn = subquerying.draw_subqueried(args.seed, args.count) + subquerying.every_place()
        drawn += subquerying.every_type() + subquerying.every_pair()
    if args.family == "correlated":
        drawn = correlating.draw_correlated(args.seed, args.count) + correlating.every_form()
        drawn += correlating.every_pair() + correlating.every_outside()
    if args.family == "generated":
        drawn = generating.draw_generated(args.seed, args.count) + generating.every_function()
        drawn += generating.every_form()
    if args.family == "structs":
        drawn = statements.every_struct_set()
    if args.family == "widened":
        drawn = statements.every_widened_struct_set()
    if args.family == "orderall":
        drawn = statements.every_grouped_order_all()
    if args.family == "unitforms":
        drawn = statements.every_unit_form()
    if args.family == "havingorder":
        drawn = aggregating.every_having_order()
    if args.family == "groupingsets":
        drawn = aggregating.every_grouping_set()
    cells = [(f"{args.set}.s{args.seed}.{s['shape']}{at}", s) for at, s in enumerate(drawn)]
    every = list(drawn)
    if args.world:
        world = sorting.sorted_world() if sorted_family else statements.world_statements()
        if args.family == "aggregated":
            world = aggregating.aggregated_world()
        if args.family == "joined":
            world = joining.joined_world()
        if args.family == "windowed":
            world = windowing.windowed_world()
        if args.family in ("subqueried", "correlated"):
            world = subquerying.subqueried_world()
        if args.family == "generated":
            world = generating.generated_world()
        cells.extend((f"{args.set}.w{at}", statement) for at, statement in enumerate(world))
        every.extend(world)
    if args.corpus is not None:
        corpus = statements.corpus_statements(args.corpus)
        numbered = [(f"{args.set}.k{at}", statement) for at, statement in enumerate(corpus)]
        if args.longest is not None:
            numbered = [cell for cell in numbered if len(cell[1]["question"]) <= args.longest]
        cells.extend(numbered)
        every.extend(statement for _, statement in numbered)
    args.requests.write_text(statements.statements_text(cells), encoding="utf-8")
    print(" ".join(f"{key}={value}" for key, value in statements.tally(every).items()))
    return 0


def add_statements(commands: argparse._SubParsersAction) -> None:
    """Add the statements command, which writes binding requests and never starts Spark."""
    sub = commands.add_parser("statements")
    sub.add_argument("set", help="the set name that starts every cell id")
    sub.add_argument("seed", type=int)
    sub.add_argument("count", type=int)
    sub.add_argument("requests", type=Path)
    sub.add_argument("--world", action="store_true", help="add the columns of the pair views")
    sub.add_argument("--corpus", type=Path, default=None, help="one escaped statement a line")
    sub.add_argument(
        "--longest", type=int, default=None, help="the longest corpus statement kept, in characters"
    )
    sub.add_argument(
        "--family",
        choices=(
            "relations",
            "sorted",
            "aggregated",
            "joined",
            "windowed",
            "subqueried",
            "correlated",
            "generated",
            "structs",
            "widened",
            "orderall",
            "unitforms",
            "havingorder",
            "groupingsets",
        ),
        default="relations",
        help="the shapes drawn",
    )


def add_generators(commands: argparse._SubParsersAction) -> None:
    """Add the generate and forms commands, which write requests and never start Spark."""
    from repark_parity.recorder.generator import FIXTURES

    for name in ("generate", "forms"):
        sub = commands.add_parser(name)
        sub.add_argument("set", help="the set name that starts every cell id")
        if name == "generate":
            sub.add_argument("seed", type=int)
            sub.add_argument("count", type=int)
        sub.add_argument("requests", type=Path)
        sub.add_argument("--fixtures", type=Path, default=FIXTURES)


def main(argv: list[str] | None = None) -> int:
    """Run one recorder command."""
    parser = argparse.ArgumentParser(prog="python -m repark_parity.recorder")
    commands = parser.add_subparsers(dest="command", required=True)
    add_generators(commands)
    add_statements(commands)
    for name in ("record", "check", "verify"):
        sub = commands.add_parser(name)
        sub.add_argument("requests", type=Path)
        sub.add_argument("answers", type=Path)
        if name != "check":
            sub.add_argument("--only", default=None, help="comma-separated cell ids")
            sub.add_argument("--work", type=Path, default=None, help="scratch directory")
        if name == "record":
            sub.add_argument(
                "--replace", action="store_true", help="write changed answers in place"
            )
    args = parser.parse_args(argv)
    handlers = {
        "record": command_record,
        "check": command_check,
        "verify": command_verify,
        "generate": command_generate,
        "forms": command_generate,
        "statements": command_statements,
    }
    return handlers[args.command](args)
