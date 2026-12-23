"""Compare and baseline shadow row-comparison records from facade and grid runs."""

from __future__ import annotations

import argparse
import hashlib
import re
import sys
from collections import Counter, defaultdict
from collections.abc import Iterable, Iterator, Sequence
from pathlib import Path
from typing import NamedTuple

REPO_ROOT = Path(__file__).resolve().parent.parent
BASELINE = "docs/engine/rows-baseline.tsv"
HEADER = "section\tsource\treason\tcount\tshapes"
EQUAL = "rows equal"
DIFFER = "rows differ"
NOT_COMPARED = "rows not compared"
A_PANIC = "a panic in the comparison"
PANICS = ("new plan panic", "old route panic")
GRID_ROWS = "grid-rows.tsv"
GRID_HEADER = "key\toutcome\treason\tshape"
GRID_OUTCOMES = {EQUAL: "equal", DIFFER: "different", NOT_COMPARED: "uncompared"}
SECTIONS = ("total", "differ", "not compared", "shape", *GRID_OUTCOMES.values(), "floor")
BAND_PER_TEN_THOUSAND = 5
SPREAD_PER_TEN_THOUSAND = 50
CEILING_BANDS = 2
CREATED = re.compile(
    r"^\s*CREATE\s+(?:OR\s+REPLACE\s+)?(TEMPORARY\s+VIEW|TEMP\s+VIEW|TABLE|VIEW)\s+"
    r"(?:IF\s+NOT\s+EXISTS\s+)?([\w.`]+)",
    re.IGNORECASE,
)


class Compared(NamedTuple):
    """One shadow row-comparison record normalized for aggregation."""

    source: str
    key: str
    outcome: str
    reason: str
    shape: str


class Row(NamedTuple):
    """One serialized row in the engine row-comparison baseline TSV."""

    section: str
    source: str
    reason: str
    count: int
    shapes: int


def _blocks(text: str) -> Iterator[list[list[str]]]:
    block: list[list[str]] = []
    for line in text.splitlines():
        if line == ".":
            if not block or block[0][0] != "S" or len(block[0]) != 10:
                raise ValueError("expected one complete shadow record")
            yield block
            block = []
        elif line:
            parts = line.split("\t")
            if parts[0] == "S" and block:
                raise ValueError("missing shadow record terminator")
            block.append(parts)
    if block:
        raise ValueError("truncated shadow record")


def _digest(block: list[list[str]]) -> str:
    kept = []
    for line in block:
        if line[0] == "S":
            kept.append("\t".join(line[2:7] + line[9:]))
        elif line[0] == "B":
            kept.append("\t".join(line[:2]))
        elif line[0] == "C":
            kept.append("\t".join(line[:4]))
        elif line[0] != "E":
            kept.append("\t".join(line))
    return str(int(hashlib.sha1("\n".join(kept).encode()).hexdigest()[:12], 16))


def compared_in(block: list[list[str]], source: str, key: str) -> Compared | None:
    """Extract and validate the single comparison line from a shadow record block."""
    judgments = [row for row in block if row[0] == "C"]
    if not judgments:
        return None
    if len(judgments) != 1 or len(judgments[0]) != 7:
        raise ValueError("malformed or duplicate comparison")
    _, outcome, reason, types, old, new, elapsed = judgments[0]
    if (
        outcome not in (EQUAL, DIFFER, NOT_COMPARED)
        or not reason
        or types not in ("types same", "types differ", "-")
        or not elapsed.isdecimal()
        or any(value != "-" and not value.isdecimal() for value in (old, new))
    ):
        raise ValueError("invalid comparison fields")
    if outcome == EQUAL:
        if types == "-" or reason != "-" or old != new or not old.isdecimal():
            raise ValueError("inconsistent equality record")
        if types == "types differ":
            outcome, reason = DIFFER, "column types"
    return Compared(source, key, outcome, reason, _digest(block))


def gated(section: str, reason: str) -> bool:
    """Return true when a section and reason are regression-gated."""
    return section == "differ" or (section == "not compared" and reason in PANICS)


def record_files(root: Path) -> list[Path]:
    """Return sorted shadow TSV files under ``root``."""
    return sorted(path for path in root.rglob("shadow-*.tsv") if path.is_file())


def facade_compared(root: Path) -> list[Compared]:
    """Read all comparison records captured across facade shadow TSV files."""
    found = []
    for path in record_files(root):
        for block in _blocks(path.read_text(encoding="utf-8")):
            seen = compared_in(block, "facade", "-")
            if seen is not None:
                found.append(seen)
    return found


def grid_compared(path: Path) -> list[Compared]:
    """Read and validate comparison records from a ``grid-rows.tsv`` file."""
    found = []
    lines = path.read_text(encoding="utf-8").splitlines()
    if not lines or lines[0] != GRID_HEADER:
        raise ValueError("missing or invalid grid header")
    for line in lines[1:]:
        key, outcome, reason, shape = line.split("\t")
        if not key or " " in key or not reason or not shape or outcome not in GRID_OUTCOMES:
            raise ValueError("invalid grid record")
        if outcome == EQUAL and reason != "-":
            raise ValueError("inconsistent grid equality")
        found.append(Compared("grid", key, outcome, reason, shape))
    return found


def _section(seen: Compared) -> str:
    return {EQUAL: "total", DIFFER: "differ", NOT_COMPARED: "not compared"}.get(
        seen.outcome, "differ"
    )


def _order(row: Row) -> tuple[int, str, str]:
    return (SECTIONS.index(row.section), row.source, row.reason)


def tally(compared: Iterable[Compared]) -> list[Row]:
    """Aggregate comparison records into sorted baseline TSV rows."""
    counts: Counter[tuple[str, str, str]] = Counter()
    shapes: defaultdict[tuple[str, str, str], set[str]] = defaultdict(set)
    for seen in compared:
        section = _section(seen)
        reason = seen.reason if section != "total" else EQUAL
        for key in {(section, seen.source, reason), ("total", seen.source, seen.outcome)}:
            counts[key] += 1
            shapes[key].add(seen.shape if seen.source == "facade" else seen.key)
        if seen.source == "grid":
            detail = seen.key if seen.outcome == EQUAL else f"{seen.key} {seen.reason}"
            cell = (GRID_OUTCOMES[seen.outcome], "grid", detail)
            counts[cell] += 1
            shapes[cell].add(seen.key)
        if seen.source == "facade" and gated(section, reason):
            counts[("shape", "facade", f"{seen.shape} {reason}")] += 1
            shapes[("shape", "facade", f"{seen.shape} {reason}")].add(seen.shape)
    return sorted((Row(*key, count, len(shapes[key])) for key, count in counts.items()), key=_order)


def band(lowest: int, highest: int) -> int:
    """Return the allowed equality band width across facade runs."""
    return max(highest - lowest, -(-lowest * BAND_PER_TEN_THOUSAND // 10_000))


def spread_too_wide(lowest: int, highest: int) -> bool:
    """Return true when facade equality counts diverge past the allowed spread."""
    return (highest - lowest) * 10_000 > lowest * SPREAD_PER_TEN_THOUSAND


def _shape_sets(rows: Sequence[Row]) -> defaultdict[str, set[str]]:
    found: defaultdict[str, set[str]] = defaultdict(set)
    for row in rows:
        if row.section == "shape":
            shape, _, said = row.reason.partition(" ")
            found[said].add(shape)
        elif row.source == "facade" and gated(row.section, row.reason):
            found.setdefault(row.reason, set())
    return found


def merge_runs(runs: Sequence[Sequence[Row]]) -> tuple[list[Row], list[str]]:
    """Merge multiple facade runs, dropping unstable per-shape rows."""
    best: dict[tuple[str, str, str], Row] = {}
    for rows in runs:
        for row in rows:
            key = (row.section, row.source, row.reason)
            held = best.get(key, row)
            best[key] = Row(*key, max(held.count, row.count), max(held.shapes, row.shapes))
    per_run = [_shape_sets(rows) for rows in runs]
    reasons = set().union(*per_run) if per_run else set()
    moving = sorted(
        said for said in reasons if len({frozenset(sets.get(said, ())) for sets in per_run}) > 1
    )
    kept = [
        row
        for row in best.values()
        if row.section != "shape" or row.reason.partition(" ")[2] not in moving
    ]
    return sorted(kept, key=_order), moving


def floor_row(equal_counts: Sequence[int]) -> Row:
    """Build the facade equality floor row from per-run equal counts."""
    lowest, highest = min(equal_counts), max(equal_counts)
    width = band(lowest, highest)
    return Row("floor", "facade", EQUAL, lowest - width, width)


def read_baseline(path: Path) -> list[Row]:
    """Parse and validate an existing engine row-comparison baseline TSV."""
    lines = path.read_text(encoding="utf-8").splitlines()
    if not lines or lines[0] != HEADER:
        raise ValueError(f"{path}: the first line must be {HEADER!r}")
    rows = []
    for number, line in enumerate(lines[1:], start=2):
        fields = line.split("\t")
        if len(fields) != 5 or fields[0] not in SECTIONS:
            raise ValueError(f"{path}:{number}: a row is section, source, reason, count, shapes")
        row = Row(fields[0], fields[1], fields[2], int(fields[3]), int(fields[4]))
        if row.source not in ("grid", "facade") or not row.reason or min(row.count, row.shapes) < 0:
            raise ValueError(f"invalid baseline row {number}")
        rows.append(row)
    if len({row[:3] for row in rows}) != len(rows):
        raise ValueError("duplicate baseline row")
    grid = [row for row in rows if row.source == "grid"]
    totals = {row.reason: row.count for row in grid if row.section == "total"}
    for outcome, section in GRID_OUTCOMES.items():
        if sum(row.count for row in grid if row.section == section) != totals.get(outcome, 0):
            raise ValueError(f"incomplete grid baseline for {outcome}")
    return rows


def write_baseline(path: Path, rows: Sequence[Row]) -> None:
    """Serialize sorted baseline rows to ``path``."""
    body = [HEADER] + [
        f"{row.section}\t{row.source}\t{row.reason}\t{row.count}\t{row.shapes}" for row in rows
    ]
    path.write_text("\n".join(body) + "\n", encoding="utf-8")


def _floor_problems(
    held: dict[tuple[str, str, str], Row], now: dict[tuple[str, str, str], Row]
) -> list[str]:
    floor = held.get(("floor", "facade", EQUAL))
    if floor is None:
        return [f"facade: the baseline holds no floor on {EQUAL}"]
    seen = now.get(("total", "facade", EQUAL))
    count = seen.count if seen else 0
    ceiling = floor.count + CEILING_BANDS * floor.shapes
    if count < floor.count:
        return [f"facade: {EQUAL} is {count}, below its floor {floor.count} (band {floor.shapes})"]
    if count > ceiling:
        return [
            f"facade: {EQUAL} is {count}, above {ceiling} (floor {floor.count} + "
            f"{CEILING_BANDS} x band {floor.shapes}): the floor only rises, so write it again"
        ]
    return []


def _grid_counts(rows: Sequence[Row]) -> Counter[str]:
    counts: Counter[str] = Counter()
    for row in rows:
        if row.source == "grid" and row.section in GRID_OUTCOMES.values():
            counts[row.reason.partition(" ")[0]] += row.count
    return counts


def _coverage_changes(
    baseline: Sequence[Row], head: Sequence[Row], *, allow_growth: bool
) -> list[str]:
    expected, actual = _grid_counts(baseline), _grid_counts(head)
    return [
        f"grid: statement {key} has {actual[key]} comparisons, expected {expected[key]}"
        for key in sorted(expected.keys() | actual.keys())
        if actual[key] < expected[key] or (not allow_growth and actual[key] > expected[key])
    ]


def problems(baseline: Sequence[Row], head: Sequence[Row], sources: set[str]) -> list[str]:
    """Return regression findings comparing ``head`` rows against ``baseline``."""
    held = {(row.section, row.source, row.reason): row for row in baseline}
    now = {(row.section, row.source, row.reason): row for row in head}
    shaped = set(_shape_sets([row for row in baseline if row.section == "shape"]))
    found = []
    for (section, source, reason), row in sorted(now.items()):
        if source == "grid" and section in ("different", "uncompared"):
            previous = held.get((section, source, reason))
            if previous is None or row.count > previous.count:
                found.append(f"grid: statement {reason} has a new {section} result")
        if reason == A_PANIC:
            found.append(f"{source}: {row.count} statement(s) record {A_PANIC}")
        if section == "shape" and (section, source, reason) not in held:
            shape, _, said = reason.partition(" ")
            if said in shaped:
                found.append(
                    f"facade: {said!r} holds a shape the baseline does not list "
                    f"({shape}, {row.count} statements)"
                )
        if not gated(section, reason):
            continue
        before = held.get((section, source, reason))
        by_shape = source == "facade" and section == "differ" and reason in shaped
        if before is None and section == "differ":
            found.append(f"{source}: a new differ reason {reason!r} ({row.count})")
        elif not by_shape and row.count > (before.count if before else 0):
            found.append(
                f"{source}: {reason!r} is {row.count}, above its {before.count if before else 0}"
            )
    if "grid" in sources:
        found += _coverage_changes(baseline, head, allow_growth=False)
        for (section, source, key), expected in sorted(held.items()):
            if section == "equal" and source == "grid":
                current = now.get((section, source, key))
                if current is None or current.count < expected.count:
                    found.append(f"grid: statement {key} left {EQUAL}")
    if "facade" in sources:
        found += _floor_problems(held, now)
    return found


def _sql(text: str) -> str:
    return text.replace("\\", "\\\\").replace("\t", "\\t").replace("\n", "\\n")


def _grid_cells(fixtures: Path) -> Iterator[dict[str, object]]:
    for path in sorted(fixtures.glob("*.requests.txt")):
        cell: dict[str, object] | None = None
        for raw in path.read_text(encoding="utf-8").splitlines():
            tag, _, rest = raw.partition("\t")
            if tag == "cell":
                cell = {"id": rest, "settings": [], "setup": [], "question": ""}
            elif cell is None:
                continue
            elif tag == "setting":
                cell["settings"].append(tuple(rest.split("\t", 1)))
            elif tag == "setup":
                cell["setup"].append(rest)
            elif tag == "question":
                cell["question"] = rest
            elif tag == "end":
                yield cell
                cell = None


class _Fresh:
    def __init__(self, root: Path) -> None:
        self.root = root
        self.offsets: dict[Path, int] = {}

    def read(self) -> str:
        text = ""
        for path in record_files(self.root):
            at = self.offsets.get(path, 0)
            with path.open("rb") as handle:
                handle.seek(at)
                data = handle.read()
            self.offsets[path] = at + len(data)
            text += data.decode("utf-8", errors="replace")
        return text


def _said(spark: object, sql: str, fresh: _Fresh, key: str, out: list[str]) -> str:
    try:
        spark.sql(sql)
    except Exception as error:
        outcome = type(error).__name__
    else:
        outcome = "ok"
    for block in _blocks(fresh.read()):
        seen = compared_in(block, "grid", key)
        if seen is not None:
            out.append(f"{key}\t{seen.outcome}\t{seen.reason}\t{seen.shape}")
    return outcome


def run_grid(fixtures: Path, out: Path, warehouse: Path, records: Path) -> int:
    """Execute the grid request corpus under shadow row comparison and save results."""
    from repark.spark import SparkSession

    if record_files(records) or (out / GRID_ROWS).exists() or warehouse.exists():
        raise ValueError("use a fresh grid output, records directory and warehouse")
    records.mkdir(parents=True, exist_ok=True)
    spark = (
        SparkSession.builder.appName("engine-rows-grid")
        .config("spark.repark.engine.shadow", "rows")
        .config("spark.repark.engine.shadow.dir", str(records.resolve()))
        .config("spark.sql.catalog.ice", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.ice.type", "hadoop")
        .config("spark.sql.catalog.ice.warehouse", str(warehouse))
        .getOrCreate()
    )
    fresh = _Fresh(records)
    groups: dict[tuple[object, object], list[dict[str, object]]] = {}
    for cell in _grid_cells(fixtures):
        groups.setdefault((tuple(cell["settings"]), tuple(cell["setup"])), []).append(cell)
    lines = [GRID_HEADER]
    settings_refused: Counter[str] = Counter()
    results: Counter[str] = Counter()
    for (settings, setup), members in groups.items():
        applied = []
        for name, value in settings:
            try:
                spark.conf.set(name, value)
            except Exception as error:
                settings_refused[f"{name} {type(error).__name__}"] += 1
            else:
                applied.append(name)
        fresh.read()
        made = []
        for at, sql in enumerate(setup):
            _said(spark, sql, fresh, f"{members[0]['id']}:setup:{at}", lines)
            created = CREATED.match(sql)
            if created:
                made.append((created.group(1).upper(), created.group(2)))
        for cell in members:
            key = f"{cell['id']}:question"
            results[_said(spark, str(cell["question"]), fresh, key, lines)] += 1
        for kind, name in reversed(made):
            drop = f"DROP {'VIEW' if 'VIEW' in kind else 'TABLE'} IF EXISTS {name}"
            _said(spark, drop, fresh, f"{members[0]['id']}:teardown", lines)
        _said(spark, "DROP NAMESPACE IF EXISTS ice.ns CASCADE", fresh, "-", lines)
        for name in applied:
            spark.conf.unset(name)
    spark.stop()
    print(f"engine-rows: {results.total()} questions, outcomes {dict(results)}")
    print(f"engine-rows: refused settings {dict(settings_refused)}")
    if len(lines) == 1:
        raise ValueError("no grid comparisons were captured")
    out.mkdir(parents=True, exist_ok=True)
    (out / GRID_ROWS).write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(f"engine-rows: grid compared {len(lines) - 1} statements")
    return 0


def _write(
    path: Path, runs: Sequence[list[Compared]], grid: list[Compared], sources: set[str]
) -> int:
    rows = tally(grid)
    if runs:
        equal = [sum(1 for seen in run if seen.outcome == EQUAL) for run in runs]
        if spread_too_wide(min(equal), max(equal)):
            print(
                f"engine-rows: {EQUAL} spreads from {min(equal)} to {max(equal)}, above "
                f"{SPREAD_PER_TEN_THOUSAND / 100} % of the lowest: find the source first",
                file=sys.stderr,
            )
            return 1
        facade, moving = merge_runs([tally(run) for run in runs])
        rows += [*facade, floor_row(equal)]
        for said in moving:
            print(f"engine-rows: {said!r} moves between runs, so its count gates it")
    previous = read_baseline(path)
    if "grid" in sources:
        missing = _coverage_changes(previous, rows, allow_growth=True)
        if missing:
            for problem in missing:
                print(f"engine-rows: FAIL {problem}", file=sys.stderr)
            return 1
    kept = [row for row in previous if row.source not in sources]
    write_baseline(path, sorted(kept + rows, key=_order))
    print(f"engine-rows: wrote {len(rows)} rows for {', '.join(sorted(sources))}")
    return 0


def _parse(argv: Sequence[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="engine_rows.py")
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("check", "write"):
        command = commands.add_parser(name)
        command.add_argument("--baseline", type=Path, default=REPO_ROOT / BASELINE)
        command.add_argument("--facade", type=Path, action="append", default=[])
        command.add_argument("--grid", type=Path)
    grid = commands.add_parser("grid")
    grid.add_argument("fixtures", type=Path)
    grid.add_argument("out", type=Path)
    grid.add_argument("warehouse", type=Path)
    grid.add_argument("records", type=Path)
    return parser.parse_args(argv)


def _run(argv: Sequence[str]) -> int:
    arguments = _parse(argv)
    if arguments.command == "grid":
        return run_grid(arguments.fixtures, arguments.out, arguments.warehouse, arguments.records)
    runs = [facade_compared(path) for path in arguments.facade]
    grid = grid_compared(arguments.grid) if arguments.grid is not None else []
    sources = {"facade"} if runs else set()
    if arguments.grid is not None:
        sources.add("grid")
    if not sources:
        print("engine-rows: give --facade, --grid or both", file=sys.stderr)
        return 2
    if any(not run for run in runs) or ("grid" in sources and not grid):
        raise ValueError("each requested source must contain comparisons")
    if arguments.command == "write":
        return _write(arguments.baseline, runs, grid, sources)
    baseline = read_baseline(arguments.baseline)
    failed = False
    for at, run in enumerate(runs or [[]], start=1):
        label = f"run {at} " if len(runs) > 1 else ""
        head = tally(run + grid)
        for row in head:
            if row.section in ("total", "differ", "not compared"):
                print(
                    f"engine-rows: {label}{row.source}\t{row.section}\t{row.reason}"
                    f"\t{row.count}\t{row.shapes}"
                )
        for problem in problems(baseline, head, sources):
            print(f"engine-rows: FAIL {label}{problem}", file=sys.stderr)
            failed = True
    return 1 if failed else 0


def main(argv: Sequence[str]) -> int:
    """Compare captured row results and reject incomplete evidence."""
    try:
        return _run(argv)
    except (OSError, ValueError) as error:
        print(f"engine-rows: FAIL {error}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
