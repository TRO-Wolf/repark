from __future__ import annotations

from repark_parity.recorder.generator import Draws
from repark_parity.recorder.joining import joined_setup
from repark_parity.recorder.statements import ANSI_KEY, TYPING_VALUES, Statement, world_statements

DRAW_LIMIT = 20
FUNCTIONS = (
    ("row_number()", "row_number(a)"),
    ("rank()", "rank(a)"),
    ("dense_rank()", "dense_rank(1)"),
    ("percent_rank()", "percent_rank(b)"),
    ("cume_dist()", "cume_dist(a)"),
    ("ntile(2)", "ntile(b)"),
    ("lag(a)", "lag(a, b)"),
    ("lag(b, 2, 'x')", "lag(a, 'x')"),
    ("lead(a, 1, 0)", "lead(a, a)"),
    ("lead(b, 1)", "lead()"),
    ("count(a)", "count(DISTINCT a)"),
    ("sum(a)", "sum(b)"),
    ("avg(a)", "avg(map('', 0))"),
    ("min(b)", "min(map('', a))"),
    ("max(a)", "max(a) FILTER (WHERE a > 0)"),
)
WINDOW_CALLS = (
    "row_number()",
    "rank()",
    "dense_rank()",
    "percent_rank()",
    "cume_dist()",
    "ntile(3)",
    "lag(a)",
    "lead(b, 2)",
)
AGGREGATE_CALLS = ("count(*)", "sum(a)", "avg(a)", "min(b)", "max(a)", "count(b)", "first(a)")
SPECS = (
    "()",
    "(PARTITION BY b)",
    "(ORDER BY a)",
    "(PARTITION BY b ORDER BY a)",
    "(PARTITION BY b ORDER BY a DESC NULLS LAST)",
    "(PARTITION BY a, b ORDER BY b, a DESC)",
    "(PARTITION BY a + 1 ORDER BY upper(b))",
    "(PARTITION BY p.b ORDER BY p.a)",
    "(PARTITION BY x)",
    "(ORDER BY x)",
    "(ORDER BY 1)",
    "(PARTITION BY 1)",
    "(PARTITION BY 'k' ORDER BY a)",
    "(PARTITION BY nope)",
    "(ORDER BY nope)",
    "(DISTRIBUTE BY b SORT BY a)",
    "(CLUSTER BY b)",
)
BOUNDS = (
    "UNBOUNDED PRECEDING",
    "1 PRECEDING",
    "CURRENT ROW",
    "1 FOLLOWING",
    "UNBOUNDED FOLLOWING",
)
ODD_BOUNDS = (
    "-1 PRECEDING",
    "NULL PRECEDING",
    "a PRECEDING",
    "1 + 1 FOLLOWING",
    "CAST(1 AS BIGINT) PRECEDING",
    "1.5 PRECEDING",
    "'1' FOLLOWING",
    "0 PRECEDING",
    "2147483648 FOLLOWING",
)
FRAME_CALLS = ("sum(a)", "count(*)", "max(b)", "first(a)", "avg(a)")
FIXED_FRAMES = (
    "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW",
    "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING",
    "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW",
    "ROWS BETWEEN 1 PRECEDING AND 1 PRECEDING",
    "ROWS BETWEEN 1 FOLLOWING AND 1 FOLLOWING",
    "ROWS 1 PRECEDING",
)
FIXED_CALLS = ("row_number()", "rank()", "lag(a)", "lead(a)", "ntile(2)", "cume_dist()")
PLACES = (
    "SELECT a, rank() OVER (ORDER BY a) FROM p",
    "SELECT rank() OVER (ORDER BY a) + 1 AS r FROM p",
    "SELECT a, sum(a) OVER (PARTITION BY b) * 2 FROM p",
    "SELECT sum(rank() OVER (ORDER BY a)) OVER () FROM p",
    "SELECT sum(rank() OVER (ORDER BY a)) FROM p",
    "SELECT a FROM p WHERE rank() OVER (ORDER BY a) > 1",
    "SELECT count(*) FROM p GROUP BY rank() OVER (ORDER BY a)",
    "SELECT b FROM p GROUP BY b HAVING sum(a) OVER () > 0",
    "SELECT p.a FROM p JOIN q ON rank() OVER (ORDER BY p.a) = q.a",
    "SELECT a FROM p ORDER BY rank() OVER (ORDER BY b)",
    "SELECT a FROM p ORDER BY sum(a) OVER (PARTITION BY b) DESC, a",
    "SELECT b, sum(sum(a)) OVER (ORDER BY b) FROM p GROUP BY b",
    "SELECT b, sum(a), rank() OVER (ORDER BY sum(a)) FROM p GROUP BY b",
    "SELECT b, count(*) OVER (PARTITION BY b) FROM p GROUP BY b",
    "SELECT b, rank() OVER (PARTITION BY a ORDER BY b) FROM p GROUP BY b",
    "SELECT b, max(a) OVER () FROM p GROUP BY b",
    "SELECT sum(a) OVER () FROM p GROUP BY b",
    "SELECT a, rank() OVER (ORDER BY a), dense_rank() OVER (ORDER BY a) FROM p",
    "SELECT a, rank() OVER (ORDER BY a), sum(a) OVER (PARTITION BY b) FROM p",
    "SELECT rank() OVER (ORDER BY a) + sum(a) OVER (PARTITION BY b) FROM p",
    "SELECT a, rand() OVER (ORDER BY a) FROM p",
    "SELECT a, sum(rand()) OVER (ORDER BY a) FROM p",
    "SELECT a, row_number() OVER (ORDER BY rand()) FROM p",
    "SELECT a, upper(b) OVER (ORDER BY a) FROM p",
    "SELECT a, rank() OVER (ORDER BY a) AS a FROM p ORDER BY a",
    "SELECT a, sum(a) OVER (ORDER BY a ROWS CURRENT ROW) FROM p WHERE a > 0",
    "SELECT max(a) OVER (), count(*) OVER () FROM p",
)
NAMED = (
    "SELECT a, rank() OVER w FROM p WINDOW w AS (ORDER BY a)",
    "SELECT a, sum(a) OVER (w) FROM p WINDOW w AS (PARTITION BY b)",
    "SELECT a, sum(a) OVER w, max(a) OVER w FROM p WINDOW w AS (PARTITION BY b ORDER BY a)",
    "SELECT a, rank() OVER w2 FROM p WINDOW w1 AS (PARTITION BY b), w2 AS (w1 ORDER BY a)",
    "SELECT a, sum(a) OVER (w ORDER BY a) FROM p WINDOW w AS (PARTITION BY b)",
    "SELECT a, sum(a) OVER (w ROWS CURRENT ROW) FROM p WINDOW w AS (ORDER BY a)",
    "SELECT a, rank() OVER v FROM p WINDOW w AS (ORDER BY a)",
    "SELECT a, rank() OVER w FROM p WINDOW w AS (ORDER BY a), w AS (ORDER BY b)",
    "SELECT a, rank() OVER W FROM p WINDOW w AS (ORDER BY a)",
    "SELECT a FROM p WINDOW w AS (ORDER BY a)",
    "SELECT a, sum(a) OVER w FROM p WHERE a > 0 WINDOW w AS (PARTITION BY b)",
    "SELECT b, sum(sum(a)) OVER w FROM p GROUP BY b WINDOW w AS (ORDER BY b)",
    "SELECT a, rank() OVER w FROM p WINDOW w AS (ORDER BY a) ORDER BY a",
    "SELECT a, sum(a) OVER w FROM p WINDOW w AS (x ORDER BY a)",
    "SELECT a, rank() OVER w FROM p WINDOW w AS (ORDER BY a) LIMIT 1",
)
QUALIFIED = (
    "SELECT a, rank() OVER (ORDER BY a) AS r FROM p QUALIFY r = 1",
    "SELECT a FROM p QUALIFY rank() OVER (ORDER BY a) = 1",
    "SELECT a, rank() OVER (ORDER BY a) FROM p QUALIFY rank() OVER (ORDER BY a) > 1",
    "SELECT b, sum(a) FROM p GROUP BY b QUALIFY rank() OVER (ORDER BY b) = 1",
    "SELECT a FROM p QUALIFY a > 0",
)
SHAPES_FORMS = (
    "SELECT p.a, rank() OVER (PARTITION BY q.b ORDER BY p.a) FROM p JOIN q ON p.a = q.a",
    "SELECT a, sum(c) OVER (PARTITION BY a) FROM p JOIN r USING (a)",
    "SELECT z.x, rank() OVER (ORDER BY z.x) FROM (SELECT a AS x FROM p) z",
    "SELECT * FROM (SELECT a, rank() OVER (ORDER BY a) AS r FROM p) z WHERE r = 1",
    "WITH w AS (SELECT a, b FROM p) SELECT a, lag(a) OVER (ORDER BY a) FROM w",
    "WITH w AS (SELECT a, row_number() OVER (ORDER BY a) AS n FROM p) SELECT * FROM w",
    "SELECT DISTINCT b, count(*) OVER (PARTITION BY b) FROM p",
    "SELECT DISTINCT rank() OVER (ORDER BY a) FROM p",
    "SELECT a, rank() OVER (ORDER BY a) AS r FROM p ORDER BY r",
    "SELECT a, rank() OVER (ORDER BY a) AS r FROM p ORDER BY r DESC LIMIT 2",
    "SELECT a, sum(a) OVER () FROM p LIMIT 1",
    "SELECT a, rank() OVER (ORDER BY a) FROM p UNION ALL SELECT a, 1 FROM q",
    "SELECT * FROM VALUES (1, 'x'), (2, 'y') AS v(a, b) ORDER BY rank() OVER (ORDER BY a)",
    "SELECT a, b, rank() OVER (ORDER BY a) FROM VALUES (1, 'x'), (2, 'y') AS v(a, b)",
    "SELECT *, rank() OVER (ORDER BY a) FROM p",
    "SELECT p.*, sum(a) OVER (PARTITION BY b) AS s FROM p",
)
KEY_VALUES = ("map('', 0)", "parse_json('1')", "array(0)", "named_struct('a', 0)", "X''")
TWICE = (
    "SELECT sum(a) OVER (PARTITION BY b), sum(a) OVER (ORDER BY a) FROM p",
    "SELECT max(b) OVER (PARTITION BY a), max(b) OVER (PARTITION BY b) FROM p",
    "SELECT count(*) OVER (ORDER BY a ROWS BETWEEN 1 PRECEDING AND CURRENT ROW), "
    "count(*) OVER (ORDER BY a) FROM p",
    "SELECT rank() OVER (ORDER BY a), rank() OVER (ORDER BY a DESC) FROM p",
    "SELECT lag(a) OVER (ORDER BY a), lag(a) OVER (PARTITION BY b ORDER BY a) FROM p",
    "SELECT sum(a) OVER w, sum(a) OVER W FROM p WINDOW w AS (PARTITION BY b), W AS (ORDER BY a)",
    "SELECT sum(a) OVER (PARTITION BY b), sum(a) OVER w FROM p WINDOW w AS (PARTITION BY b)",
    "SELECT sum(a) OVER (ORDER BY a), "
    "sum(a) OVER (ORDER BY a RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM p",
    "SELECT row_number() OVER (ORDER BY a), row_number() OVER (ORDER BY a ASC NULLS FIRST) FROM p",
)
RANGED = "SELECT sum(a) OVER (ORDER BY {} RANGE BETWEEN {} AND {}) FROM p"
TS_SEED = "VALUES (1, TIMESTAMP'2000-01-01 00:00:00', 2) AS win_ts_seed(id, ts, v)"
CAST_KEYS = (
    "cast(1 as bigint)",
    "cast('2017-12-11 09:30:00' as date)",
    "cast(1 as tinyint) DESC RANGE BETWEEN CURRENT ROW AND 1 FOLLOWING",
    "cast(1 as decimal(10, 0)) DESC RANGE BETWEEN CURRENT ROW AND 1 FOLLOWING",
    "cast(1 as boolean)",
    "cast(1 as string)",
    "cast(1 as float)",
    "cast(1 as double) DESC RANGE BETWEEN CURRENT ROW AND 1 FOLLOWING",
    "cast('1' as binary)",
    "cast('2017-12-11 09:30:00.0' as timestamp)",
)
CHECKED = (
    "SELECT sum(a) OVER (ROWS BETWEEN 1 + 1 FOLLOWING AND 1 FOLLOWING) FROM p",
    "SELECT sum(a) OVER (ORDER BY a ROWS BETWEEN 1 + 1 FOLLOWING AND 1 FOLLOWING) FROM p",
    "SELECT sum(a) OVER (ORDER BY a ROWS BETWEEN 2 * 1 FOLLOWING AND 1 FOLLOWING) FROM p",
    "SELECT sum(a) OVER (ORDER BY a ROWS BETWEEN CAST(2 AS INT) FOLLOWING AND 1 FOLLOWING) FROM p",
    RANGED.format("a", "1 FOLLOWING", "0.5 FOLLOWING"),
    RANGED.format("a", "1 + 1 FOLLOWING", "1 FOLLOWING"),
    RANGED.format("a", "2147483648 FOLLOWING", "1 FOLLOWING"),
    RANGED.format("a", "2 PRECEDING", "1.5 PRECEDING"),
    RANGED.format("a + 0.5", "1.5 FOLLOWING", "1 FOLLOWING"),
    RANGED.format("CAST(a AS DOUBLE)", "1.5 FOLLOWING", "1 FOLLOWING"),
    RANGED.format("CAST(a AS DOUBLE)", "1 PRECEDING", "1 FOLLOWING"),
    RANGED.format("CAST(a AS BIGINT)", "1 PRECEDING", "1 FOLLOWING"),
    RANGED.format("CAST(a AS TINYINT)", "1 PRECEDING", "300 FOLLOWING"),
    RANGED.format("CAST(a AS SMALLINT)", "1 PRECEDING", "CURRENT ROW"),
    RANGED.format("CAST(a AS FLOAT)", "1 PRECEDING", "CURRENT ROW"),
    RANGED.format("CAST(a AS DECIMAL(5,2))", "0.5 PRECEDING", "1 FOLLOWING"),
    RANGED.format("CAST(a AS DECIMAL(5,2))", "1 FOLLOWING", "0.5 FOLLOWING"),
    RANGED.format("DATE'2000-01-01' + a", "1 PRECEDING", "CURRENT ROW"),
    RANGED.format("DATE'2000-01-01' + a", "INTERVAL '1' DAY PRECEDING", "CURRENT ROW"),
    RANGED.format("DATE'2000-01-01' + a", "INTERVAL '1' MONTH PRECEDING", "CURRENT ROW"),
    RANGED.format(
        "TIMESTAMP'2000-01-01 00:00:00'",
        "INTERVAL '2' HOUR FOLLOWING",
        "INTERVAL '1' HOUR FOLLOWING",
    ),
    f"SELECT id, count(*) OVER (ORDER BY ts RANGE BETWEEN INTERVAL '-2' DAY PRECEDING AND "
    f"INTERVAL '-1' DAY PRECEDING) AS c FROM {TS_SEED} ORDER BY id",
    f"SELECT id, sum(v) OVER (ORDER BY ts RANGE BETWEEN INTERVAL '1' DAY FOLLOWING AND "
    f"INTERVAL '2' DAY FOLLOWING) AS s FROM {TS_SEED} ORDER BY id",
    f"SELECT id, sum(v) OVER (ORDER BY ts RANGE BETWEEN INTERVAL '2' DAY PRECEDING AND "
    f"INTERVAL '3' DAY PRECEDING) AS s FROM {TS_SEED} ORDER BY id",
    "SELECT sum(a) OVER (ORDER BY CAST(a AS DOUBLE)) FROM p",
    "SELECT sum(a) OVER (PARTITION BY CAST(a AS STRING)) FROM p",
    "SELECT rank() OVER (ORDER BY CAST(b AS INT)) FROM p",
    "SELECT sum(CAST(a AS DOUBLE)) OVER (PARTITION BY b) FROM p",
    "SELECT sum(a) OVER (ORDER BY a + 0.5) FROM p",
    "SELECT max(a) OVER (ORDER BY CAST(a AS BIGINT) ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) "
    "FROM p",
    *(
        f"SELECT COUNT(*) OVER (PARTITION BY 1 ORDER BY {key}) FROM VALUES (1) AS t(id)"
        for key in CAST_KEYS
    ),
    "SELECT lag(a, -2147483648) OVER (ORDER BY a) FROM p",
    "SELECT lag(a, 1 + 1) OVER (ORDER BY a) FROM p",
    "SELECT lead(a, 1 + 1) OVER (ORDER BY a) FROM p",
    "SELECT lag(a, abs(-3)) OVER (ORDER BY a) FROM p",
    "SELECT first_value(a) IGNORE NULLS OVER (ORDER BY a) FROM p",
    "SELECT lag(a) IGNORE NULLS OVER (ORDER BY a) FROM p",
    "SELECT b, rank(count(*)) OVER (ORDER BY b) FROM p GROUP BY b",
    "SELECT count(*) FROM p GROUP BY sum(a) OVER ()",
    "SELECT sum(rank() OVER (ORDER BY a)) OVER (PARTITION BY b) FROM p",
    "SELECT lag(row_number() OVER (ORDER BY a)) OVER (ORDER BY a) FROM p",
    "SELECT sum(a) OVER (PARTITION BY rank() OVER (ORDER BY a)) FROM p",
)
CLAUSE_CALLS = (
    ("row_number", ""),
    ("rank", ""),
    ("dense_rank", ""),
    ("percent_rank", ""),
    ("cume_dist", ""),
    ("ntile", "2"),
    ("lag", "a"),
    ("lead", "a"),
    ("nth_value", "a, 1"),
    ("sum", "a"),
    ("count", "a"),
    ("first", "a"),
    ("last", "a"),
    ("any_value", "a"),
    ("collect_list", "a"),
)
WINDOW_ONLY = 9
CLAUSE_FORMS = (
    "{d} OVER (ORDER BY a)",
    "{p} FILTER (WHERE a > 0) OVER (ORDER BY a)",
    "{p} IGNORE NULLS OVER (ORDER BY a)",
    "{p} RESPECT NULLS OVER (ORDER BY a)",
    "{d} FILTER (WHERE a > 0) OVER (ORDER BY a)",
    "{d} IGNORE NULLS OVER (ORDER BY a)",
    "{p} FILTER (WHERE a > 0) IGNORE NULLS OVER (ORDER BY a)",
)
UNWINDOWED_FORMS = ("{p}", "{p} IGNORE NULLS", "{d}")
CLAUSED = (
    "SELECT nth_value(a, 1, true) OVER (ORDER BY a) FROM p",
    "SELECT nth_value(a, 1, false) OVER (ORDER BY a) FROM p",
    "SELECT nth_value(a, 1, true) IGNORE NULLS OVER (ORDER BY a) FROM p",
    "SELECT nth_value(a, 1, false) IGNORE NULLS OVER (ORDER BY a) FROM p",
    "SELECT nth_value(a, 1, true) RESPECT NULLS OVER (ORDER BY a) FROM p",
    "SELECT nth_value(a, 0, true) OVER (ORDER BY a) FROM p",
    "SELECT nth_value(a, 0) IGNORE NULLS OVER (ORDER BY a) FROM p",
    "SELECT nth_value(a, 1, true) FROM p",
    "SELECT nth_value(DISTINCT a, 0) OVER (ORDER BY a) FROM p",
    "SELECT nth_value(DISTINCT a) OVER (ORDER BY a) FROM p",
    "SELECT nth_value(a, 1) IGNORE NULLS OVER (PARTITION BY b ORDER BY a) FROM p",
    "SELECT first(a, true) OVER (ORDER BY a) FROM p",
    "SELECT first(a, false) IGNORE NULLS OVER (ORDER BY a) FROM p",
    "SELECT last(a, true) OVER (ORDER BY a) FROM p",
    "SELECT any_value(a, true) OVER (ORDER BY a) FROM p",
    "SELECT first_value(a) IGNORE NULLS OVER (ORDER BY a) FROM p",
    "SELECT lag(a, 1, 0) IGNORE NULLS OVER (ORDER BY a) FROM p",
    "SELECT rank(DISTINCT a) OVER () FROM p",
    "SELECT lag(a) FILTER (WHERE a > 0) OVER () FROM p",
    "SELECT rank() IGNORE NULLS OVER () FROM p",
    "SELECT nth_value(a, 1) IGNORE NULLS OVER () FROM p",
    "SELECT lag(DISTINCT a) OVER (ORDER BY a ROWS CURRENT ROW) FROM p",
    "SELECT rank() FILTER (WHERE a > 0) OVER (ORDER BY a ROWS CURRENT ROW) FROM p",
    "SELECT lag(DISTINCT a, 'x') OVER (ORDER BY a) FROM p",
    "SELECT upper(DISTINCT b) OVER (ORDER BY a) FROM p",
    "SELECT upper(b) IGNORE NULLS OVER (ORDER BY a) FROM p",
    "SELECT sum(DISTINCT a) FILTER (WHERE a > 0) IGNORE NULLS OVER (ORDER BY a) FROM p",
    "SELECT rank(DISTINCT a) OVER w FROM p",
    "SELECT percentile_approx(a, 0.5) FILTER (WHERE a > 0) OVER (ORDER BY a) FROM p",
    "SELECT percentile_approx(DISTINCT a, 0.5) OVER (ORDER BY a) FROM p",
    "SELECT percentile_approx(a, 0.5) IGNORE NULLS OVER (ORDER BY a) FROM p",
    "SELECT percentile_approx(a, 0.5) RESPECT NULLS OVER (ORDER BY a) FROM p",
    "SELECT lag(a) RESPECT NULLS OVER (PARTITION BY b ORDER BY a) FROM q",
    "SELECT first(a, 'x') IGNORE NULLS OVER (ORDER BY a) FROM p",
    "SELECT first(a, b = '') IGNORE NULLS OVER (ORDER BY a) FROM p",
    "SELECT last(a, 1) IGNORE NULLS OVER (ORDER BY a) FROM p",
    "SELECT any_value(a, 'x') IGNORE NULLS OVER (ORDER BY a) FROM p",
    "SELECT nth_value(a, 1, 'x') IGNORE NULLS OVER (ORDER BY a) FROM p",
    "SELECT nth_value(a, 1, b = '') IGNORE NULLS OVER (ORDER BY a) FROM p",
    "SELECT nth_value(a, 1, null) IGNORE NULLS OVER (ORDER BY a) FROM p",
    "SELECT first(a, 'x') OVER (ORDER BY a) FROM p",
    "SELECT last(a, 1) OVER (ORDER BY a) FROM p",
    "SELECT nth_value(a, 1, 'x') OVER (ORDER BY a) FROM p",
    "SELECT nth_value(a, 1, null) OVER (ORDER BY a) FROM p",
    "SELECT nth_value(a, 1, 'x') IGNORE NULLS OVER () FROM p",
    "SELECT first(a, 'x') IGNORE NULLS OVER () FROM p",
    "SELECT last(a, false) IGNORE NULLS OVER (ORDER BY a) FROM q",
    "SELECT any_value(a, TRUE) IGNORE NULLS OVER (ORDER BY a) FROM q",
    "SELECT nth_value(a, 2, false) IGNORE NULLS OVER (PARTITION BY b ORDER BY a) FROM q",
    "SELECT rank() FILTER (WHERE a > 0) IGNORE NULLS OVER (ORDER BY a) FROM p",
    "SELECT ntile(DISTINCT 2) FILTER (WHERE a > 0) IGNORE NULLS OVER (ORDER BY a) FROM p",
)
WINDOW_SHAPES = (
    "calls",
    "specs",
    "frames",
    "bounds",
    "fixed",
    "places",
    "named",
    "qualify",
    "shapes",
)
WINDOW_WEIGHTS = {
    "calls": 5,
    "specs": 6,
    "frames": 6,
    "bounds": 3,
    "fixed": 3,
    "places": 5,
    "named": 3,
    "qualify": 1,
    "shapes": 3,
}


def _cell(setup: list[str], question: str, settings: list[tuple[str, str]]) -> Statement:
    return Statement(shape="", settings=settings, iceberg=False, setup=setup, question=question)


def _ansi(draws: Draws) -> list[tuple[str, str]]:
    if draws.below(4) == 0:
        return [(ANSI_KEY, draws.pick(("true", "false")))]
    return []


def _plain() -> list[str]:
    return joined_setup("0", "''")


def _calls(draws: Draws) -> Statement:
    call = draws.pick((*WINDOW_CALLS, *AGGREGATE_CALLS))
    spec = draws.pick(("(ORDER BY a)", "(PARTITION BY b ORDER BY a)", "()", "(PARTITION BY b)"))
    extra = draws.pick(("a, ", "", "b, a + 1 AS c, "))
    return _cell(_plain(), f"SELECT {extra}{call} OVER {spec} FROM p", _ansi(draws))


def _specs(draws: Draws) -> Statement:
    call, spec = draws.pick((*WINDOW_CALLS[:3], *AGGREGATE_CALLS[:4])), draws.pick(SPECS)
    setup = _plain()
    if draws.below(5) == 0:
        setup = joined_setup(draws.pick(KEY_VALUES), "''")
        spec = draws.pick(("(PARTITION BY a)", "(ORDER BY a)", "(PARTITION BY b ORDER BY a)"))
    items = draws.pick(("a AS x, ", "a, ", "b AS x, "))
    return _cell(setup, f"SELECT {items}{call} OVER {spec} FROM p", _ansi(draws))


def _frames(draws: Draws) -> Statement:
    unit, lower, upper = draws.pick(("ROWS", "RANGE")), draws.pick(BOUNDS), draws.pick(BOUNDS)
    order = draws.pick(("ORDER BY a", "PARTITION BY b ORDER BY a", "PARTITION BY b", ""))
    call = draws.pick(FRAME_CALLS)
    question = f"SELECT {call} OVER ({order} {unit} BETWEEN {lower} AND {upper}) FROM p"
    return _cell(_plain(), question.replace("( ", "("), _ansi(draws))


def _range_offset(value: str, order: str, bound: str) -> Statement:
    question = f"SELECT count(*) OVER ({order} RANGE BETWEEN {bound} AND CURRENT ROW) FROM p"
    return _cell(joined_setup(value, "''"), question.replace("( ", "("), [])


def _bounds(draws: Draws) -> Statement:
    if draws.below(3) == 0:
        value = draws.pick(("DATE'2000-01-01'", "TIMESTAMP'2000-01-01 00:00:00'", "0"))
        bound = draws.pick(
            ("INTERVAL '1' DAY PRECEDING", "INTERVAL '1' MONTH PRECEDING", "1 PRECEDING")
        )
        return _range_offset(value, "ORDER BY a", bound)
    unit, bound = draws.pick(("ROWS", "RANGE")), draws.pick(ODD_BOUNDS)
    end = draws.pick(("CURRENT ROW", "UNBOUNDED FOLLOWING"))
    question = f"SELECT sum(a) OVER (ORDER BY a {unit} BETWEEN {bound} AND {end}) FROM p"
    return _cell(_plain(), question, _ansi(draws))


def _fixed(draws: Draws) -> Statement:
    call, frame = draws.pick(FIXED_CALLS), draws.pick(FIXED_FRAMES)
    order = draws.pick(("ORDER BY a ", "PARTITION BY b ORDER BY a ", ""))
    return _cell(_plain(), f"SELECT {call} OVER ({order}{frame}) FROM p", [])


def _places(draws: Draws) -> Statement:
    return _cell(_plain(), draws.pick(PLACES), _ansi(draws))


def _named(draws: Draws) -> Statement:
    return _cell(_plain(), draws.pick(NAMED), _ansi(draws))


def _qualify(draws: Draws) -> Statement:
    return _cell(_plain(), draws.pick(QUALIFIED), [])


def _shapes(draws: Draws) -> Statement:
    return _cell(_plain(), draws.pick(SHAPES_FORMS), _ansi(draws))


WINDOW_DRAWERS = {
    "calls": _calls,
    "specs": _specs,
    "frames": _frames,
    "bounds": _bounds,
    "fixed": _fixed,
    "places": _places,
    "named": _named,
    "qualify": _qualify,
    "shapes": _shapes,
}


def each_function() -> list[Statement]:
    """Return each window function and five aggregates once with arguments taken, once refused."""
    out: list[Statement] = []
    for taken, refused in FUNCTIONS:
        for call in (taken, refused):
            question = f"SELECT {call} OVER (PARTITION BY b ORDER BY a) FROM p"
            out.append(_cell(_plain(), question, []))
    for statement in out:
        statement["shape"] = "functions"
    return out


def every_range_type() -> list[Statement]:
    """Return a RANGE offset over one sort key of each typing value, then none and two keys."""
    out = [_range_offset(value, "ORDER BY a", "1 PRECEDING") for value in TYPING_VALUES]
    out.append(_range_offset("0", "", "1 PRECEDING"))
    out.append(_range_offset("0", "ORDER BY a, b", "1 PRECEDING"))
    out.append(_range_offset("0", "PARTITION BY b", "UNBOUNDED PRECEDING"))
    out.append(_range_offset("0", "ORDER BY a, b", "UNBOUNDED PRECEDING"))
    for statement in out:
        statement["shape"] = "ranges"
    return out


def every_frame() -> list[Statement]:
    """Return every pair of bounds under ROWS and RANGE over one integer sort key."""
    out: list[Statement] = []
    for unit in ("ROWS", "RANGE"):
        for lower in BOUNDS:
            for upper in BOUNDS:
                frame = f"{unit} BETWEEN {lower} AND {upper}"
                question = f"SELECT sum(a) OVER (ORDER BY a {frame}) FROM p"
                out.append(_cell(_plain(), question, []))
    for statement in out:
        statement["shape"] = "pairs"
    return out


def every_checked() -> list[Statement]:
    """Return one function under two windows and the window check's statements, in both modes."""
    out: list[Statement] = []
    for shape, questions in (("twice", TWICE), ("checked", CHECKED)):
        for question in questions:
            for mode in ("true", "false"):
                statement = _cell(_plain(), question, [(ANSI_KEY, mode)])
                statement["shape"] = shape
                out.append(statement)
    return out


def every_clause() -> list[Statement]:
    """Return each window function and six aggregates under DISTINCT, FILTER and null clauses."""
    out: list[Statement] = []
    for at, (name, given) in enumerate(CLAUSE_CALLS):
        plain, distinct = f"{name}({given})", f"{name}(DISTINCT {given or 'a'})"
        forms = CLAUSE_FORMS + (UNWINDOWED_FORMS if at < WINDOW_ONLY else ())
        for form in forms:
            question = f"SELECT {form.format(p=plain, d=distinct)} FROM p"
            out.append(_cell(_plain(), question, []))
    out.extend(_cell(_plain(), question, []) for question in CLAUSED)
    for statement in out:
        statement["shape"] = "clauses"
    return out


def draw_windowed(seed: int, count: int) -> list[Statement]:
    """Draw distinct window statements, the shape first and then its axes, from one stream."""
    draws = Draws(seed)
    wheel = [shape for shape in WINDOW_SHAPES for _ in range(WINDOW_WEIGHTS[shape])]
    out: list[Statement] = []
    seen: set[str] = set()
    for _ in range(count * DRAW_LIMIT):
        if len(out) == count:
            break
        shape = draws.pick(wheel)
        drawn = WINDOW_DRAWERS[shape](draws)
        key = repr((drawn["settings"], drawn["setup"], drawn["question"]))
        if key in seen:
            continue
        seen.add(key)
        drawn["shape"] = shape
        out.append(drawn)
    return out


def windowed_world() -> list[Statement]:
    """Return the composed family's pair views: each typing value once on each side of p and q."""
    return world_statements()
