from __future__ import annotations

from repark_parity.recorder.generator import Draws
from repark_parity.recorder.joining import joined_setup
from repark_parity.recorder.statements import ANSI_KEY, TYPING_VALUES, Statement, world_statements

DRAW_LIMIT = 20
INNER = (
    "SELECT max(a) FROM q",
    "SELECT a FROM q",
    "SELECT a, b FROM q",
    "SELECT 1",
    "SELECT * FROM q",
    "SELECT count(*) FROM q",
    "SELECT a FROM q LIMIT 1",
    "SELECT max(a) FROM q WHERE a > 0",
    "SELECT sum(a) FROM q GROUP BY b",
    "SELECT 1 WHERE false",
    "SELECT NULL",
    "SELECT b FROM r",
    "SELECT min(c) FROM s",
    "SELECT a + 1 FROM q ORDER BY a DESC LIMIT 1",
    "SELECT DISTINCT a FROM q",
    "SELECT a FROM q UNION SELECT a FROM r",
)
AROUND = (
    "{}",
    "{} AS m",
    "{} + 1",
    "abs({})",
    "CAST({} AS STRING)",
    "{} IS NULL",
    "-{}",
)
AROUND_COLUMN = ("a = {}", "CASE WHEN a > 0 THEN {} ELSE 0 END", "coalesce({}, a)", "a, {}")
LISTED = (
    "SELECT a FROM q",
    "SELECT b FROM q",
    "SELECT a FROM p",
    "SELECT a, b FROM q",
    "SELECT * FROM r",
    "SELECT a FROM q ORDER BY a",
    "SELECT a FROM q LIMIT 1",
    "SELECT DISTINCT a FROM q",
    "SELECT a FROM q UNION SELECT a FROM r",
    "SELECT a FROM q INTERSECT ALL SELECT a FROM r",
    "SELECT max(a) FROM q",
    "SELECT d FROM s",
    "SELECT c FROM s",
    "SELECT 1",
    "SELECT NULL",
    "SELECT a FROM q WHERE a IS NOT NULL",
)
VALUES = ("a", "b", "1", "NULL", "a + 1", "(a)", "(a, b)", "(b, a)", "(a, b, a)", "(a, 1)")
ROWS = (
    "SELECT a, b FROM q",
    "SELECT b, a FROM q",
    "SELECT a FROM q",
    "SELECT a, b, a FROM q",
    "SELECT a, a FROM p",
    "SELECT * FROM q",
    "SELECT c, d FROM s",
)
EXISTING = (
    "SELECT * FROM q",
    "SELECT 1 FROM q",
    "SELECT 1",
    "SELECT a, b, a + 1 FROM q",
    "SELECT max(a) FROM q",
    "SELECT a FROM q GROUP BY a",
    "SELECT * FROM q WHERE a > 0",
    "SELECT a FROM q LIMIT 0",
    "SELECT a FROM q UNION ALL SELECT c FROM s",
    "SELECT 1 WHERE false",
)
EXISTS_AROUND = ("EXISTS ({})", "NOT EXISTS ({})", "NOT (EXISTS ({}))", "EXISTS ({}) AND a > 0")
PLACES = (
    "SELECT b, count(*) FROM p GROUP BY b HAVING count(*) > (SELECT count(*) FROM q)",
    "SELECT b, count(*) FROM p GROUP BY b HAVING b IN (SELECT b FROM q)",
    "SELECT b FROM p GROUP BY b HAVING EXISTS (SELECT 1 FROM q)",
    "SELECT b FROM p GROUP BY b HAVING max(a) > (SELECT rand())",
    "SELECT p.a FROM p JOIN r ON p.a = r.a AND p.a IN (SELECT a FROM q)",
    "SELECT p.a FROM p JOIN r ON p.a = (SELECT max(a) FROM q)",
    "SELECT p.a FROM p LEFT JOIN r ON EXISTS (SELECT 1 FROM q)",
    "SELECT count(*) FROM p GROUP BY (SELECT max(a) FROM q)",
    "SELECT count(*) FROM p GROUP BY a IN (SELECT a FROM q)",
    "SELECT count(*) FROM p GROUP BY EXISTS (SELECT 1 FROM q)",
    "SELECT (SELECT max(a) FROM q), count(*) FROM p GROUP BY 1",
    "SELECT sum((SELECT max(a) FROM q)) FROM p",
    "SELECT count(a IN (SELECT a FROM q)) FROM p",
    "SELECT max(EXISTS (SELECT 1 FROM q)) FROM p",
    "SELECT b, sum((SELECT 1)) FROM p GROUP BY b",
    "SELECT b, (SELECT 1) FROM p GROUP BY b",
    "SELECT b, b IN (SELECT b FROM q) FROM p GROUP BY b",
    "SELECT a FROM p ORDER BY (SELECT max(a) FROM q)",
    "SELECT a FROM p ORDER BY a IN (SELECT a FROM q)",
    "SELECT a FROM p ORDER BY EXISTS (SELECT 1 FROM q)",
    "SELECT b FROM p GROUP BY b ORDER BY (SELECT 1)",
    "SELECT sum(a) OVER (PARTITION BY (SELECT max(a) FROM q)) FROM p",
    "SELECT rank() OVER (ORDER BY a IN (SELECT a FROM q)) FROM p",
    "SELECT sum((SELECT 1)) OVER () FROM p",
    "SELECT sum(a) OVER (PARTITION BY EXISTS (SELECT 1 FROM q)) FROM p",
    "SELECT * FROM VALUES ((SELECT 1)) AS v(x)",
    "SELECT * FROM VALUES (1 IN (SELECT 1)) AS v(x)",
    "SELECT * FROM VALUES (EXISTS (SELECT 1)) AS v(x)",
    "SELECT a FROM p LIMIT (SELECT 1)",
    "SELECT a FROM p OFFSET (SELECT 1)",
    "SELECT a FROM p LIMIT (SELECT count(*) FROM q)",
    "SELECT a FROM p WHERE (SELECT max(a) FROM q) > 0",
    "SELECT a FROM p WHERE a IN (SELECT a FROM q)",
    "SELECT a FROM p WHERE a NOT IN (SELECT a FROM q)",
    "SELECT a FROM p WHERE EXISTS (SELECT 1 FROM q)",
    "SELECT a FROM p WHERE NOT EXISTS (SELECT * FROM q WHERE a > 0)",
    "SELECT a FROM p WHERE a IN (SELECT a FROM q) OR b IN (SELECT b FROM q)",
    "SELECT a FROM p WHERE a IN (SELECT rand() FROM q)",
    "SELECT (SELECT (SELECT max(a) FROM q) FROM r) FROM p",
    "SELECT (SELECT (SELECT (SELECT 1)))",
    "SELECT a FROM p WHERE a IN (SELECT a FROM q WHERE a IN (SELECT a FROM r))",
    "SELECT EXISTS (SELECT 1 FROM q WHERE EXISTS (SELECT 1 FROM r WHERE a IN (SELECT d FROM s)))",
    "SELECT (SELECT max(a) FROM q WHERE a IN (SELECT a FROM r WHERE EXISTS (SELECT 1))) FROM p",
    "SELECT a IN (SELECT (SELECT max(a) FROM q)) FROM p",
)
SEES = (
    "WITH w AS (SELECT a FROM q) SELECT (SELECT max(a) FROM w) FROM p",
    "WITH w AS (SELECT a FROM q) SELECT a FROM p WHERE a IN (SELECT a FROM w)",
    "WITH w AS (SELECT a FROM q) SELECT EXISTS (SELECT * FROM w) FROM p",
    "WITH w AS (SELECT a FROM q) SELECT (WITH w AS (SELECT b AS a FROM r) SELECT max(a) FROM w) "
    "FROM p",
    "WITH w AS (SELECT 1 AS x) SELECT (WITH w AS (SELECT 'y' AS x) SELECT x FROM w)",
    "WITH w AS (SELECT 1 AS x) SELECT (WITH v AS (SELECT x FROM w) SELECT x FROM v)",
    "WITH w AS (SELECT 1 AS x) SELECT x IN (WITH w AS (SELECT 'y' AS x) SELECT x FROM w) FROM w",
    "SELECT (WITH v AS (SELECT a FROM q) SELECT max(a) FROM v) FROM p",
    "SELECT (SELECT max(p.a) FROM q p) FROM p",
    "SELECT a FROM p x WHERE a IN (SELECT x.a FROM q x)",
    "SELECT a FROM p WHERE EXISTS (SELECT p.a FROM p)",
    "SELECT (SELECT max(a) FROM q) FROM p",
    "SELECT (SELECT max(nope) FROM q) FROM p",
    "SELECT (SELECT max(c) FROM q) FROM p",
    "SELECT (SELECT max(q.c) FROM q) FROM p",
    "SELECT (SELECT max(a) FROM r WHERE c = b) FROM p",
    "SELECT a FROM p WHERE EXISTS (SELECT 1 FROM r WHERE r.a = p.a)",
    "SELECT a FROM p WHERE b IN (SELECT d FROM s WHERE c = a)",
    "SELECT (SELECT b) FROM p",
    "SELECT (SELECT max(c) + a FROM s) FROM p",
    "SELECT (SELECT max(d) FROM s WHERE d = p.a) FROM p",
    "SELECT a FROM p x WHERE EXISTS (SELECT 1 FROM s WHERE s.c = x.b)",
    "SELECT a FROM p WHERE EXISTS (SELECT 1 FROM s WHERE EXISTS (SELECT 1 FROM r WHERE r.c = p.b))",
    "SELECT b, (SELECT count(*) FROM s WHERE s.c = p.b) FROM p",
    "SELECT a FROM p WHERE a = (SELECT max(d) FROM s WHERE s.c = b)",
    "SELECT a FROM p ORDER BY (SELECT max(d) FROM s WHERE s.c = b)",
    "SELECT (SELECT x) FROM (SELECT 1 AS x) z",
    "SELECT (SELECT z.x) FROM (SELECT 1 AS x) z",
)
SHAPES_FORMS = (
    "SELECT (SELECT max(q.a) FROM q JOIN r ON q.a = r.a) FROM p",
    "SELECT a IN (SELECT x FROM (SELECT a AS x FROM q) z) FROM p",
    "SELECT a IN (SELECT rank() OVER (ORDER BY a) FROM q) FROM p",
    "SELECT EXISTS (SELECT a FROM q EXCEPT SELECT a FROM r) FROM p",
    "SELECT (SELECT max(x) FROM (SELECT a AS x FROM q UNION ALL SELECT d FROM s)) FROM p",
    "SELECT (SELECT max(r.a) FROM q JOIN r USING (a)) FROM p",
    "SELECT * FROM (SELECT (SELECT 1) AS x FROM p) z",
    "SELECT (SELECT 1) FROM p UNION ALL SELECT 2 FROM q",
    "WITH w AS (SELECT (SELECT max(a) FROM q) AS m FROM p) SELECT m FROM w",
    "SELECT * FROM p WHERE a IN (SELECT a FROM q) ORDER BY a LIMIT 1",
    "SELECT DISTINCT a IN (SELECT a FROM q) FROM p",
    "SELECT a, sum(a) OVER (ORDER BY a) FROM p WHERE EXISTS (SELECT 1 FROM q)",
    "SELECT p.*, (SELECT count(*) FROM q) FROM p",
    "SELECT (SELECT max(a) FROM q) AS a FROM p ORDER BY a",
    "SELECT b, count(*) FROM p WHERE a IN (SELECT a FROM q) GROUP BY b",
)
SUBQUERY_SHAPES = ("scalar", "in", "rows", "exists", "places", "sees", "shapes")
SUBQUERY_WEIGHTS = {
    "scalar": 6,
    "in": 5,
    "rows": 3,
    "exists": 3,
    "places": 5,
    "sees": 4,
    "shapes": 3,
}


def _cell(setup: list[str], question: str, settings: list[tuple[str, str]]) -> Statement:
    return Statement(shape="", settings=settings, iceberg=False, setup=setup, question=question)


def _ansi(draws: Draws) -> list[tuple[str, str]]:
    if draws.below(4) == 0:
        return [(ANSI_KEY, draws.pick(("true", "false")))]
    return []


def _setup(draws: Draws) -> list[str]:
    if draws.below(4) == 0:
        return joined_setup(draws.pick(TYPING_VALUES), draws.pick(TYPING_VALUES))
    return joined_setup("0", "''")


def _scalar(draws: Draws) -> Statement:
    source = draws.pick((" FROM p", " FROM p WHERE a > 0", ""))
    forms = (*AROUND, *AROUND_COLUMN) if source else AROUND
    item = draws.pick(forms).format(f"({draws.pick(INNER)})")
    return _cell(_setup(draws), f"SELECT {item}{source}", _ansi(draws))


def _in(draws: Draws) -> Statement:
    value, word = draws.pick(VALUES[:5]), draws.pick(("IN", "NOT IN"))
    question = f"SELECT {value} {word} ({draws.pick(LISTED)}) FROM p"
    return _cell(_setup(draws), question, _ansi(draws))


def _rows(draws: Draws) -> Statement:
    value, word = draws.pick(VALUES[5:]), draws.pick(("IN", "NOT IN"))
    question = f"SELECT {value} {word} ({draws.pick(ROWS)}) FROM p"
    return _cell(_setup(draws), question, _ansi(draws))


def _exists(draws: Draws) -> Statement:
    item = draws.pick(EXISTS_AROUND).format(draws.pick(EXISTING))
    return _cell(_setup(draws), f"SELECT {item} FROM p", _ansi(draws))


def _places(draws: Draws) -> Statement:
    return _cell(_setup(draws), draws.pick(PLACES), _ansi(draws))


def _sees(draws: Draws) -> Statement:
    return _cell(joined_setup("0", "''"), draws.pick(SEES), _ansi(draws))


def _shapes(draws: Draws) -> Statement:
    return _cell(_setup(draws), draws.pick(SHAPES_FORMS), _ansi(draws))


SUBQUERY_DRAWERS = {
    "scalar": _scalar,
    "in": _in,
    "rows": _rows,
    "exists": _exists,
    "places": _places,
    "sees": _sees,
    "shapes": _shapes,
}


def _named(shape: str, out: list[Statement]) -> list[Statement]:
    for statement in out:
        statement["shape"] = shape
    return out


def every_type() -> list[Statement]:
    """Return a scalar subquery over one column of each typing value, read by the statement."""
    out = []
    for value in TYPING_VALUES:
        setup = [f"CREATE TEMPORARY VIEW p AS SELECT {value} AS a, 0 AS b"]
        out.append(_cell(setup, "SELECT (SELECT a FROM p) FROM p", []))
    return _named("types", out)


def every_pair() -> list[Statement]:
    """Return one value against one subquery column for every pair of typing values."""
    out = []
    for left in TYPING_VALUES:
        for right in TYPING_VALUES:
            setup = [f"CREATE TEMPORARY VIEW p AS SELECT {left} AS a, {right} AS b"]
            out.append(_cell(setup, "SELECT a IN (SELECT b FROM p) FROM p", []))
    return _named("pairs", out)


def every_place() -> list[Statement]:
    """Return every placement, sight and shape form once in each ANSI mode."""
    out = []
    for shape, forms in (("placed", PLACES), ("seen", SEES), ("formed", SHAPES_FORMS)):
        for question in forms:
            for mode in ("true", "false"):
                statement = _cell(joined_setup("0", "''"), question, [(ANSI_KEY, mode)])
                statement["shape"] = shape
                out.append(statement)
    return out


def draw_subqueried(seed: int, count: int) -> list[Statement]:
    """Draw distinct subquery statements, the shape first and then its axes, from one stream."""
    draws = Draws(seed)
    wheel = [shape for shape in SUBQUERY_SHAPES for _ in range(SUBQUERY_WEIGHTS[shape])]
    out: list[Statement] = []
    seen: set[str] = set()
    for _ in range(count * DRAW_LIMIT):
        if len(out) == count:
            break
        shape = draws.pick(wheel)
        drawn = SUBQUERY_DRAWERS[shape](draws)
        key = repr((drawn["settings"], drawn["setup"], drawn["question"]))
        if key in seen:
            continue
        seen.add(key)
        drawn["shape"] = shape
        out.append(drawn)
    return out


def subqueried_world() -> list[Statement]:
    """Return the composed family's pair views: each typing value once on each side of p and q."""
    return world_statements()
