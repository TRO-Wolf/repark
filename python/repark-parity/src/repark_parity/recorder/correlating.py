from __future__ import annotations

from repark_parity.recorder.generator import Draws
from repark_parity.recorder.joining import joined_setup
from repark_parity.recorder.statements import ANSI_KEY, CASE_KEY, TYPING_VALUES, Statement

DRAW_LIMIT = 20
NAMES = (
    "SELECT a FROM p WHERE EXISTS (SELECT 1 FROM s WHERE s.c = b)",
    "SELECT a FROM p WHERE EXISTS (SELECT 1 FROM s WHERE s.c = p.b)",
    "SELECT a FROM p WHERE EXISTS (SELECT 1 FROM r WHERE r.c = a)",
    "SELECT a FROM p WHERE EXISTS (SELECT 1 FROM r WHERE r.c = p.a)",
    "SELECT a FROM p WHERE EXISTS (SELECT 1 FROM r WHERE r.a = p.a)",
    "SELECT a FROM p x WHERE EXISTS (SELECT 1 FROM r x WHERE x.a = 1)",
    "SELECT a FROM p x WHERE EXISTS (SELECT 1 FROM s x WHERE x.c = x.b)",
    "SELECT a FROM p x WHERE EXISTS (SELECT 1 FROM r x WHERE x.c = x.b)",
    "SELECT a FROM p WHERE EXISTS (SELECT 1 FROM s WHERE s.c = P.B)",
    "SELECT a FROM p WHERE EXISTS (SELECT 1 FROM s WHERE S.C = B)",
    "SELECT a FROM P WHERE EXISTS (SELECT 1 FROM s WHERE s.c = p.b)",
    "SELECT b AS z FROM p WHERE EXISTS (SELECT 1 FROM s WHERE s.c = z)",
    "SELECT a FROM p WHERE EXISTS (SELECT 1 FROM s WHERE s.c = nope)",
    "SELECT a FROM p WHERE EXISTS (SELECT 1 FROM s WHERE s.c = p.nope)",
    "SELECT a FROM p WHERE EXISTS (SELECT 1 FROM s WHERE s.c = default.p.b)",
    "SELECT p.a FROM p JOIN r ON p.a = r.a WHERE EXISTS (SELECT 1 FROM s WHERE s.c = b)",
    "SELECT p.a FROM p JOIN r ON p.a = r.a WHERE EXISTS (SELECT 1 FROM s WHERE s.d = a)",
    "SELECT p.a FROM p JOIN r ON p.a = r.a WHERE EXISTS (SELECT 1 FROM s WHERE s.d = r.a)",
    "SELECT a FROM p WHERE EXISTS (SELECT 1 FROM s WHERE s.d = p.a AND s.c = p.b)",
    "SELECT a FROM p WHERE EXISTS (SELECT 1 FROM s JOIN q ON s.d = q.a WHERE q.b = p.b)",
    "SELECT a FROM p WHERE EXISTS (SELECT 1 FROM s, r WHERE r.c = b)",
)
NESTED = (
    "SELECT 1 FROM p WHERE EXISTS (SELECT 1 FROM s WHERE s.d = p.a.a)",
    "SELECT 1 FROM p WHERE EXISTS (SELECT 1 FROM s WHERE s.d = a.a)",
    "SELECT 1 FROM p WHERE EXISTS (SELECT 1 FROM s WHERE s.d = p.a.nope)",
    "SELECT 1 FROM p WHERE EXISTS (SELECT 1 FROM s WHERE s.d = p.a[0])",
    "SELECT 1 FROM p WHERE EXISTS (SELECT 1 FROM s WHERE s.d = p.a[''])",
    "SELECT (SELECT max(d) FROM s WHERE s.d = p.a.a) FROM p",
)
NESTED_VALUES = ("named_struct('a', 0)", "array(0)", "map('', 0)")
PREDICATES = (
    "s.d = p.a",
    "s.d <> p.a",
    "p.a IS NULL",
    "p.a IS NOT NULL AND s.d > 0",
    "p.a IN (1, 2)",
    "p.a BETWEEN s.d AND 1",
    "s.d BETWEEN p.a AND 1",
    "p.b LIKE s.c",
    "abs(p.a) = s.d",
    "s.d + p.a > 0",
    "p.a = p.a",
    "p.a > 0 AND s.d = 1",
    "s.d = p.a OR s.c = p.b",
    "NOT (s.d = p.a)",
    "s.d = p.a AND NOT (s.c = p.b)",
    "coalesce(p.a, s.d) = 0",
    "s.c = p.a",
    "s.d = p.b",
    "CAST(p.a AS STRING) = s.c",
)
KINDS = (
    "SELECT a FROM p WHERE EXISTS (SELECT 1 FROM s WHERE {})",
    "SELECT a FROM p WHERE NOT EXISTS (SELECT 1 FROM s WHERE {})",
    "SELECT a FROM p WHERE a IN (SELECT d FROM s WHERE {})",
    "SELECT a FROM p WHERE a NOT IN (SELECT d FROM s WHERE {})",
    "SELECT a FROM p WHERE a = (SELECT max(d) FROM s WHERE {})",
    "SELECT (SELECT max(d) FROM s WHERE {}) FROM p",
    "SELECT (SELECT count(*) FROM s WHERE {}) FROM p",
    "SELECT (SELECT d FROM s WHERE {}) FROM p",
    "SELECT (SELECT d FROM s WHERE {} LIMIT 1) FROM p",
    "SELECT EXISTS (SELECT 1 FROM s WHERE {}) FROM p",
    "SELECT a IN (SELECT d FROM s WHERE {}) FROM p",
    "SELECT b NOT IN (SELECT c FROM s WHERE {}) FROM p",
)
PLACES = (
    "SELECT b, count(*) FROM p GROUP BY b HAVING EXISTS (SELECT 1 FROM s WHERE s.c = p.b)",
    "SELECT b, count(*) FROM p GROUP BY b HAVING count(*) > (SELECT max(d) FROM s WHERE s.c = b)",
    "SELECT b, count(*) FROM p GROUP BY b HAVING EXISTS (SELECT 1 FROM s WHERE s.d = p.a)",
    "SELECT p.a FROM p JOIN r ON p.a = r.a AND EXISTS (SELECT 1 FROM s WHERE s.c = p.b)",
    "SELECT p.a FROM p JOIN r ON p.a = (SELECT max(d) FROM s WHERE s.c = r.c)",
    "SELECT p.a FROM p LEFT JOIN r ON p.a IN (SELECT d FROM s WHERE s.c = p.b)",
    "SELECT b, (SELECT max(d) FROM s WHERE s.c = p.b) FROM p GROUP BY b",
    "SELECT b, (SELECT max(d) FROM s WHERE s.d = p.a) FROM p GROUP BY b",
    "SELECT b, EXISTS (SELECT 1 FROM s WHERE s.c = p.b) FROM p GROUP BY b",
    "SELECT count(*) FROM p WHERE EXISTS (SELECT 1 FROM s WHERE s.c = p.b) GROUP BY b",
    "SELECT a FROM p ORDER BY (SELECT max(d) FROM s WHERE s.c = p.b)",
    "SELECT a, sum(a) OVER (PARTITION BY b) FROM p WHERE EXISTS (SELECT 1 FROM s WHERE s.c = b)",
    "SELECT (SELECT max(d) FROM s WHERE s.c = p.b) AS m, a FROM p WHERE a > 0",
    "SELECT * FROM p WHERE (SELECT max(d) FROM s WHERE s.c = p.b) > 0 ORDER BY a LIMIT 2",
    "SELECT count(*) FROM p GROUP BY (SELECT max(d) FROM s WHERE s.c = p.b)",
    "SELECT sum((SELECT max(d) FROM s WHERE s.c = p.b)) FROM p",
)
HELD = (
    "SELECT a FROM p WHERE EXISTS (SELECT DISTINCT d FROM s WHERE s.c = p.b)",
    "SELECT (SELECT max(d) FROM s WHERE s.c = p.b GROUP BY c) FROM p",
    "SELECT (SELECT max(d) FROM s WHERE s.c = p.b GROUP BY d) FROM p",
    "SELECT (SELECT max(d) FROM s WHERE s.d > p.a GROUP BY c) FROM p",
    "SELECT a FROM p WHERE a IN (SELECT max(d) FROM s WHERE s.c = p.b GROUP BY c)",
    "SELECT a FROM p WHERE EXISTS (SELECT d FROM s WHERE s.c = p.b LIMIT 1)",
    "SELECT a FROM p WHERE EXISTS (SELECT d FROM s WHERE s.c = p.b ORDER BY d LIMIT 1)",
    "SELECT a FROM p WHERE EXISTS (SELECT d FROM s WHERE s.c = p.b OFFSET 1)",
    "SELECT a FROM p WHERE EXISTS (SELECT 1 FROM s WHERE s.c = p.b UNION SELECT 1 FROM r)",
    "SELECT a FROM p WHERE EXISTS (SELECT 1 FROM s JOIN r ON s.d = r.a WHERE s.c = p.b)",
    "SELECT a FROM p WHERE EXISTS (SELECT 1 FROM s LEFT JOIN r ON s.d = r.a WHERE r.c = p.a)",
    "SELECT a FROM p WHERE a IN (SELECT rank() OVER (ORDER BY d) FROM s WHERE s.c = p.b)",
    "SELECT a FROM p WHERE a IN (SELECT sum(d) OVER () FROM s WHERE s.c = p.b)",
    "SELECT (SELECT max(d) FROM s WHERE s.c = p.b HAVING max(d) > 0) FROM p",
    "SELECT (SELECT DISTINCT d FROM s WHERE s.c = p.b) FROM p",
    "SELECT (SELECT max(d) + 1 FROM s WHERE s.c = p.b) FROM p",
    "SELECT (SELECT 1 FROM s WHERE s.c = p.b) FROM p",
    "SELECT a FROM p WHERE EXISTS (SELECT max(d) FROM s WHERE s.c = p.b)",
    "SELECT a FROM p WHERE EXISTS (SELECT 1 FROM s WHERE s.c = p.b AND EXISTS "
    "(SELECT 1 FROM r WHERE r.a = s.d))",
)
LATER = (
    "SELECT (SELECT max(p.a) FROM s) FROM p",
    "SELECT (SELECT p.a FROM s LIMIT 1) FROM p",
    "SELECT EXISTS (SELECT p.a FROM s) FROM p",
    "SELECT (SELECT max(d) FROM s GROUP BY p.a LIMIT 1) FROM p",
    "SELECT (SELECT max(d) FROM s GROUP BY c HAVING max(d) > p.a LIMIT 1) FROM p",
    "SELECT (SELECT d FROM s ORDER BY p.a LIMIT 1) FROM p",
    "SELECT (SELECT max(s.d) FROM s JOIN r ON r.a = p.a) FROM p",
    "SELECT (SELECT max(s.d + p.a) FROM s) FROM p",
    "SELECT (SELECT max(d) FROM s WHERE s.d = max(p.a)) FROM p",
    "SELECT a IN (SELECT sum(d) OVER (PARTITION BY p.b) FROM s) FROM p",
    "SELECT a FROM p WHERE EXISTS (SELECT 1 FROM s WHERE EXISTS (SELECT 1 FROM r WHERE r.a = p.a))",
    "SELECT (SELECT max(x) FROM (SELECT d AS x FROM s WHERE s.c = p.b) z) FROM p",
    "SELECT (SELECT max(d) FROM s WHERE s.c IN (SELECT c FROM s WHERE s.d = p.a)) FROM p",
    "SELECT a FROM p WHERE EXISTS (SELECT 1 FROM s LIMIT p.a)",
    "SELECT * FROM p, LATERAL (SELECT d FROM s WHERE s.c = p.b)",
    "SELECT a FROM p WHERE EXISTS (SELECT 1 FROM s WHERE s.c = p.b UNION "
    "SELECT 1 FROM r WHERE r.a = p.a)",
    "SELECT a FROM p WHERE EXISTS (WITH w AS (SELECT d FROM s WHERE s.c = p.b) SELECT 1 FROM w)",
)
OUTSIDE = (
    "SELECT a FROM p WHERE EXISTS (SELECT p.b FROM r WHERE a = 1)",
    "SELECT a FROM p WHERE EXISTS (SELECT 1 FROM r WHERE a = 1 GROUP BY p.b)",
    "SELECT a FROM p WHERE EXISTS (SELECT 1 FROM r WHERE a = 1 ORDER BY p.a)",
    "SELECT a FROM p WHERE EXISTS (SELECT sum(a) OVER (PARTITION BY p.b) FROM r WHERE a = 1)",
    "SELECT a FROM p WHERE a = (SELECT max(p.a + r.a) FROM r WHERE c = 'x')",
    "SELECT a FROM p WHERE EXISTS (SELECT max(a) FROM r WHERE c = 'x' GROUP BY c "
    "HAVING max(a) = p.a)",
    "SELECT a FROM p WHERE EXISTS (SELECT 1 FROM r JOIN s ON s.c = p.b WHERE r.a = 1)",
    "SELECT a FROM p WHERE EXISTS (SELECT 1 FROM r WHERE a = 1 LIMIT p.a)",
    "SELECT a FROM p WHERE (SELECT max(a) + p.a FROM r WHERE c = 'x') > 0",
    "SELECT a FROM p WHERE b IN (SELECT b FROM r WHERE a = 1)",
    "SELECT a FROM p WHERE b IN (SELECT p.b FROM r WHERE c = p.b)",
    "SELECT a FROM p WHERE EXISTS (SELECT 1 FROM (SELECT a FROM r WHERE c = p.b) AS t "
    "WHERE t.a = 1)",
    "SELECT a FROM p WHERE EXISTS (SELECT 1 FROM (SELECT max(a) AS m FROM r WHERE c = p.b) AS t "
    "WHERE t.m = 1)",
    "SELECT a FROM p WHERE EXISTS (SELECT 1 FROM (SELECT a FROM r WHERE c > p.b) AS t "
    "WHERE t.a = 1)",
    "SELECT a FROM p WHERE EXISTS (SELECT 1 FROM (SELECT a FROM r WHERE c = p.b LIMIT 1) AS t "
    "WHERE t.a = 1)",
    "SELECT a FROM p WHERE EXISTS (SELECT 1 FROM r, (SELECT d FROM s WHERE c = p.b) AS t "
    "WHERE r.a = t.d)",
    "SELECT a FROM p WHERE EXISTS (SELECT 1 FROM r WHERE r.a = 1 UNION ALL "
    "SELECT 1 FROM s WHERE c = p.b)",
    "SELECT a FROM p WHERE EXISTS (SELECT 1 FROM r LEFT JOIN (SELECT d FROM s WHERE c = p.b) AS t "
    "ON r.a = t.d WHERE r.a = 1)",
)
PAIRS = (
    ("0", "''"),
    ("0", "0L"),
    ("CAST(0 AS TINYINT)", "0D"),
    ("0", "CAST(0.0BD AS DECIMAL(10,2))"),
    ("''", "DATE'2000-01-01'"),
    ("DATE'2000-01-01'", "TIMESTAMP'2000-01-01 00:00:00'"),
    ("true", "0"),
    ("X''", "''"),
    ("'' COLLATE UTF8_LCASE", "''"),
    ("INTERVAL '1' DAY", "INTERVAL '1' HOUR"),
    ("CAST(0 AS FLOAT)", "''"),
    ("NULL", "0"),
)
TYPED = (
    "SELECT a FROM p WHERE EXISTS (SELECT 1 FROM s WHERE s.c = p.a)",
    "SELECT a FROM p WHERE a IN (SELECT d FROM s WHERE s.c = p.a)",
    "SELECT (SELECT max(c) FROM s WHERE s.c = p.a) FROM p",
)
CORRELATED_SHAPES = ("names", "nested", "predicates", "places", "held", "later", "typed")
CORRELATED_WEIGHTS = {
    "names": 4,
    "nested": 2,
    "predicates": 8,
    "places": 3,
    "held": 3,
    "later": 2,
    "typed": 4,
}


def _cell(setup: list[str], question: str, settings: list[tuple[str, str]]) -> Statement:
    return Statement(shape="", settings=settings, iceberg=False, setup=setup, question=question)


def _settings(draws: Draws) -> list[tuple[str, str]]:
    out = []
    if draws.below(3) == 0:
        out.append((CASE_KEY, "true"))
    if draws.below(4) == 0:
        out.append((ANSI_KEY, draws.pick(("true", "false"))))
    return out


def _plain() -> list[str]:
    return joined_setup("0", "''")


def _setup(draws: Draws) -> list[str]:
    if draws.below(4) == 0:
        return joined_setup(draws.pick(TYPING_VALUES), draws.pick(TYPING_VALUES))
    return _plain()


def _names(draws: Draws) -> Statement:
    return _cell(_plain(), draws.pick(NAMES), _settings(draws))


def _nested(draws: Draws) -> Statement:
    setup = joined_setup(draws.pick(NESTED_VALUES), "''")
    return _cell(setup, draws.pick(NESTED), _settings(draws))


def _predicates(draws: Draws) -> Statement:
    question = draws.pick(KINDS).format(draws.pick(PREDICATES))
    return _cell(_setup(draws), question, _settings(draws))


def _places(draws: Draws) -> Statement:
    return _cell(_setup(draws), draws.pick(PLACES), _settings(draws))


def _held(draws: Draws) -> Statement:
    return _cell(_plain(), draws.pick(HELD), _settings(draws))


def _later(draws: Draws) -> Statement:
    return _cell(_plain(), draws.pick(LATER), _settings(draws))


def _typed(draws: Draws) -> Statement:
    left, right = PAIRS[draws.below(len(PAIRS))]
    return _cell(joined_setup(left, right), draws.pick(TYPED), _settings(draws))


CORRELATED_DRAWERS = {
    "names": _names,
    "nested": _nested,
    "predicates": _predicates,
    "places": _places,
    "held": _held,
    "later": _later,
    "typed": _typed,
}


def every_form() -> list[Statement]:
    """Return each fixed form once in each case setting, and each kind with each predicate."""
    out = []
    fixed = (("named", NAMES), ("placed", PLACES), ("holds", HELD), ("kept", LATER))
    for shape, forms in fixed:
        for question in forms:
            for sensitive in ("false", "true"):
                statement = _cell(_plain(), question, [(CASE_KEY, sensitive)])
                statement["shape"] = shape
                out.append(statement)
    for value in NESTED_VALUES:
        for question in NESTED:
            statement = _cell(joined_setup(value, "''"), question, [])
            statement["shape"] = "fields"
            out.append(statement)
    for kind in KINDS:
        for predicate in PREDICATES:
            statement = _cell(_plain(), kind.format(predicate), [])
            statement["shape"] = "kinds"
            out.append(statement)
    return out


def every_pair() -> list[Statement]:
    """Return each typed form over each type pair, in both ANSI settings."""
    out = []
    for left, right in PAIRS:
        for question in TYPED:
            for mode in ("true", "false"):
                statement = _cell(joined_setup(left, right), question, [(ANSI_KEY, mode)])
                statement["shape"] = "pairs"
                out.append(statement)
    return out


def every_outside() -> list[Statement]:
    """Return each outside form in both case settings and both ANSI settings."""
    out = []
    for question in OUTSIDE:
        for sensitive in ("true", "false"):
            for mode in ("true", "false"):
                settings = [(CASE_KEY, sensitive), (ANSI_KEY, mode)]
                statement = _cell(_plain(), question, settings)
                statement["shape"] = "outside"
                out.append(statement)
    return out


def draw_correlated(seed: int, count: int) -> list[Statement]:
    """Draw distinct correlated statements, the shape first and then its axes, from one stream."""
    draws = Draws(seed)
    wheel = [shape for shape in CORRELATED_SHAPES for _ in range(CORRELATED_WEIGHTS[shape])]
    out: list[Statement] = []
    seen: set[str] = set()
    for _ in range(count * DRAW_LIMIT):
        if len(out) == count:
            break
        shape = draws.pick(wheel)
        drawn = CORRELATED_DRAWERS[shape](draws)
        key = repr((drawn["settings"], drawn["setup"], drawn["question"]))
        if key in seen:
            continue
        seen.add(key)
        drawn["shape"] = shape
        out.append(drawn)
    return out
