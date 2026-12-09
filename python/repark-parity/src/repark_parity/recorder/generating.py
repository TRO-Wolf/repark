from __future__ import annotations

from repark_parity.recorder.generator import Draws
from repark_parity.recorder.joining import joined_setup
from repark_parity.recorder.statements import ANSI_KEY, CASE_KEY, Statement

DRAW_LIMIT = 20
JSON = '\'{"x": 1, "y": "u"}\''
ARRAY = "array(1, 2)"
MAP = "map('k', 1)"
STRUCTS = "array(named_struct('x', 1, 'y', 'u'))"
VALUES = (
    ARRAY,
    "array(1, NULL)",
    MAP,
    "map('k', CAST(NULL AS INT))",
    STRUCTS,
    "CAST(NULL AS ARRAY<INT>)",
    "array()",
    "0",
    "named_struct('x', 1)",
    "array(array(1))",
)
FUNCTIONS = (
    "explode",
    "explode_outer",
    "posexplode",
    "posexplode_outer",
    "inline",
    "inline_outer",
    "json_tuple",
    "stack",
)
PLACES = (
    "SELECT {} FROM p",
    "SELECT {} FROM q",
    "SELECT * FROM p LATERAL VIEW {} t",
    "SELECT * FROM q LATERAL VIEW OUTER {} t",
)
SELECTS = (
    (ARRAY, "SELECT explode(a) FROM p"),
    (ARRAY, "SELECT b, explode(a) FROM p"),
    (ARRAY, "SELECT explode(a), b FROM p"),
    (ARRAY, "SELECT a, explode(a), b FROM q"),
    (ARRAY, "SELECT explode(a) AS x FROM p"),
    (ARRAY, "SELECT explode(a) AS (x) FROM p"),
    (ARRAY, "SELECT explode(a) AS (x, y) FROM p"),
    (ARRAY, "SELECT posexplode(a) AS (i, x) FROM p"),
    (ARRAY, "SELECT posexplode(a) AS x FROM p"),
    (ARRAY, "SELECT posexplode(a) AS (i, x, y) FROM p"),
    (MAP, "SELECT explode(a) AS (k, v) FROM p"),
    (MAP, "SELECT explode(a) AS k FROM p"),
    (MAP, "SELECT posexplode_outer(a) FROM q"),
    (STRUCTS, "SELECT inline(a) FROM p"),
    (STRUCTS, "SELECT inline(a) AS (u, v) FROM p"),
    (ARRAY, "SELECT json_tuple(b, 'x', 'y') FROM p"),
    (ARRAY, "SELECT json_tuple(b, 'x', 'y') AS (u, v) FROM p"),
    (ARRAY, "SELECT json_tuple(b, 'x') AS u, a FROM q"),
    (ARRAY, "SELECT stack(2, 1, 2)"),
    (ARRAY, "SELECT stack(2, a, b) FROM p"),
    (ARRAY, "SELECT explode(a), explode(a) FROM p"),
    (ARRAY, "SELECT explode(a) AS x, posexplode(a) FROM p"),
    (ARRAY, "SELECT explode(array(1, 2))"),
    (ARRAY, "SELECT explode(map(1, 'x'))"),
    (ARRAY, "SELECT posexplode(array('a')) AS (i, v)"),
    (ARRAY, "SELECT DISTINCT explode(a) FROM p"),
    (ARRAY, "SELECT explode(a) AS x FROM p ORDER BY x"),
    (ARRAY, "SELECT explode(a) AS x FROM p ORDER BY x DESC LIMIT 1"),
    (ARRAY, "SELECT explode(a) FROM p ORDER BY col"),
    (ARRAY, "SELECT explode(a) FROM p ORDER BY b"),
    (ARRAY, "SELECT explode(a) x FROM p WHERE b <> ''"),
    (ARRAY, "SELECT *, explode(a) FROM p"),
    (ARRAY, "SELECT p.*, explode(a) FROM p"),
    (ARRAY, "SELECT explode(a) FROM (SELECT a FROM p) d"),
    (ARRAY, "WITH c AS (SELECT a FROM p) SELECT explode(a) FROM c"),
    (ARRAY, "SELECT x FROM (SELECT explode(a) AS x FROM p)"),
    (ARRAY, "SELECT col FROM (SELECT explode(a) FROM p)"),
    (ARRAY, "SELECT explode(a) FROM p UNION ALL SELECT 1"),
    (ARRAY, "SELECT explode(p.a) FROM p JOIN r ON p.b = r.c"),
    (ARRAY, "SELECT explode(a) AS x, x + 1 FROM p"),
    (ARRAY, "SELECT explode(transform(a, v -> v + 1)) FROM p"),
    (ARRAY, "SELECT explode(a) FROM p GROUP BY a"),
    (ARRAY, "SELECT b, explode(array(b)) FROM p GROUP BY b"),
    (ARRAY, "SELECT explode(collect_list(b)) FROM p"),
    (ARRAY, "SELECT explode(array(count(*))) FROM p"),
    (ARRAY, "SELECT explode(a), count(*) FROM p GROUP BY a"),
    (ARRAY, "SELECT (SELECT max(x) FROM (SELECT explode(a) AS x FROM q)) FROM p"),
    (ARRAY, "SELECT EXPLODE(A) FROM P"),
)
PLACED = (
    "SELECT explode(a) + 1 FROM p",
    "SELECT abs(explode(a)) FROM p",
    "SELECT explode(explode(array(a))) FROM p",
    "SELECT explode(array(explode(a))) FROM p",
    "SELECT a FROM p WHERE explode(a) > 0",
    "SELECT count(*) FROM p GROUP BY explode(a)",
    "SELECT count(*) FROM p HAVING explode(array(1)) > 0",
    "SELECT a FROM p ORDER BY explode(a)",
    "SELECT sum(explode(a)) FROM p",
    "SELECT rank() OVER (ORDER BY explode(a)) FROM p",
    "SELECT sum(1) OVER (PARTITION BY explode(a)) FROM p",
    "SELECT a FROM p JOIN r ON explode(p.a) = 1",
    "SELECT CASE WHEN true THEN explode(a) END FROM p",
    "SELECT a FROM p WHERE EXISTS (SELECT explode(a) FROM q)",
)
LATERALS = (
    (ARRAY, "SELECT * FROM p LATERAL VIEW explode(a) t"),
    (ARRAY, "SELECT * FROM p LATERAL VIEW explode(a) t AS x"),
    (ARRAY, "SELECT t.* FROM p LATERAL VIEW explode(a) t AS x"),
    (ARRAY, "SELECT p.* FROM p LATERAL VIEW explode(a) t AS x"),
    (ARRAY, "SELECT x, t.x, a FROM p LATERAL VIEW explode(a) t AS x"),
    (ARRAY, "SELECT col, t.col FROM p LATERAL VIEW explode(a) t"),
    (ARRAY, "SELECT T.X FROM p LATERAL VIEW explode(a) t AS x"),
    (ARRAY, "SELECT * FROM q LATERAL VIEW OUTER explode(a) t AS x"),
    (ARRAY, "SELECT * FROM q LATERAL VIEW explode(a) t AS x"),
    (ARRAY, "SELECT * FROM p LATERAL VIEW OUTER posexplode(a) t AS i, x"),
    (ARRAY, "SELECT * FROM p LATERAL VIEW posexplode(a) t AS i, x"),
    (ARRAY, "SELECT * FROM p LATERAL VIEW posexplode(a) t AS x"),
    (ARRAY, "SELECT * FROM p LATERAL VIEW posexplode(a) t AS i, x, y"),
    (MAP, "SELECT * FROM p LATERAL VIEW explode(a) t AS k, v"),
    (MAP, "SELECT * FROM p LATERAL VIEW explode(a) t"),
    (STRUCTS, "SELECT * FROM p LATERAL VIEW inline(a) t"),
    (ARRAY, "SELECT * FROM p LATERAL VIEW json_tuple(b, 'x', 'y') t AS u, v"),
    (ARRAY, "SELECT * FROM p LATERAL VIEW stack(2, 1, 2) t"),
    (ARRAY, "SELECT * FROM p LATERAL VIEW explode(a) t1 AS x LATERAL VIEW explode(a) t2 AS y"),
    (
        ARRAY,
        "SELECT x, y FROM p LATERAL VIEW explode(array(a)) t1 AS x LATERAL VIEW explode(x) t2 AS y",
    ),
    (
        ARRAY,
        "SELECT * FROM p LATERAL VIEW explode(y) t1 AS x LATERAL VIEW explode(a) t2 AS y",
    ),
    (ARRAY, "SELECT * FROM p LATERAL VIEW explode(a) t AS x LATERAL VIEW explode(a) t AS y"),
    (ARRAY, "SELECT * FROM p JOIN r ON p.b = r.c LATERAL VIEW explode(p.a) t AS x"),
    (ARRAY, "SELECT * FROM (SELECT a FROM p) d LATERAL VIEW explode(a) t AS x"),
    (ARRAY, "WITH c AS (SELECT a FROM p) SELECT * FROM c LATERAL VIEW explode(a) t AS x"),
    (ARRAY, "SELECT x, count(*) FROM p LATERAL VIEW explode(a) t AS x GROUP BY x"),
    (ARRAY, "SELECT x FROM p LATERAL VIEW explode(a) t AS x WHERE x > 1"),
    (ARRAY, "SELECT x FROM p LATERAL VIEW explode(a) t AS x ORDER BY x DESC"),
    (ARRAY, "SELECT * FROM p LATERAL VIEW abs(1) t"),
    (ARRAY, "SELECT * FROM p LATERAL VIEW nope(a) t"),
    (ARRAY, "SELECT * FROM p LATERAL VIEW explode(a) t AS a"),
    (ARRAY, "SELECT a FROM p LATERAL VIEW explode(a) t AS a"),
    (ARRAY, "SELECT * FROM p LATERAL VIEW explode(a) p AS x"),
    (ARRAY, "SELECT (SELECT max(x) FROM q LATERAL VIEW explode(a) t AS x) FROM p"),
    (ARRAY, "SELECT explode(array(x)) FROM p LATERAL VIEW explode(a) t AS x"),
    (ARRAY, "SELECT * FROM p LATERAL VIEW explode(a) t AS x WHERE t.x = 1"),
    (ARRAY, "SELECT * FROM p LATERAL VIEW explode(transform(a, v -> v)) t"),
    (ARRAY, "SELECT * FROM p LATERAL VIEW explode(a) T AS X"),
)
TABLES = (
    "SELECT * FROM range(3)",
    "SELECT * FROM range(1, 4)",
    "SELECT * FROM range(1, 10, 2)",
    "SELECT * FROM range(1, 10, 2, 3)",
    "SELECT * FROM range(0)",
    "SELECT * FROM range(5, 0, -2)",
    "SELECT * FROM range(3L)",
    "SELECT * FROM range(CAST(3 AS TINYINT))",
    "SELECT * FROM range(1.5)",
    "SELECT * FROM range('3')",
    "SELECT * FROM range(NULL)",
    "SELECT * FROM range(1, 2, 0)",
    "SELECT * FROM range()",
    "SELECT * FROM range(1, 2, 3, 4, 5)",
    "SELECT * FROM range(1 + 2)",
    "SELECT * FROM range(1, 4, 1, 2L)",
    "SELECT id FROM range(3)",
    "SELECT r.id FROM range(3) r",
    "SELECT x FROM range(3) t(x)",
    "SELECT * FROM range(3) t(x, y)",
    "SELECT * FROM range(3) AS t",
    "SELECT * FROM RANGE(2)",
    "SELECT * FROM explode(array(1, 2))",
    "SELECT * FROM explode(array(1, 2)) t",
    "SELECT t.col FROM explode(array(1, 2)) t",
    "SELECT x FROM explode(array(1, 2)) t(x)",
    "SELECT * FROM explode(array(1, 2)) t(x, y)",
    "SELECT * FROM posexplode(array('a')) t(i, v)",
    "SELECT * FROM explode(map('k', 1))",
    "SELECT * FROM inline(array(named_struct('x', 1)))",
    "SELECT * FROM stack(2, 1, 2)",
    "SELECT * FROM json_tuple('{\"x\": 1}', 'x')",
    "SELECT * FROM explode_outer(array())",
    "SELECT * FROM explode(CAST(NULL AS ARRAY<INT>))",
    "SELECT * FROM Explode(array(1))",
    "SELECT * FROM p JOIN range(2) ON true",
    "SELECT * FROM p, explode(array(1)) t(x)",
    "SELECT * FROM range(2) r JOIN range(3) s ON r.id = s.id",
    "SELECT * FROM (SELECT * FROM range(3)) d",
    "SELECT (SELECT max(id) FROM range(3))",
    "SELECT b FROM p WHERE 1 IN (SELECT id FROM range(3))",
    "WITH c AS (SELECT * FROM range(2)) SELECT * FROM c",
    "SELECT * FROM range(3) WHERE id > 1",
    "SELECT id, count(*) FROM range(3) GROUP BY id",
    "SELECT * FROM range(3) ORDER BY id DESC",
    "SELECT * FROM range(2) UNION ALL SELECT * FROM range(1)",
    "SELECT * FROM abs(1)",
    "SELECT * FROM upper('a')",
    "SELECT * FROM nope(1)",
    "SELECT * FROM sequence(1, 2)",
    "SELECT * FROM p, explode(p.a)",
    "SELECT * FROM p JOIN explode(a) ON true",
    "SELECT * FROM p, LATERAL explode(p.a)",
    "SELECT * FROM p JOIN LATERAL (SELECT a) ON true",
    "SELECT * FROM p, LATERAL (SELECT p.a)",
    "SELECT * FROM explode(transform(array(1), v -> v + 1))",
    "SELECT * FROM explode(array(1)) WHERE col > 0",
)
ITEMS = (
    "{}",
    "b, {}",
    "{} AS x, b",
    "{} AS (x, y)",
    "{} AS (x)",
    "DISTINCT {}",
    "a, {}",
)
VIEWS_SELECTED = ("*", "t.*", "b", "t.*, b", "p.*")
VIEWS_ALIASED = ("", " AS x", " AS x, y", " AS x, y, z")
RANGE_ARGUMENTS = ("0", "3", "-1", "1, 4", "4, 1, -1", "0, 6, 2, 2", "3L", "CAST(2 AS SMALLINT)")


def _call(function: str, argument: str) -> str:
    if function == "json_tuple":
        return f"json_tuple({argument}, 'x', 'y')"
    if function == "stack":
        return f"stack(2, {argument}, {argument})"
    return f"{function}({argument})"


def _cell(value: str, question: str, settings: list[tuple[str, str]]) -> Statement:
    return Statement(
        shape="",
        settings=settings,
        iceberg=False,
        setup=joined_setup(value, JSON),
        question=question,
    )


def _settings(draws: Draws) -> list[tuple[str, str]]:
    out: list[tuple[str, str]] = []
    if draws.below(3) == 0:
        out.append((CASE_KEY, "true"))
    if draws.below(4) == 0:
        out.append((ANSI_KEY, draws.pick(("true", "false"))))
    return out


def _calls(draws: Draws) -> Statement:
    value, function = draws.pick(VALUES), draws.pick(FUNCTIONS)
    question = draws.pick(PLACES).format(_call(function, "a"))
    return _cell(value, question, _settings(draws))


def _lists(draws: Draws) -> Statement:
    value, function = draws.pick(VALUES), draws.pick(FUNCTIONS)
    items = draws.pick(ITEMS).format(_call(function, "a"))
    view = draws.pick(("p", "q"))
    return _cell(value, f"SELECT {items} FROM {view}", _settings(draws))


def _views(draws: Draws) -> Statement:
    value, function = draws.pick(VALUES), draws.pick(FUNCTIONS)
    outer = draws.pick(("", "OUTER "))
    selected = draws.pick(VIEWS_SELECTED)
    aliased = draws.pick(VIEWS_ALIASED)
    view = draws.pick(("p", "q"))
    call = _call(function, "a")
    question = f"SELECT {selected} FROM {view} LATERAL VIEW {outer}{call} t{aliased}"
    return _cell(value, question, _settings(draws))


def _tables(draws: Draws) -> Statement:
    if draws.below(2) == 0:
        question = f"SELECT * FROM range({draws.pick(RANGE_ARGUMENTS)})"
    else:
        value, function = draws.pick(VALUES), draws.pick(FUNCTIONS)
        question = f"SELECT * FROM {_call(function, value)}"
    return _cell(ARRAY, question, _settings(draws))


GENERATED_DRAWERS = {"calls": _calls, "lists": _lists, "views": _views, "tables": _tables}
GENERATED_SHAPES = tuple(GENERATED_DRAWERS)


def every_function() -> list[Statement]:
    """Return each generator over each value in each place, and in FROM over the value itself."""
    out = []
    for function in FUNCTIONS:
        for value in VALUES:
            questions = [place.format(_call(function, "a")) for place in PLACES]
            questions.append(f"SELECT * FROM {_call(function, value)}")
            for question in questions:
                statement = _cell(value, question, [])
                statement["shape"] = "functions"
                out.append(statement)
    return out


def every_form() -> list[Statement]:
    """Return each fixed form: lateral views in both case settings, ranges in both ANSI ones."""
    out = []
    fixed = [("select", value, question, [[]]) for value, question in SELECTS]
    fixed += [("placed", ARRAY, question, [[]]) for question in PLACED]
    cases = [[(CASE_KEY, "false")], [(CASE_KEY, "true")]]
    fixed += [("lateral", value, question, cases) for value, question in LATERALS]
    modes = [[(ANSI_KEY, "true")], [(ANSI_KEY, "false")]]
    fixed += [("table", ARRAY, question, modes) for question in TABLES]
    for shape, value, question, every in fixed:
        for settings in every:
            statement = _cell(value, question, settings)
            statement["shape"] = shape
            out.append(statement)
    return out


def generated_world() -> list[Statement]:
    """Return the columns of each pair view the generated shapes read, for each value."""
    out = []
    for value in VALUES:
        for name in ("p", "q"):
            statement = _cell(value, f"SELECT * FROM {name}", [])
            statement["shape"] = "world"
            out.append(statement)
    return out


def draw_generated(seed: int, count: int) -> list[Statement]:
    """Draw distinct generator statements, the shape first and then its axes, from one stream."""
    draws = Draws(seed)
    out: list[Statement] = []
    seen: set[str] = set()
    for _ in range(count * DRAW_LIMIT):
        if len(out) == count:
            break
        shape = draws.pick(GENERATED_SHAPES)
        drawn = GENERATED_DRAWERS[shape](draws)
        key = repr((drawn["settings"], drawn["setup"], drawn["question"]))
        if key in seen:
            continue
        seen.add(key)
        drawn["shape"] = shape
        out.append(drawn)
    return out
