from __future__ import annotations

from repark_parity.recorder.generator import Draws
from repark_parity.recorder.sorting import pair_view
from repark_parity.recorder.statements import (
    ANSI_KEY,
    CASE_KEY,
    GRID_TABLE,
    NAMESPACE,
    TYPING_VALUES,
    Statement,
    world_statements,
)

R_VIEW = "CREATE TEMPORARY VIEW r AS SELECT a, b AS c FROM p"
S_VIEW = "CREATE TEMPORARY VIEW s AS SELECT b AS c, a AS d FROM q"
DRAW_LIMIT = 20
STRUCT = "named_struct('a', 0)"
KINDS = (
    "JOIN",
    "INNER JOIN",
    "LEFT JOIN",
    "LEFT OUTER JOIN",
    "RIGHT JOIN",
    "RIGHT OUTER JOIN",
    "FULL JOIN",
    "FULL OUTER JOIN",
    "CROSS JOIN",
    "LEFT SEMI JOIN",
    "SEMI JOIN",
    "LEFT ANTI JOIN",
    "ANTI JOIN",
)
CONDITIONS = (
    " ON p.a = q.a",
    " ON p.a = q.a AND p.b = q.b",
    " ON p.a < q.a",
    " ON p.a <> q.b",
    " ON true",
    " ON 1 = 1",
    " ON NULL",
    " ON p.a",
    " ON q.b",
    " ON a = 1",
    " ON p.a = r.a",
    "",
)
KIND_SELECTS = ("*", "p.a, q.b", "q.*", "p.*", "count(*)", "b", "p.b, q.a + 1")
NAME_SELECTS = (
    "a",
    "b",
    "p.a",
    "q.a",
    "P.A",
    "p.A",
    "Q.b",
    "x.a",
    "y.b",
    "x.a, y.a",
    "p.a, x.a",
    "c",
    "r.c",
    "d",
    "a.a",
    "p.a.a",
    "q.a.a",
    "x.a.a",
    "nope",
    "p.nope",
    "z.a",
    "*",
    "x.*",
    "a + 1",
    "p.a AS a, q.a AS a",
)
NAME_SOURCES = (
    "p JOIN q ON p.a = q.a",
    "p x JOIN q y ON x.a = y.a",
    "p AS x JOIN q AS y ON x.a = y.a",
    "p x JOIN q ON x.a = q.a",
    "p JOIN p ON true",
    "p x JOIN p y ON x.a = y.a",
    "p x JOIN p x ON true",
    "p x JOIN q x ON true",
    "p JOIN r ON p.a = r.a",
    "p JOIN s ON p.b = s.c",
    "r JOIN s ON r.c = s.c",
    "p, q",
    "p x, q y",
    "p JOIN q ON P.A = Q.A",
    "p JOIN q ON p.a = Q.a",
)
OUTPUT_SELECTS = (
    "*",
    "p.*",
    "q.*",
    "q.*, p.*",
    "p.*, q.a",
    "q.b, p.b",
    "a",
    "q.b",
    "r.c",
    "c, p.*",
    "s.*, p.a",
)
OUTPUT_PAIRS = (
    ("0", "''"),
    (STRUCT, "array(0)"),
    ("map('', 0)", "CAST(NULL AS INT)"),
    ("named_struct('a', CAST(NULL AS INT))", "array(CAST(NULL AS INT))"),
)
USING_KINDS = (
    "JOIN",
    "LEFT JOIN",
    "RIGHT JOIN",
    "FULL JOIN",
    "LEFT SEMI JOIN",
    "LEFT ANTI JOIN",
    "CROSS JOIN",
    "INNER JOIN",
)
USINGS = (
    "p {kind} q USING (a)",
    "p {kind} q USING (a, b)",
    "p {kind} q USING (b, a)",
    "p {kind} q USING (A)",
    "p {kind} q USING (c)",
    "p {kind} r USING (c)",
    "p {kind} r USING (a)",
    "p {kind} s USING (c)",
    "r {kind} s USING (c)",
    "p {kind} q USING (a, a)",
    "p NATURAL {kind} q",
    "p NATURAL {kind} r",
    "p NATURAL {kind} s",
    "r NATURAL {kind} s",
    "p {kind} (SELECT b AS a FROM q) z USING (a)",
    "p {kind} (SELECT b AS A, a FROM q) z USING (a)",
    "p NATURAL {kind} (SELECT b AS A FROM q) z",
    "p {kind} q USING (a) {kind} r USING (a)",
    "p {kind} q USING (a) JOIN r USING (c)",
    "p {kind} q USING (b) JOIN r ON q.a = r.a",
    "p x {kind} q y USING (a)",
)
USING_SELECTS = (
    "*",
    "a",
    "b",
    "p.a",
    "q.a",
    "z.a",
    "x.a, y.a",
    "p.*",
    "q.*",
    "z.*",
    "r.*",
    "a, b, c",
    "c",
    "r.a",
    "p.b, q.b",
    "A",
    "x.*, y.*",
)
SHAPES_FROM = (
    "p JOIN q ON p.a = q.a JOIN r ON q.a = r.a",
    "p JOIN q ON p.a = q.a JOIN r ON p.a = r.a JOIN s ON r.c = s.c",
    "p JOIN (q JOIN r ON q.a = r.a) ON p.a = q.a",
    "(p JOIN q ON p.a = q.a) JOIN r ON r.a = p.a",
    "p LEFT JOIN (q FULL JOIN r ON q.a = r.a) ON p.a = r.a",
    "p JOIN (SELECT a, b FROM q) z ON p.a = z.a",
    "p JOIN (SELECT a AS x FROM q) ON p.a = x",
    "(SELECT a FROM q) z JOIN p ON z.a = p.a",
    "(SELECT * FROM p JOIN q ON p.a = q.a) z",
    "(SELECT p.a, q.b FROM p JOIN q ON p.a = q.a) z JOIN r ON z.a = r.a",
    "(SELECT p.a FROM p JOIN q ON p.a = q.a) z JOIN q ON z.a = q.a",
    "p JOIN (VALUES (1, 'x')) v(a, c) ON p.a = v.a",
    "p JOIN (VALUES (1, 'x'), (2, NULL)) AS v(a, c) ON p.a = v.a",
    "p JOIN VALUES (1) AS v(e) ON p.a = v.e",
    "p JOIN q ON p.a = r.a JOIN r ON q.a = r.a",
    "p JOIN q ON p.a = s.d",
    "p JOIN q ON z.a = q.a",
    "p JOIN (q JOIN r ON p.a = r.a) ON true",
    "p, q JOIN r ON p.a = r.a",
    "p, q, r",
    "p, (q JOIN r ON q.a = r.a)",
)
SHAPES_SELECTS = ("*", "p.a, r.c", "a", "z.a", "z.*", "v.*", "c", "e", "s.d, p.a")
CTE_FORMS = (
    "WITH w AS (SELECT * FROM q) SELECT {select} FROM p JOIN w ON p.a = w.a",
    "WITH w AS (SELECT p.a, q.b FROM p JOIN q ON p.a = q.a) SELECT {select} FROM w",
    "WITH w AS (SELECT a FROM q) SELECT {select} FROM w JOIN w v ON w.a = v.a",
    "WITH w AS (SELECT a FROM q) SELECT {select} FROM w JOIN w ON true",
    "WITH w AS (SELECT * FROM p JOIN r USING (a)) SELECT {select} FROM w JOIN q USING (a)",
)
CTE_SELECTS = ("*", "a", "w.a", "v.a", "b", "w.*")
CLAUSES = (
    "SELECT * FROM p JOIN q ON p.a = q.a WHERE q.b > ''",
    "SELECT p.a FROM p LEFT JOIN q ON p.a = q.a WHERE q.a IS NULL",
    "SELECT p.a, count(*) FROM p JOIN q ON p.a = q.a GROUP BY p.a",
    "SELECT q.b, max(p.a) FROM p LEFT JOIN q ON p.a = q.a GROUP BY q.b",
    "SELECT a, count(*) FROM p JOIN q USING (a) GROUP BY a",
    "SELECT a, count(*) FROM p FULL JOIN q USING (a) GROUP BY a",
    "SELECT a, count(*) FROM p JOIN q ON p.a = q.a GROUP BY a",
    "SELECT p.a, sum(q.a) FROM p JOIN q ON p.a = q.a GROUP BY p.a HAVING sum(q.a) > 0",
    "SELECT p.a FROM p JOIN q ON p.a = q.a GROUP BY p.a HAVING max(q.b) > ''",
    "SELECT p.a FROM p JOIN q ON p.a = q.a ORDER BY q.b",
    "SELECT * FROM p JOIN q ON p.a = q.a ORDER BY p.a DESC, q.b",
    "SELECT p.a FROM p JOIN q ON p.a = q.a ORDER BY b",
    "SELECT p.a FROM p JOIN q ON p.a = q.a ORDER BY a",
    "SELECT a FROM p JOIN q USING (a) ORDER BY q.a",
    "SELECT DISTINCT p.a FROM p JOIN q ON p.a = q.a",
    "SELECT DISTINCT * FROM p JOIN q ON p.a = q.a",
    "SELECT * FROM p JOIN q ON p.a = q.a LIMIT 1",
    "SELECT p.a FROM p JOIN q ON p.a = q.a UNION SELECT r.a FROM r JOIN q ON r.a = q.a",
    "SELECT * FROM p JOIN q ON p.a = q.a UNION ALL SELECT * FROM q JOIN p ON true",
    "SELECT * FROM p JOIN q USING (a) INTERSECT SELECT * FROM q JOIN p USING (a)",
    "SELECT * FROM p LEFT SEMI JOIN q ON p.a = q.a WHERE q.a > 0",
    "SELECT p.a FROM p LEFT ANTI JOIN q ON p.a = q.a ORDER BY q.b",
    "SELECT count(q.a) FROM p LEFT SEMI JOIN q ON p.a = q.a",
    "SELECT max(p.b) FROM p, q WHERE p.a = q.a",
    "SELECT p.a FROM p JOIN q ON p.a = q.a WHERE a > 0",
    "SELECT * FROM p JOIN q ON p.a = q.a WHERE p.a = q.a AND q.b = p.b",
)
CATALOG_FORMS = (
    "SELECT {select} FROM ice.ns.t JOIN p ON ice.ns.t.k = p.a",
    "SELECT {select} FROM ice.ns.t JOIN p ON t.k = p.a",
    "SELECT {select} FROM ice.ns.t JOIN p ON ns.t.k = p.a",
    "SELECT {select} FROM ice.ns.t x JOIN ice.ns.t y ON x.k = y.k",
    "SELECT {select} FROM ice.ns.t JOIN ice.ns.t ON true",
    "SELECT {select} FROM ice.ns.t x JOIN p ON x.k = p.a",
    "SELECT {select} FROM ice.ns.t JOIN p USING (s)",
)
CATALOG_SELECTS = (
    "k",
    "t.k",
    "ns.t.k",
    "ice.ns.t.k",
    "ICE.NS.T.K",
    "x.k",
    "y.st.x",
    "t.st.y.z",
    "ice.ns.t.st.x",
    "p.a, t.s",
    "*",
    "t.*",
    "ns.t.*",
    "s",
)
JOIN_SHAPES = ("kinds", "names", "output", "using", "shapes", "ctes", "clauses", "catalog", "types")
JOIN_WEIGHTS = {
    "kinds": 8,
    "names": 7,
    "output": 5,
    "using": 8,
    "shapes": 5,
    "ctes": 2,
    "clauses": 4,
    "catalog": 3,
    "types": 3,
}


def joined_setup(left: str, right: str) -> list[str]:
    """Return the pair views p and q over two written values, and r and s derived from them."""
    return [*pair_view(left, right), R_VIEW, S_VIEW]


def _cell(setup: list[str], question: str, settings: list[tuple[str, str]]) -> Statement:
    return Statement(shape="", settings=settings, iceberg=False, setup=setup, question=question)


def _case(draws: Draws) -> list[tuple[str, str]]:
    return [(CASE_KEY, "true" if draws.below(3) == 0 else "false")]


def _plain() -> list[str]:
    return joined_setup("0", "''")


def _kinds(draws: Draws) -> Statement:
    select, kind = draws.pick(KIND_SELECTS), draws.pick(KINDS)
    condition = draws.pick(CONDITIONS)
    tail = " JOIN r ON p.a = r.a" if "r." in condition else ""
    if draws.below(8) == 0:
        text = f"SELECT {select} FROM p, q" + draws.pick(("", " WHERE p.a = q.a", " WHERE 1"))
    else:
        text = f"SELECT {select} FROM p {kind} q{condition}{tail}"
    return _cell(_plain(), text, _case(draws))


def _names(draws: Draws) -> Statement:
    select, source = draws.pick(NAME_SELECTS), draws.pick(NAME_SOURCES)
    values = (STRUCT, "''") if ".a.a" in select or select == "a.a" else ("0", "''")
    return _cell(joined_setup(*values), f"SELECT {select} FROM {source}", _case(draws))


def _output(draws: Draws) -> Statement:
    select, kind = draws.pick(OUTPUT_SELECTS), draws.pick(KINDS)
    other = draws.pick(("q", "r", "s"))
    condition = "" if kind == "CROSS JOIN" else " ON true"
    source = f"p {kind} {other}{condition}"
    if select in ("r.c", "s.*, p.a", "c, p.*") and other == "q":
        source = f"p {kind} q{condition} {draws.pick(KINDS[:8])} {draws.pick(('r', 's'))} ON true"
    pair = draws.pick(OUTPUT_PAIRS)
    return _cell(joined_setup(*pair), f"SELECT {select} FROM {source}", _case(draws))


def _using(draws: Draws) -> Statement:
    kind, form, select = draws.pick(USING_KINDS), draws.pick(USINGS), draws.pick(USING_SELECTS)
    source = form.format(kind=kind)
    pair = ("0", "''")
    if "z" in form and draws.below(2) == 0:
        pair = (draws.pick(TYPING_VALUES), draws.pick(TYPING_VALUES))
    elif draws.below(4) == 0:
        pair = draws.pick(OUTPUT_PAIRS)
    settings = _case(draws)
    if draws.below(3) == 0:
        settings.append((ANSI_KEY, draws.pick(("true", "false"))))
    return _cell(joined_setup(*pair), f"SELECT {select} FROM {source}", settings)


def _shapes(draws: Draws) -> Statement:
    source, select = draws.pick(SHAPES_FROM), draws.pick(SHAPES_SELECTS)
    return _cell(_plain(), f"SELECT {select} FROM {source}", _case(draws))


def _ctes(draws: Draws) -> Statement:
    form, select = draws.pick(CTE_FORMS), draws.pick(CTE_SELECTS)
    return _cell(_plain(), form.format(select=select), _case(draws))


def _clauses(draws: Draws) -> Statement:
    text = draws.pick(CLAUSES)
    pair = ("0", "''") if draws.below(3) else (draws.pick(("0L", "0D")), draws.pick(("''", "0")))
    return _cell(joined_setup(*pair), text, _case(draws))


def _catalog(draws: Draws) -> Statement:
    form, select = draws.pick(CATALOG_FORMS), draws.pick(CATALOG_SELECTS)
    setup = [NAMESPACE, GRID_TABLE, *_plain()]
    statement = _cell(setup, form.format(select=select), _case(draws))
    statement["iceberg"] = True
    return statement


def _types(draws: Draws) -> Statement:
    left, right = draws.pick(TYPING_VALUES), draws.pick(TYPING_VALUES)
    form = draws.pick(
        (
            "SELECT * FROM p JOIN q ON p.a = q.b",
            "SELECT * FROM p LEFT JOIN q ON q.b = p.a",
            "SELECT * FROM p FULL JOIN (SELECT b AS a FROM q) z USING (a)",
            "SELECT a FROM p JOIN (SELECT b AS a FROM q) z USING (a)",
            "SELECT * FROM p RIGHT JOIN (SELECT b AS a FROM q) z USING (a)",
        )
    )
    settings = [(ANSI_KEY, draws.pick(("true", "false")))]
    return _cell(joined_setup(left, right), form, settings)


JOIN_DRAWERS = {
    "kinds": _kinds,
    "names": _names,
    "output": _output,
    "using": _using,
    "shapes": _shapes,
    "ctes": _ctes,
    "clauses": _clauses,
    "catalog": _catalog,
    "types": _types,
}


def every_type() -> list[Statement]:
    """Return an equality join of each typing value with itself and with two others."""
    out: list[Statement] = []
    count = len(TYPING_VALUES)
    for at, value in enumerate(TYPING_VALUES):
        for other in (value, TYPING_VALUES[(at + 1) % count], TYPING_VALUES[(at + 7) % count]):
            question = "SELECT * FROM p JOIN q ON p.a = q.b"
            out.append(_cell(joined_setup(value, other), question, []))
    for statement in out:
        statement["shape"] = "pairs"
    return out


def every_kind() -> list[Statement]:
    """Return each join type between two views whose columns are never null, both ways round."""
    out: list[Statement] = []
    for left, right in (("p", "r"), ("r", "p")):
        for kind in KINDS:
            condition = "" if kind == "CROSS JOIN" else " ON true"
            question = f"SELECT * FROM {left} {kind} {right}{condition}"
            out.append(_cell(joined_setup(STRUCT, "array(0)"), question, []))
        out.append(_cell(joined_setup(STRUCT, "array(0)"), f"SELECT * FROM {left}, {right}", []))
    for statement in out:
        statement["shape"] = "kinds"
    return out


def draw_joined(seed: int, count: int) -> list[Statement]:
    """Draw distinct join statements, the shape first and then its axes, from one stream."""
    draws = Draws(seed)
    wheel = [shape for shape in JOIN_SHAPES for _ in range(JOIN_WEIGHTS[shape])]
    out: list[Statement] = []
    seen: set[str] = set()
    for _ in range(count * DRAW_LIMIT):
        if len(out) == count:
            break
        shape = draws.pick(wheel)
        drawn = JOIN_DRAWERS[shape](draws)
        key = repr((drawn["settings"], drawn["setup"], drawn["question"]))
        if key in seen:
            continue
        seen.add(key)
        drawn["shape"] = shape
        out.append(drawn)
    return out


def joined_world() -> list[Statement]:
    """Return the composed family's pair views: each typing value once on each side of p and q."""
    return world_statements()
