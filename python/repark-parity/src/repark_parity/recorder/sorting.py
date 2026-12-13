from __future__ import annotations

from repark_parity.recorder.generator import Draws
from repark_parity.recorder.statements import (
    ANSI_KEY,
    CASE_KEY,
    NULLABLE_VIEW,
    TYPING_VALUES,
    Statement,
)

ORDINAL_KEY = "spark.sql.orderByOrdinal"
DRAW_LIMIT = 20
NESTED_VALUES = (
    "named_struct('m', map('', 0))",
    "array(map('', 0))",
    "named_struct('v', parse_json('1'))",
    "array(parse_json('1'))",
    "map('', array(0))",
    "array(array(0))",
    "named_struct('a', array(0), 'b', named_struct('c', 0))",
    "array(CAST('1 day' AS INTERVAL))",
)
SORT_VALUES = TYPING_VALUES + NESTED_VALUES
STRUCT, ARRAY, MAP = (
    TYPING_VALUES.index("named_struct('a', 0)"),
    TYPING_VALUES.index("array(0)"),
    TYPING_VALUES.index("map('', 0)"),
)
SELECTS = (
    "a",
    "b",
    "a, b",
    "*",
    "a AS x",
    "a AS b",
    "b AS a",
    "b AS a, a AS b",
    "a AS A",
    "a AS x, b",
    "a, a",
    "a AS x, b AS x",
    "p.a",
    "a + 1 AS a",
    "a + 1 AS x",
    "b, *",
)
KEYS = (
    "a",
    "b",
    "x",
    "A",
    "B",
    "X",
    "p.a",
    "p.b",
    "P.A",
    "q.a",
    "p.x",
    "a, b",
    "b, a",
    "a, a",
    "x, b",
    "nope",
    "current_date",
    "a + 1",
    "b IS NULL",
    "x + 1",
    "coalesce(b, a)",
)
PATH_SELECTS = ("a", "b", "a, b", "a AS x", "*", "a.a", "b AS x")
PATH_KEYS = (
    "a.a",
    "a.A",
    "A.a",
    "p.a.a",
    "x.a",
    "b[0]",
    "b[0] + 1",
    "b['']",
    "a['a']",
    "element_at(b, 1)",
    "a.nope",
    "a.a, b",
)
ORDINAL_SELECTS = ("a", "a, b", "*", "a AS x, b", "b, a", "a, *")
ORDINAL_KEYS = (
    "1",
    "2",
    "3",
    "0",
    "-1",
    "1L",
    "1 + 1",
    "CAST(2 AS INT)",
    "2147483648",
    "1, 2",
    "2, a",
    "2, b",
    "2 DESC",
    "'1'",
    "1.0",
    "(1)",
    "+1",
)
DIRECTIONS = (
    "",
    " ASC",
    " DESC",
    " NULLS FIRST",
    " NULLS LAST",
    " ASC NULLS LAST",
    " DESC NULLS FIRST",
    " DESC NULLS LAST",
    " asc nulls first",
)
ALL_FORMS = (
    "SELECT a, b FROM {v} ORDER BY ALL",
    "SELECT a, b FROM {v} ORDER BY ALL DESC",
    "SELECT b, a FROM {v} ORDER BY all NULLS LAST",
    "SELECT a, b FROM {v} ORDER BY ALL, a",
    "SELECT a, b FROM {v} ORDER BY `all`",
    "SELECT a AS all, b FROM {v} ORDER BY ALL DESC",
    "SELECT a, b AS `ALL` FROM {v} ORDER BY all",
    "SELECT * FROM {v} ORDER BY ALL",
    "SELECT a FROM (SELECT a, b AS all FROM {v}) s ORDER BY ALL",
    "SELECT a FROM {v} ORDER BY all.a",
    "SELECT a AS x, b FROM {v} ORDER BY ALL ASC NULLS LAST",
    "SELECT a FROM {v} UNION SELECT b FROM q ORDER BY ALL",
    "SELECT a, b FROM {v} SORT BY ALL",
)
ABOVE_FORMS = (
    "SELECT a FROM {v} UNION SELECT b FROM q ORDER BY {k}",
    "SELECT a FROM {v} UNION ALL SELECT b FROM q ORDER BY {k}",
    "SELECT a AS x FROM {v} INTERSECT SELECT b FROM q ORDER BY {k}",
    "SELECT a, b FROM {v} EXCEPT SELECT b, a FROM q ORDER BY {k}",
    "SELECT * FROM (SELECT a, b FROM {v}) s ORDER BY {k}",
    "SELECT x FROM (SELECT a AS x, b FROM {v}) s ORDER BY {k}",
    "SELECT * FROM (SELECT a FROM {v} ORDER BY {k}) s",
    "SELECT * FROM (SELECT a FROM {v} ORDER BY {k} LIMIT 1) s",
    "SELECT * FROM (SELECT a, b FROM {v} ORDER BY {k}) ORDER BY a",
    "WITH c AS (SELECT a, b FROM {v}) SELECT a FROM c ORDER BY {k}",
    "WITH c AS (SELECT a FROM {v} ORDER BY {k}) SELECT * FROM c",
    "SELECT a FROM {v} WHERE b IS NOT NULL ORDER BY {k}",
    "SELECT a FROM {v} ORDER BY {k} LIMIT 1",
    "SELECT a FROM {v} ORDER BY {k} OFFSET 1",
    "SELECT a FROM {v} ORDER BY {k} LIMIT 1 OFFSET 1",
    "SELECT * FROM VALUES (1, 2), (3, 4) AS v(a, b) ORDER BY {k}",
    "VALUES (1, 2), (3, 4) ORDER BY {k}",
    "SELECT a FROM {v} GROUP BY a ORDER BY {k}",
    "SELECT max(a) AS a FROM {v} ORDER BY {k}",
    "SELECT a FROM {v} ORDER BY max({k})",
    "SELECT p.a FROM p JOIN q ON true ORDER BY {k}",
    "SELECT a FROM {v} ORDER BY rank() OVER (ORDER BY {k})",
    "SELECT a FROM {v} ORDER BY (SELECT 1), {k}",
    "SELECT a FROM {v} ORDER BY {k} DESC LIMIT 2",
    "(SELECT a FROM {v} ORDER BY {k}) UNION SELECT b FROM q",
    "SELECT a FROM {v} ORDER BY {k}, a + b",
)
ABOVE_KEYS = ("a", "b", "x", "1", "2", "p.a", "s.a", "c.b", "col1", "v.b", "A", "s.b")
DISTINCT_FORMS = (
    "SELECT DISTINCT {s} FROM {v}",
    "SELECT DISTINCT {s} FROM {v} ORDER BY {k}",
    "SELECT DISTINCT {s} FROM {v} ORDER BY {k} DESC",
    "SELECT DISTINCT {s} FROM {v} WHERE b IS NOT NULL ORDER BY {k}",
    "SELECT DISTINCT {s} FROM {v} ORDER BY {k} LIMIT 1",
    "SELECT * FROM (SELECT DISTINCT {s} FROM {v}) s ORDER BY {k}",
    "SELECT DISTINCT {s} FROM {v} UNION SELECT b FROM q",
    "SELECT ALL {s} FROM {v} ORDER BY {k}",
)
DISTINCT_SELECTS = ("a", "a, b", "*", "a AS x", "b", "p.a", "a, a", "a + 1 AS a", "b AS a", "(a)")
SORTBY_FORMS = (
    "SELECT a FROM {v} SORT BY a",
    "SELECT a FROM {v} SORT BY b DESC",
    "SELECT a FROM {v} DISTRIBUTE BY a",
    "SELECT a FROM {v} CLUSTER BY a",
    "SELECT a FROM {v} DISTRIBUTE BY b SORT BY a",
    "SELECT a FROM {v} ORDER BY a SORT BY a",
)
SORT_SHAPES = (
    "names",
    "paths",
    "ordinals",
    "directions",
    "types",
    "all",
    "above",
    "distinct",
    "sortby",
)
SORT_WEIGHTS = {
    "names": 5,
    "paths": 2,
    "ordinals": 3,
    "directions": 2,
    "types": 5,
    "all": 1,
    "above": 4,
    "distinct": 4,
    "sortby": 1,
}


def pair_view(left: str, right: str) -> list[str]:
    """Return the setup of the pair views p and q over two written values."""
    return [f"CREATE TEMPORARY VIEW p AS SELECT {left} AS a, {right} AS b", NULLABLE_VIEW]


def _cell(setup: list[str], question: str, settings: list[tuple[str, str]]) -> Statement:
    return Statement(shape="", settings=settings, iceberg=False, setup=setup, question=question)


def _case(draws: Draws) -> list[tuple[str, str]]:
    return [(CASE_KEY, "true" if draws.below(3) == 0 else "false")]


def _value(draws: Draws) -> str:
    return draws.pick(SORT_VALUES)


def _plain_pair(draws: Draws) -> list[str]:
    if draws.below(3) == 0:
        return pair_view(_value(draws), _value(draws))
    return pair_view("0", "''")


def _names(draws: Draws) -> Statement:
    select, key = draws.pick(SELECTS), draws.pick(KEYS)
    view = draws.pick(("p", "q"))
    text = f"SELECT {select} FROM {view} ORDER BY {key}{draws.pick(DIRECTIONS)}"
    return _cell(_plain_pair(draws), text, _case(draws))


def _paths(draws: Draws) -> Statement:
    left = TYPING_VALUES[STRUCT]
    right = TYPING_VALUES[draws.pick((ARRAY, MAP))]
    select, key = draws.pick(PATH_SELECTS), draws.pick(PATH_KEYS)
    text = f"SELECT {select} FROM {draws.pick(('p', 'q'))} ORDER BY {key}"
    return _cell(pair_view(left, right), text, _case(draws))


def _ordinals(draws: Draws) -> Statement:
    select, key = draws.pick(ORDINAL_SELECTS), draws.pick(ORDINAL_KEYS)
    settings = [(ORDINAL_KEY, "false")] if draws.below(4) == 0 else []
    text = f"SELECT {select} FROM {draws.pick(('p', 'q'))} ORDER BY {key}"
    return _cell(_plain_pair(draws), text, settings)


def _directions(draws: Draws) -> Statement:
    count = 1 + draws.below(3)
    written = ("a", "b", "1", "2", "x", "a + 1")
    keys = ", ".join(draws.pick(written) + draws.pick(DIRECTIONS) for _ in range(count))
    select = draws.pick(("a, b", "a AS x, b", "*"))
    text = f"SELECT {select} FROM {draws.pick(('p', 'q'))} ORDER BY {keys}"
    return _cell(pair_view("0", "CAST(NULL AS INT)"), text, [])


def _types(draws: Draws) -> Statement:
    left, right = _value(draws), _value(draws)
    form = draws.pick(
        (
            "SELECT a FROM {v} ORDER BY a",
            "SELECT a, b FROM {v} ORDER BY b DESC",
            "SELECT b FROM {v} ORDER BY a",
            "SELECT a FROM {v} ORDER BY 1",
            "SELECT DISTINCT a FROM {v}",
            "SELECT DISTINCT a, b FROM {v} ORDER BY a",
        )
    )
    text = form.format(v=draws.pick(("p", "q")))
    return _cell(pair_view(left, right), text, [(ANSI_KEY, draws.pick(("true", "false")))])


def _all(draws: Draws) -> Statement:
    text = draws.pick(ALL_FORMS).format(v=draws.pick(("p", "q")))
    return _cell(_plain_pair(draws), text, _case(draws))


def _above(draws: Draws) -> Statement:
    form, key = draws.pick(ABOVE_FORMS), draws.pick(ABOVE_KEYS)
    text = form.format(v=draws.pick(("p", "q")), k=key)
    return _cell(_plain_pair(draws), text, _case(draws))


def _distinct(draws: Draws) -> Statement:
    form, select = draws.pick(DISTINCT_FORMS), draws.pick(DISTINCT_SELECTS)
    key = draws.pick(("a", "b", "x", "1", "p.a", "A", "a + 1", "b, a"))
    text = form.format(s=select, v=draws.pick(("p", "q")), k=key)
    return _cell(_plain_pair(draws), text, _case(draws))


def _sortby(draws: Draws) -> Statement:
    text = draws.pick(SORTBY_FORMS).format(v=draws.pick(("p", "q")))
    return _cell(_plain_pair(draws), text, [])


SORT_DRAWERS = {
    "names": _names,
    "paths": _paths,
    "ordinals": _ordinals,
    "directions": _directions,
    "types": _types,
    "all": _all,
    "above": _above,
    "distinct": _distinct,
    "sortby": _sortby,
}


def draw_sorted(seed: int, count: int) -> list[Statement]:
    """Draw distinct ORDER BY and SELECT DISTINCT statements, shape first, from one stream."""
    draws = Draws(seed)
    wheel = [shape for shape in SORT_SHAPES for _ in range(SORT_WEIGHTS[shape])]
    out: list[Statement] = []
    seen: set[str] = set()
    for _ in range(count * DRAW_LIMIT):
        if len(out) == count:
            break
        shape = draws.pick(wheel)
        drawn = SORT_DRAWERS[shape](draws)
        key = repr((drawn["settings"], drawn["setup"], drawn["question"]))
        if key in seen:
            continue
        seen.add(key)
        drawn["shape"] = shape
        out.append(drawn)
    return out


def sorted_world() -> list[Statement]:
    """Return the columns of each pair view the sorted shapes read, each value on each side."""
    out: list[Statement] = []
    for at, value in enumerate(SORT_VALUES):
        following = SORT_VALUES[(at + 1) % len(SORT_VALUES)]
        for name in ("p", "q"):
            statement = _cell(pair_view(value, following), f"SELECT * FROM {name}", [])
            statement["shape"] = "world"
            out.append(statement)
    return out
