from __future__ import annotations

from collections import Counter
from pathlib import Path
from typing import TypedDict

from repark_parity.recorder.form import line, unescape
from repark_parity.recorder.generator import Draws

GRID_TABLE = (
    "CREATE TABLE ice.ns.t (k INT, t STRUCT<k: INT, x: INT>, a STRUCT<k: INT>, "
    "ns STRUCT<t: STRUCT<k: INT>>, ice STRUCT<ns: STRUCT<t: STRUCT<k: INT>>>, "
    "st STRUCT<x: INT, y: STRUCT<z: INT>>, m MAP<STRING, INT>, arr ARRAY<INT>, s STRING, "
    "b BOOLEAN) USING iceberg"
)
NAMESPACE = "CREATE NAMESPACE ice.ns"
GRID_VIEW = "CREATE TEMPORARY VIEW t AS SELECT * FROM ice.ns.t"
USE_NS = "USE ice.ns"
NULLABLE_VIEW = "CREATE TEMPORARY VIEW q AS SELECT p.* FROM (SELECT 1 AS one) LEFT JOIN p ON true"
CASE_KEY = "spark.sql.caseSensitive"
ANSI_KEY = "spark.sql.ansi.enabled"
TYPING_VALUES = (
    "NULL",
    "true",
    "CAST(0 AS TINYINT)",
    "CAST(0 AS SMALLINT)",
    "0",
    "0L",
    "CAST(0 AS FLOAT)",
    "0D",
    "CAST(0BD AS DECIMAL(1,0))",
    "CAST(0BD AS DECIMAL(10,0))",
    "CAST(0.0BD AS DECIMAL(10,2))",
    "CAST(0BD AS DECIMAL(20,0))",
    "CAST(0BD AS DECIMAL(38,0))",
    "CAST(0.0BD AS DECIMAL(38,18))",
    "CAST(0.0BD AS DECIMAL(38,38))",
    "''",
    "'' COLLATE UTF8_LCASE",
    "'' COLLATE UNICODE_CI",
    "'' COLLATE UTF8_BINARY_RTRIM",
    "X''",
    "DATE'2000-01-01'",
    "TIMESTAMP'2000-01-01 00:00:00'",
    "TIMESTAMP_NTZ'2000-01-01 00:00:00'",
    "CAST('1 day' AS INTERVAL)",
    "INTERVAL '1' YEAR",
    "INTERVAL '1-1' YEAR TO MONTH",
    "INTERVAL '1' MONTH",
    "INTERVAL '1' DAY",
    "INTERVAL '1 1' DAY TO HOUR",
    "INTERVAL '1 1:1' DAY TO MINUTE",
    "INTERVAL '1 1:1:1' DAY TO SECOND",
    "INTERVAL '1' HOUR",
    "INTERVAL '1:1' HOUR TO MINUTE",
    "INTERVAL '1:1:1' HOUR TO SECOND",
    "INTERVAL '1' MINUTE",
    "INTERVAL '1:1' MINUTE TO SECOND",
    "INTERVAL '1' SECOND",
    "parse_json('1')",
    "array(0)",
    "array(CAST(NULL AS INT))",
    "array('')",
    "named_struct('a', 0)",
    "named_struct('a', CAST(NULL AS INT))",
    "named_struct('A', 0)",
    "CAST(named_struct('a', CAST(NULL AS INT)) AS STRUCT<a: INT COMMENT 'x'>)",
    "map('', 0)",
    "CAST(NULL AS INT)",
)
SHAPES = ("derived", "cte", "inline", "limit", "set")
SET_OPERATORS = (
    "UNION",
    "UNION ALL",
    "UNION DISTINCT",
    "INTERSECT",
    "INTERSECT ALL",
    "INTERSECT DISTINCT",
    "EXCEPT",
    "EXCEPT ALL",
    "EXCEPT DISTINCT",
    "MINUS",
    "MINUS ALL",
)
GRID_COLUMNS = ("k", "t", "a", "ns", "ice", "st", "m", "arr", "s", "b")
LIMIT_VALUES = (
    "1",
    "0",
    "2147483647",
    "1 + 1",
    "CAST(1 AS TINYINT)",
    "1L",
    "'1'",
    "-1",
    "NULL",
    "CAST(NULL AS INT)",
    "a",
    "ALL",
    "1.5",
    "rand()",
)


class Statement(TypedDict):
    """One drawn statement: its shape, settings, whether it reads Iceberg, its setup and text."""

    shape: str
    settings: list[tuple[str, str]]
    iceberg: bool
    setup: list[str]
    question: str


def _grid(question: str, draws: Draws, view: bool = True, used: bool = False) -> Statement:
    setup = [NAMESPACE, GRID_TABLE]
    if view:
        setup.append(GRID_VIEW)
    if used:
        setup.append(USE_NS)
    sensitive = "true" if draws.below(4) == 0 else "false"
    return Statement(
        shape="",
        settings=[(CASE_KEY, sensitive)],
        iceberg=True,
        setup=setup,
        question=question,
    )


def _pair_view(left: int, right: int) -> list[str]:
    values = f"{TYPING_VALUES[left]} AS a, {TYPING_VALUES[right]} AS b"
    return [f"CREATE TEMPORARY VIEW p AS SELECT {values}", NULLABLE_VIEW]


def _plain(setup: list[str], question: str, ansi: str | None = None) -> Statement:
    settings = [] if ansi is None else [(ANSI_KEY, ansi)]
    return Statement(shape="", settings=settings, iceberg=False, setup=setup, question=question)


def _source(draws: Draws) -> str:
    return draws.pick(("t", "ice.ns.t", "t AS r", "ice.ns.t r"))


def _derived(draws: Draws) -> Statement:
    source = _source(draws)
    inner = draws.pick(("k", "k, s", "*", "k AS x, s", "st, arr", "k + 1 AS j", "s, k"))
    alias = draws.pick(("", " s", " AS s", " S"))
    choice = draws.below(12)
    if choice == 0:
        names = draws.pick(("(x)", "(x, y)", "(x, y, z)", "(X, x)"))
        text = f"SELECT * FROM (SELECT k, s FROM {source}) AS s{names}"
    elif choice == 1:
        depth = 2 + draws.below(2)
        text = f"SELECT {inner} FROM {source}"
        for level in range(depth):
            text = f"SELECT * FROM ({text}) d{level}"
    elif choice == 2:
        star = draws.pick(("s.*", "S.*", "t.*", "r.*", "d.*", "ice.ns.t.*"))
        text = f"SELECT {star} FROM (SELECT {inner} FROM {source}) s"
    elif choice == 3:
        outer = draws.pick(("t.k", "r.k", "ice.ns.t.k", "ns.t.k", "s.k", "s.t.k", "k"))
        text = f"SELECT {outer} FROM (SELECT k, t FROM {source}){alias}"
    elif choice == 4:
        twice = draws.pick(("k, k", "k, K", "k AS s, s", "k AS x, s AS x", "*, k"))
        outer = draws.pick(("*", "k", "x", "s", "s.*"))
        text = f"SELECT {outer} FROM (SELECT {twice} FROM {source}) s"
    elif choice == 5:
        hidden = draws.pick(("_file", "_pos", "_spec_id", "_partition"))
        inner = draws.pick(("*", "k", f"k, {hidden}"))
        text = f"SELECT {hidden} FROM (SELECT {inner} FROM ice.ns.t) s"
    elif choice == 6:
        outer = draws.pick(("x", "s.x", "k", "s.k"))
        text = f"SELECT {outer} FROM (SELECT k FROM {source}) AS s(x)"
    elif choice == 7:
        where = draws.pick(("k > 1", "s.k > 1", "x > 1", "t.k > 1"))
        text = f"SELECT * FROM (SELECT k, s FROM {source}) s WHERE {where}"
    elif choice == 8:
        text = f"SELECT __auto_generated_subquery_name.k FROM (SELECT k FROM {source})"
    elif choice == 9:
        path = draws.pick(("st.x", "s.st.y.z", "arr[0]", "m['a']", "st.*"))
        text = f"SELECT {path} FROM (SELECT st, arr, m FROM {source}) s"
    elif choice == 10:
        text = f"SELECT * FROM (SELECT * FROM (SELECT {inner} FROM {source}) s) s"
    else:
        text = f"SELECT {draws.pick(('*', 'k', 's.k'))} FROM (SELECT {inner} FROM {source}){alias}"
    return _grid(text, draws, view=draws.below(4) != 0, used=draws.below(2) == 0)


def _cte(draws: Draws) -> Statement:
    source = _source(draws)
    name = draws.pick(("c", "C", "t", "x"))
    used = name if draws.below(4) else name.swapcase()
    choice = draws.below(12)
    if choice == 0:
        text = f"WITH {name} AS (SELECT k, s FROM {source}) SELECT * FROM {used}"
    elif choice == 1:
        text = (
            f"WITH a AS (SELECT k, s FROM {source}), b AS (SELECT k FROM a) "
            f"SELECT {draws.pick(('*', 'k', 'b.k', 'a.k'))} FROM b"
        )
    elif choice == 2:
        text = f"WITH t AS (SELECT 1 AS z) SELECT {draws.pick(('*', 'z', 't.z', 'k'))} FROM t"
        return _grid(text, draws, view=draws.below(2) == 0, used=True)
    elif choice == 3:
        text = (
            "WITH c AS (SELECT 1 AS z) SELECT * FROM "
            f"(WITH c AS (SELECT 2 AS {draws.pick(('y', 'z'))}) SELECT * FROM c)"
        )
    elif choice == 4:
        names = draws.pick(("(x)", "(x, y)", "(x, y, z)", "(X, x)"))
        text = f"WITH c{names} AS (SELECT k, s FROM {source}) SELECT * FROM c"
    elif choice == 5:
        text = f"WITH c AS (SELECT nope FROM {source}) SELECT 1 AS one"
    elif choice == 6:
        text = (
            f"WITH c AS (SELECT k FROM {source}) "
            f"SELECT * FROM c {draws.pick(('UNION ALL', 'UNION', 'EXCEPT'))} SELECT * FROM c"
        )
    elif choice == 7:
        text = (
            f"WITH c AS (SELECT k FROM {source}), d AS (SELECT * FROM c), "
            "e AS (SELECT k AS j FROM c) SELECT * FROM d UNION ALL SELECT * FROM e"
        )
    elif choice == 8:
        text = (
            "WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM r WHERE n < 3) "
            "SELECT * FROM r"
        )
    elif choice == 9:
        text = (
            "WITH c AS (SELECT 1 AS z) SELECT * FROM (WITH d AS (SELECT * FROM c) SELECT * FROM d)"
        )
    elif choice == 10:
        text = (
            f"WITH b AS (SELECT * FROM a), a AS (SELECT k FROM {source}) "
            f"SELECT * FROM {draws.pick(('a', 'b'))}"
        )
    else:
        alias = draws.pick(("x", "AS x", "AS X"))
        outer = draws.pick(("x.k", "c.k", "X.k", "k", "x.*", "c.*"))
        text = f"WITH c AS (SELECT k, s FROM {source}) SELECT {outer} FROM c {alias}"
    return _grid(text, draws, view=draws.below(4) != 0, used=draws.below(2) == 0)


def _value(draws: Draws) -> str:
    return TYPING_VALUES[draws.below(len(TYPING_VALUES))]


def _inline(draws: Draws) -> Statement:
    choice = draws.below(8)
    if choice < 3:
        left, right = _value(draws), _value(draws)
        rows = f"({left}), ({right})"
        if draws.below(3) == 0:
            rows += f", ({_value(draws)})"
        text = f"SELECT * FROM VALUES {rows}"
    elif choice == 3:
        count = 1 + draws.below(3)
        rows = ", ".join(draws.pick(("(1, 'a')", "(NULL, 'b')", "(2, NULL)")) for _ in range(count))
        alias = draws.pick(("", " AS v", " v(x, y)", " AS v(x)", " AS v(x, y, z)", " AS v(X, x)"))
        text = f"SELECT * FROM VALUES {rows}{alias}"
    elif choice == 4:
        rows = draws.pick(("(1, 2), (3)", "(1), (2, 3)", "(1, 2), (3, 4, 5)"))
        text = f"SELECT * FROM VALUES {rows}"
    elif choice == 5:
        value = draws.pick(("k", "rand()", "current_date()", "1 + 1", "uuid()", "abs(-1)"))
        text = f"SELECT * FROM VALUES ({value})"
    elif choice == 6:
        outer = draws.pick(("*", "x", "v.x", "col1", "v.col1"))
        names = draws.pick(("", "(x)"))
        text = f"SELECT {outer} FROM (VALUES (1), (2)) AS v{names}"
    else:
        rows = draws.pick(("1, 2, 3", "(1), (2)", "1", "(1, 'a')"))
        text = f"VALUES {rows}"
    return _plain([], text, draws.pick(("true", "false")))


def _limit(draws: Draws) -> Statement:
    clause = draws.pick(("LIMIT", "OFFSET", "LIMIT 1 OFFSET", "LIMIT {} OFFSET 1"))
    value = draws.pick(LIMIT_VALUES)
    tail = clause.format(value) if "{}" in clause else f"{clause} {value}"
    body = draws.pick(("SELECT a FROM p", "SELECT a, b FROM q", "SELECT * FROM p WHERE a > 0"))
    setup = _pair_view(4, 15)
    return _plain(setup, f"{body} {tail}", draws.pick(("true", "false")))


def _set(draws: Draws) -> Statement:
    left, right = draws.below(len(TYPING_VALUES)), draws.below(len(TYPING_VALUES))
    operator = draws.pick(SET_OPERATORS)
    first, second = draws.pick(("p", "q")), draws.pick(("p", "q"))
    choice = draws.below(10)
    if choice < 6:
        text = f"SELECT a FROM {first} {operator} SELECT b FROM {second}"
    elif choice == 6:
        text = f"SELECT a, b FROM {first} {operator} SELECT {draws.pick(('a', 'b, a, b'))} FROM q"
    elif choice == 7:
        upper = draws.pick(("a AS X", "a AS x", "b AS B"))
        text = f"SELECT {upper} FROM {first} {operator} SELECT b AS x FROM {second}"
    elif choice == 8:
        other = draws.pick(SET_OPERATORS)
        text = (
            f"SELECT a FROM {first} {operator} SELECT b FROM {second} "
            f"{other} SELECT {draws.pick(('a', 'b'))} FROM q"
        )
    else:
        inner = f"SELECT a FROM {first} {operator} SELECT b FROM {second}"
        text = draws.pick(
            (
                f"SELECT * FROM ({inner}) s",
                f"WITH c AS ({inner}) SELECT * FROM c",
                f"SELECT a FROM {first} UNION BY NAME SELECT b AS a FROM {second}",
                f"SELECT a, b FROM {first} UNION ALL BY NAME SELECT b, a FROM {second}",
            )
        )
    return _plain(_pair_view(left, right), text, draws.pick(("true", "false")))


AB = "named_struct('a', 1, 'b', 2)"
BA = "named_struct('b', 3, 'a', 4)"
CD = "named_struct('c', 3, 'd', 4)"
STRUCT_SETS = (
    f"SELECT {AB} AS s UNION ALL SELECT {CD} AS t",
    f"SELECT {AB} AS s UNION ALL SELECT {BA} AS s",
    f"SELECT {AB} AS s UNION ALL SELECT named_struct('A', 3, 'B', 4) AS s",
    f"SELECT {AB} AS s UNION DISTINCT SELECT {CD} AS s",
    f"SELECT {AB} AS s UNION SELECT {BA} AS s",
    f"SELECT array({AB}) AS s UNION ALL SELECT array({BA}) AS s",
    f"SELECT array({AB}) AS s UNION SELECT array({CD}) AS s",
    f"SELECT map('k', {AB}) AS s UNION ALL SELECT map('k', {CD}) AS s",
    f"SELECT map('k', {AB}) AS s UNION SELECT map('k', {CD}) AS s",
    f"SELECT named_struct('x', {AB}) AS s UNION ALL SELECT named_struct('y', {CD}) AS s",
    f"SELECT named_struct('x', {AB}) AS s UNION ALL SELECT named_struct('x', {CD}) AS s",
    f"SELECT {AB} AS s UNION ALL SELECT named_struct('c', CAST(NULL AS INT), 'd', 4) AS s",
    f"SELECT named_struct('a', CAST(NULL AS INT), 'b', 2) AS s UNION ALL SELECT {CD} AS s",
    f"SELECT {AB} AS s UNION ALL SELECT CAST(NULL AS STRUCT<b: INT, a: INT>) AS s",
    f"SELECT {AB} AS s UNION ALL SELECT named_struct('c', 3L, 'd', 4) AS s",
    f"SELECT {AB} AS s UNION ALL SELECT named_struct('a', 3L, 'b', 4) AS s",
    f"SELECT {AB} AS s UNION ALL SELECT named_struct('A', 3L, 'B', 4) AS s",
    f"SELECT {AB} AS s UNION ALL SELECT named_struct('c', 3) AS s",
    f"SELECT {AB} AS s UNION ALL SELECT {BA} UNION ALL SELECT named_struct('c', 5, 'd', 6)",
    f"SELECT {AB} AS s UNION ALL SELECT {BA} UNION ALL SELECT named_struct('a', 5L, 'b', 6)",
    f"SELECT {AB} AS s UNION SELECT {CD} UNION ALL SELECT named_struct('e', 5, 'f', 6)",
    f"SELECT {AB} AS s, 1 AS x UNION ALL SELECT {CD}, 2L",
    f"SELECT {AB} AS s, 1 AS x UNION ALL SELECT {CD}, '2'",
    f"SELECT s.a, s.b FROM (SELECT {AB} AS s UNION ALL SELECT {BA} AS s) u",
    f"SELECT s.c FROM (SELECT {AB} AS s UNION ALL SELECT {CD} AS s) u",
    "SELECT named_struct('a', 'x', 'b', 1) AS s "
    "UNION ALL SELECT named_struct('c', 'y', 'd', 2) AS s",
    f"SELECT array({AB}) AS s UNION ALL SELECT array({CD}, NULL) AS s",
    f"SELECT named_struct('x', {AB}) AS s "
    "UNION ALL SELECT named_struct('x', named_struct('c', 3L, 'd', 4)) AS s",
    f"WITH c AS (SELECT {AB} AS s) SELECT * FROM c UNION ALL SELECT {BA}",
    f"SELECT {AB} AS s INTERSECT SELECT {BA} AS s",
    f"SELECT {AB} AS s INTERSECT ALL SELECT {CD} AS s",
    f"SELECT {AB} AS s INTERSECT SELECT named_struct('A', 1, 'B', 2) AS s",
    f"SELECT {AB} AS s EXCEPT SELECT {BA} AS s",
    f"SELECT {AB} AS s EXCEPT ALL SELECT {CD} AS s",
    f"SELECT {AB} AS s EXCEPT SELECT named_struct('A', 1, 'B', 2) AS s",
    f"SELECT array({AB}) AS s EXCEPT SELECT array({CD}) AS s",
    f"SELECT {AB} IN (SELECT {BA}) AS r",
    f"SELECT {AB} NOT IN (SELECT {CD}) AS r",
    f"SELECT {AB} IN (SELECT named_struct('A', 1, 'B', 2)) AS r",
    f"SELECT {AB} IN (SELECT named_struct('c', 1L, 'd', 2)) AS r",
    f"SELECT {AB} IN ({BA}) AS r",
)
NESTED_A = "named_struct('p', named_struct('a', 1))"
NESTED_B = "named_struct('q', named_struct('b', CAST(NULL AS INT)))"
WIDENED_STRUCT_SETS = (
    f"SELECT {NESTED_A} AS s, 1 AS x UNION ALL SELECT {NESTED_B}, 2L",
    f"SELECT 1 AS x, {NESTED_A} AS s UNION ALL SELECT 2L, {NESTED_B}",
    f"SELECT {NESTED_A} AS s, named_struct('x', 1) AS t "
    f"UNION ALL SELECT {NESTED_B}, named_struct('x', 2L)",
    f"SELECT {NESTED_A} AS s, 1 AS x UNION ALL SELECT {NESTED_B}, 2L "
    "UNION ALL SELECT named_struct('r', named_struct('c', 3)), 3",
)
GROUPED = "VALUES (1, 2), (1, 3), (2, NULL)"
GROUPED_ORDERS_ALL = (
    f"SELECT `all`, sum(b) FROM {GROUPED} t(all, b) GROUP BY `all` ORDER BY ALL",
    f"SELECT a AS all, sum(b) FROM {GROUPED} t(a, b) GROUP BY a ORDER BY ALL",
    f"SELECT a, b AS all FROM {GROUPED} t(a, b) GROUP BY a, b ORDER BY ALL",
    f"SELECT a, count(*) FROM {GROUPED} t(a, all) GROUP BY a ORDER BY ALL",
    f"SELECT a, sum(b) FROM {GROUPED} t(a, b) GROUP BY a ORDER BY ALL",
    f"SELECT `ALL`, sum(b) FROM {GROUPED} t(ALL, b) GROUP BY `ALL` ORDER BY ALL",
    f"SELECT a AS `ALL`, sum(b) FROM {GROUPED} t(a, b) GROUP BY a ORDER BY ALL",
)


UNIT_TS = "TIMESTAMP'2000-01-01 00:00:00'"
UNIT_NTZ = "TIMESTAMP_NTZ'2000-01-01 00:00:00'"
UNIT_DATE = "DATE'2000-01-01'"
DATETIME_UNITS = (
    "YEAR",
    "QUARTER",
    "MONTH",
    "WEEK",
    "DAY",
    "DAYOFYEAR",
    "HOUR",
    "MINUTE",
    "SECOND",
    "MILLISECOND",
    "MICROSECOND",
)
UNIT_ADDS = ", ".join(f"TIMESTAMPADD({unit}, 1, {UNIT_TS})" for unit in DATETIME_UNITS)
UNIT_DIFFS = ", ".join(f"TIMESTAMPDIFF({unit}, {UNIT_TS}, {UNIT_TS})" for unit in DATETIME_UNITS)
UNIT_QUANTITIES = ", ".join(
    f"TIMESTAMPADD(HOUR, {quantity}, {UNIT_TS})"
    for quantity in ("1L", "1.5", "1.5D", "'2'", "NULL", "CAST(1 AS TINYINT)", "CAST(1 AS FLOAT)")
)
UNIT_FORM_STATEMENTS: tuple[tuple[tuple[int, int] | None, str], ...] = (
    (None, f"SELECT {UNIT_ADDS}"),
    (None, f"SELECT {UNIT_DIFFS}"),
    (
        None,
        f"SELECT DATEADD(hour, 1, {UNIT_DATE}), DATE_ADD(Minute, 1, {UNIT_NTZ}), "
        f"timestampadd(day, 1, '2000-01-01 00:00:00'), dateadd(MicroSecond, 1, {UNIT_TS})",
    ),
    (
        None,
        f"SELECT DATEDIFF(HOUR, {UNIT_DATE}, {UNIT_TS}), DATE_DIFF(day, {UNIT_NTZ}, {UNIT_NTZ}), "
        f"TIMEDIFF(Second, '2000-01-01', NULL), timestampdiff(week, {UNIT_DATE}, {UNIT_NTZ})",
    ),
    (
        None,
        f"SELECT date_add({UNIT_DATE}, 1), DATE_ADD(DAY, 1, {UNIT_DATE}), "
        f"dateadd({UNIT_DATE}, 1), DATEADD(DAY, 1, {UNIT_DATE})",
    ),
    (
        None,
        f"SELECT datediff({UNIT_DATE}, {UNIT_DATE}), DATEDIFF(DAY, {UNIT_DATE}, {UNIT_DATE}), "
        f"date_diff({UNIT_DATE}, {UNIT_DATE}), DATE_DIFF(DAY, {UNIT_DATE}, {UNIT_DATE})",
    ),
    (None, f"SELECT {UNIT_QUANTITIES}"),
    (
        None,
        f"SELECT TIMESTAMPADD(DAY, 1, NULL), TIMESTAMPDIFF(DAY, NULL, NULL), "
        f"TIMESTAMPDIFF(DAY, '2000-01-01', {UNIT_DATE}), TIMESTAMPADD(MONTH, 1, '2000-01-31')",
    ),
    (None, f"SELECT TIMESTAMPADD(HOUR, true, {UNIT_TS})"),
    (None, "SELECT TIMESTAMPADD(HOUR, 1, 1)"),
    (None, f"SELECT TIMESTAMPDIFF(HOUR, 1, {UNIT_TS})"),
    (None, f"SELECT TIMESTAMPDIFF(HOUR, {UNIT_TS}, X'00')"),
    (None, f"SELECT TIMESTAMPADD('HOUR', 1, {UNIT_TS})"),
    (None, f'SELECT DATE_DIFF("DAY", {UNIT_DATE}, {UNIT_DATE})'),
    (None, f"SELECT TIMESTAMPADD(NANOSECOND, 1, {UNIT_TS})"),
    (None, f"SELECT `timestampadd`(HOUR, 1, {UNIT_TS})"),
    (None, f"SELECT timestampdiff(WEEKS, {UNIT_TS}, {UNIT_TS})"),
    (None, "SELECT TIMESTAMPADD(HOUR, 1, TIME'10:00:00')"),
    (None, "SELECT interval (-30) day"),
    ((4, 4), "SELECT interval (a + 1) days FROM p"),
    (
        (21, 4),
        "SELECT TIMESTAMPADD(HOUR, b, a), TIMESTAMPDIFF(HOUR, a, a), "
        "DATEADD(DAY, b + 1, a + INTERVAL 1 DAY) FROM p",
    ),
    (
        (21, 4),
        "SELECT TIMESTAMPADD(HOUR, b, a), TIMESTAMPDIFF(HOUR, a, a), "
        "DATEADD(DAY, b + 1, a + INTERVAL 1 DAY) FROM q",
    ),
    (
        (20, 5),
        "SELECT DATEADD(DAY, b, a), DATEDIFF(DAY, a, a), "
        f"TIMESTAMPDIFF(MONTH, a, {UNIT_TS}) FROM q",
    ),
    (
        (22, 10),
        "SELECT TIMESTAMPADD(MONTH, b, a), TIMESTAMPDIFF(MONTH, a, a), "
        f"DATE_DIFF(YEAR, a, {UNIT_TS}) FROM p",
    ),
    ((15, 7), "SELECT TIMESTAMPADD(DAY, b, a), TIMESTAMPDIFF(DAY, a, a) FROM p"),
    ((21, 46), "SELECT TIMESTAMPADD(SECOND, b, a) AS x, TIMESTAMPDIFF(SECOND, a, a) AS y FROM p"),
    ((21, 4), "SELECT TIMESTAMPADD(hour, hour, a) FROM (SELECT a, b AS hour FROM p)"),
    ((21, 4), "SELECT TIMESTAMPADD(`hour`, 1, a) FROM (SELECT a, b AS hour FROM p)"),
    (
        (21, 4),
        "SELECT a FROM p WHERE TIMESTAMPADD(DAY, b, a) > a ORDER BY TIMESTAMPDIFF(DAY, a, a)",
    ),
    ((21, 4), "SELECT max(TIMESTAMPADD(DAY, b, a)) FROM q"),
    ((21, 1), "SELECT TIMESTAMPADD(DAY, b, a) FROM p"),
)


DRAWERS = {"derived": _derived, "cte": _cte, "inline": _inline, "limit": _limit, "set": _set}
WEIGHTS = {"derived": 3, "cte": 3, "inline": 3, "limit": 2, "set": 6}


def draw_statements(seed: int, count: int) -> list[Statement]:
    """Draw statements of the five shapes, the shape first and then its axes, from one stream."""
    draws = Draws(seed)
    wheel = [shape for shape in SHAPES for _ in range(WEIGHTS[shape])]
    out: list[Statement] = []
    for _ in range(count):
        shape = draws.pick(wheel)
        drawn = DRAWERS[shape](draws)
        drawn["shape"] = shape
        out.append(drawn)
    return out


def world_statements() -> list[Statement]:
    """Return the columns of every pair view: each typing value once on each side of p and q."""
    out: list[Statement] = []
    for at in range(len(TYPING_VALUES)):
        for name in ("p", "q"):
            pair = _pair_view(at, (at + 1) % len(TYPING_VALUES))
            statement = _plain(pair, f"SELECT * FROM {name}")
            statement["shape"] = "world"
            out.append(statement)
    return out


def corpus_statements(path: Path) -> list[Statement]:
    """Read stored corpus statements, one escaped statement per line, each once."""
    seen: set[str] = set()
    out: list[Statement] = []
    for raw in path.read_text(encoding="utf-8").splitlines():
        text = unescape(raw)
        if text in seen:
            continue
        seen.add(text)
        statement = _plain([], text)
        statement["shape"] = "corpus"
        out.append(statement)
    return out


def request_of(cell: str, statement: Statement) -> list[str]:
    """Return one binding request for a statement."""
    lines = [line("cell", cell), line("kind", "binding")]
    lines.extend(line("setting", key, value) for key, value in statement["settings"])
    if statement["iceberg"]:
        lines.append(line("catalog", "iceberg"))
    lines.extend(line("setup", text) for text in statement["setup"])
    return [*lines, line("question", statement["question"]), "end"]


def statements_text(cells: list[tuple[str, Statement]]) -> str:
    """Return a requests file holding one request per named statement."""
    return "".join(raw + "\n" for cell, statement in cells for raw in request_of(cell, statement))


def tally(statements: list[Statement]) -> dict[str, int]:
    """Count statements per shape."""
    return dict(Counter(statement["shape"] for statement in statements))


def _ask_in_four_settings(questions: tuple[str, ...], shape: str) -> list[Statement]:
    out: list[Statement] = []
    for question in questions:
        for case in ("false", "true"):
            for ansi in ("true", "false"):
                statement = _plain([], question, ansi)
                statement["settings"].append((CASE_KEY, case))
                statement["shape"] = shape
                out.append(statement)
    return out


def every_struct_set() -> list[Statement]:
    """Return each set operation over structs named apart in both case and both ANSI settings."""
    return _ask_in_four_settings(STRUCT_SETS, "structs")


def every_widened_struct_set() -> list[Statement]:
    """Return each struct UNION beside a column that widens, in both case and both ANSI settings."""
    return _ask_in_four_settings(WIDENED_STRUCT_SETS, "widened")


def every_grouped_order_all() -> list[Statement]:
    """Return each ORDER BY ALL over GROUP BY, with or without a column named all."""
    return _ask_in_four_settings(GROUPED_ORDERS_ALL, "orderall")


def every_unit_form() -> list[Statement]:
    """Return each grammar unit form and interval call in both case and both ANSI settings."""
    out: list[Statement] = []
    for pair, question in UNIT_FORM_STATEMENTS:
        setup = [] if pair is None else _pair_view(*pair)
        for case in ("false", "true"):
            for ansi in ("true", "false"):
                statement = _plain(list(setup), question, ansi)
                statement["settings"].append((CASE_KEY, case))
                statement["shape"] = "unitforms"
                out.append(statement)
    return out
