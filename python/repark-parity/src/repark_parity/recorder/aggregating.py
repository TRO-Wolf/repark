from __future__ import annotations

from repark_parity.recorder.generator import Draws
from repark_parity.recorder.sorting import SORT_VALUES, pair_view, sorted_world
from repark_parity.recorder.statements import ANSI_KEY, CASE_KEY, Statement

ALIASES_KEY = "spark.sql.groupByAliases"
ORDINAL_KEY = "spark.sql.groupByOrdinal"
DRAW_LIMIT = 20
MAP = "map('', 0)"
EXTRA_VALUES = ("1", "named_struct('a', '')")
ONE_ARGUMENT = (
    ("sum", "0", "true"),
    ("avg", "0", "true"),
    ("mean", "0D", "true"),
    ("count", "''", MAP),
    ("min", "0", MAP),
    ("max", "''", MAP),
    ("collect_list", "0", "parse_json('1')"),
    ("array_agg", "''", MAP),
    ("collect_set", "0", MAP),
    ("first", "0", MAP),
    ("first_value", "''", "parse_json('1')"),
    ("last", "0", MAP),
    ("last_value", "0L", MAP),
    ("any_value", "0", MAP),
    ("stddev", "0", "true"),
    ("std", "0D", "''"),
    ("stddev_samp", "0", "true"),
    ("stddev_pop", "0", "true"),
    ("variance", "0", "true"),
    ("var_samp", "0", "array(0)"),
    ("var_pop", "0", "true"),
    ("kurtosis", "0", "true"),
    ("skewness", "0", "true"),
    ("median", "0", "true"),
    ("bool_and", "true", "0"),
    ("every", "true", "''"),
    ("bool_or", "true", "0"),
    ("any", "true", "0"),
    ("some", "true", "0"),
    ("count_if", "true", "0"),
    ("approx_count_distinct", "0", MAP),
    ("bit_and", "0", "0D"),
    ("bit_or", "CAST(0 AS TINYINT)", "true"),
    ("bit_xor", "0L", "''"),
)
TWO_ARGUMENTS = (
    ("corr", "0", "true"),
    ("covar_pop", "0", "true"),
    ("covar_samp", "0D", "true"),
    ("max_by", "0", MAP),
    ("min_by", "''", MAP),
)
SELECTS = (
    "a",
    "a, count(*)",
    "a AS x, count(b)",
    "b AS a, count(*)",
    "a AS b, max(b)",
    "a + 1 AS x, count(*)",
    "*",
    "p.a, sum(b)",
    "A, min(b)",
    "a, b",
    "count(*)",
    "x",
    "a AS x",
    "a + 1, count(*)",
    "b, count(a)",
)
KEYS = (
    "a",
    "b",
    "x",
    "A",
    "X",
    "p.a",
    "P.A",
    "q.a",
    "a + 1",
    "x + 1",
    "a, b",
    "b, a",
    "nope",
    "1",
    "2",
    "a, 1",
    "ALL",
    "all",
    "`all`",
    "(a)",
    "a, a",
    "coalesce(a, b)",
)
ORDINAL_SELECTS = (
    "a, count(*)",
    "count(*), a",
    "*",
    "a, *",
    "a + 1, count(b)",
    "a, b",
    "b, max(a)",
)
ORDINAL_KEYS = ("1", "2", "3", "0", "-1", "1, 2", "2, 1", "1L", "CAST(1 AS INT)", "(1)", "1 + 0")
PATH_FORMS = (
    "SELECT a.a, count(*) FROM {v} GROUP BY a.a",
    "SELECT a.a FROM {v} GROUP BY a",
    "SELECT a, count(*) FROM {v} GROUP BY a.a",
    "SELECT a.A, count(*) FROM {v} GROUP BY a.a",
    "SELECT p.a.a, count(*) FROM {v} GROUP BY a.a",
    "SELECT a.a AS x FROM {v} GROUP BY x",
    "SELECT b[0], count(*) FROM {v} GROUP BY b[0]",
    "SELECT b[0] + 1 FROM {v} GROUP BY b[0]",
    "SELECT a.a + 1 FROM {v} GROUP BY a.a",
    "SELECT max(a.a) FROM {v} GROUP BY a.a",
    "SELECT a.nope FROM {v} GROUP BY a.nope",
    "SELECT a FROM {v} GROUP BY a.a, a",
)
CHECK_SELECTS = (
    "b",
    "a, b",
    "a + 1",
    "a + b",
    "1",
    "'x'",
    "*",
    "count(count(b))",
    "max(a) + 1",
    "a, sum(b) + a",
    "coalesce(a, 0)",
    "max(b), a + 1",
    "a AS x, x",
    "count(b) AS c, c",
    "NULL",
    "a = a",
    "upper(b)",
    "max(b + a)",
    "sum(max(b))",
    "max(b) FILTER (WHERE b > 0)",
    "count(*) OVER ()",
    "current_date()",
    "rand()",
)
CHECK_FORMS = (
    "SELECT {s} FROM {v} GROUP BY a",
    "SELECT {s} FROM {v} GROUP BY a, b",
    "SELECT {s} FROM {v}",
    "SELECT {s} FROM {v} GROUP BY a + 1",
)
CHECK_FIXED = (
    "SELECT a FROM {v} WHERE count(b) > 0 GROUP BY a",
    "SELECT a FROM {v} WHERE max(a) > 0",
    "SELECT a FROM {v} GROUP BY a, count(b)",
    "SELECT count(*) FROM {v} GROUP BY max(a)",
    "SELECT a + 1, count(*) FROM {v} GROUP BY a + 1",
    "SELECT (a + 1) * 2 FROM {v} GROUP BY a + 1",
    "SELECT a + 2 FROM {v} GROUP BY a + 1",
    "SELECT a FROM {v} GROUP BY a + 1",
    "SELECT 1 + a FROM {v} GROUP BY a + 1",
    "SELECT a + 1 AS a FROM {v} GROUP BY a",
    "SELECT a FROM {v} GROUP BY rand()",
    "SELECT count(*) FROM {v} GROUP BY 'x'",
    "SELECT count(*) FROM {v} GROUP BY NULL",
)
CALL_FORMS = (
    "SELECT count(*) FROM {v}",
    "SELECT count(1) FROM {v}",
    "SELECT count(a, b) FROM {v}",
    "SELECT count(DISTINCT a) FROM {v}",
    "SELECT count(DISTINCT a, b) FROM {v}",
    "SELECT count() FROM {v}",
    "SELECT sum(DISTINCT a) FROM {v}",
    "SELECT count(ALL a) FROM {v}",
    "SELECT max(DISTINCT a), min(b) FROM {v}",
    "SELECT count(*), a FROM {v}",
    "SELECT count(*), 1 FROM {v}",
    "SELECT count(*) + 1 AS c FROM {v}",
    "SELECT max(a), min(b) FROM {v}",
    "SELECT count(a) AS n, count(b) FROM {v}",
    "SELECT COUNT(a), Sum(a) FROM {v}",
    "SELECT count(*) AS c FROM {v} WHERE a IS NOT NULL",
    "SELECT max(a) FROM {v} GROUP BY b",
    "SELECT count(a), count(a) FROM {v}",
    "SELECT sum(a) / count(a) FROM {v}",
    "SELECT first(a, true), last(b, false) FROM {v}",
    "SELECT count(DISTINCT a) AS d, count(a) FROM {v} GROUP BY b",
    "SELECT max(a) AS m FROM {v} GROUP BY b",
    "SELECT count(*) FROM {v} GROUP BY ()",
    "SELECT max(a) IGNORE NULLS FROM {v}",
    "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY a) FROM {v}",
)
HAVING_SELECTS = (
    "a, count(*) AS c",
    "a",
    "a AS x",
    "a AS b",
    "count(*)",
    "count(*) AS c",
    "a, max(b)",
    "b AS a, count(*)",
)
HAVING_GROUPS = (" GROUP BY a", "", " GROUP BY a, b", " GROUP BY x", " GROUP BY 1")
HAVING_CONDITIONS = (
    "a > 0",
    "count(*) > 0",
    "c > 0",
    "max(b) > 0",
    "b > 0",
    "nope > 0",
    "x > 0",
    "sum(b) > 0 AND a > 0",
    "count(*)",
    "A > 0",
    "p.a > 0",
    "max(b) > 0 OR min(b) < 0",
    "count(b) = count(*)",
    "max(a) > 0",
    "true",
)
ORDER_SELECTS = ("a, count(*) AS c", "a", "a AS x, max(b)", "count(*) AS c", "a, sum(b)")
ORDER_KEYS = (
    "a",
    "c",
    "count(*)",
    "max(b)",
    "b",
    "x",
    "1",
    "2",
    "A",
    "p.a",
    "max(b) DESC",
    "count(*) + 1",
    "sum(b), a",
    "a + 1",
    "min(a)",
)
ORDER_TAILS = ("", " HAVING count(*) > 0", " LIMIT 1", " HAVING max(b) > 0", " LIMIT 1 OFFSET 1")
ABOVE_FORMS = (
    "SELECT a, count(*) FROM (SELECT a, b FROM {v}) s GROUP BY a",
    "SELECT s.a, count(*) FROM (SELECT a, b FROM {v}) s GROUP BY s.a",
    "SELECT x, max(b) FROM (SELECT a AS x, b FROM {v}) GROUP BY x",
    "WITH c AS (SELECT a, b FROM {v}) SELECT a, max(b) FROM c GROUP BY a",
    "WITH c AS (SELECT a, count(*) AS n FROM {v} GROUP BY a) SELECT * FROM c",
    "SELECT a, count(*) FROM (SELECT a FROM p UNION ALL SELECT b FROM q) s GROUP BY a",
    "SELECT count(*) FROM (SELECT a FROM p UNION SELECT b FROM q)",
    "SELECT * FROM (SELECT a, count(*) AS c FROM {v} GROUP BY a) s WHERE c > 0",
    "SELECT a, count(*) FROM {v} GROUP BY a UNION ALL SELECT a, 1L FROM q",
    "SELECT max(a) FROM VALUES (1), (2) AS t(a)",
    "SELECT a, count(*) FROM {v} WHERE b IS NOT NULL GROUP BY a",
    "SELECT DISTINCT a FROM {v} GROUP BY a, b",
    "SELECT DISTINCT a, count(*) FROM {v} GROUP BY a ORDER BY a",
    "SELECT DISTINCT count(*) FROM {v}",
    "SELECT a, count(*) FROM {v} GROUP BY a LIMIT 1",
    "SELECT p.a, count(*) FROM p JOIN q ON true GROUP BY p.a",
    "SELECT a, count(*) FROM {v} GROUP BY ROLLUP(a)",
    "SELECT a, count(*) FROM {v} GROUP BY CUBE(a)",
    "SELECT a, count(*) FROM {v} GROUP BY GROUPING SETS ((a), ())",
    "SELECT a, count(*) FROM {v} GROUP BY a WITH ROLLUP",
    "SELECT a, grouping(a) FROM {v} GROUP BY a",
    "SELECT a, sum(b) OVER () FROM {v} GROUP BY a, b",
    "SELECT a, (SELECT 1) FROM {v} GROUP BY a",
    "SELECT max(a) FROM (SELECT max(a) AS a FROM {v})",
    "SELECT count(*) FROM {v} AS r GROUP BY r.a",
    "SELECT a, count(*) FROM {v} GROUP BY a SORT BY a",
)
TYPE_FORMS = (
    "SELECT a FROM {v} GROUP BY a",
    "SELECT a, count(*) FROM {v} GROUP BY a",
    "SELECT count(*) FROM {v} GROUP BY a",
    "SELECT max(a) FROM {v}",
    "SELECT count(DISTINCT a) FROM {v}",
    "SELECT sum(a), avg(a) FROM {v}",
    "SELECT b, min(a) FROM {v} GROUP BY b",
    "SELECT collect_set(a) FROM {v}",
    "SELECT first(a), count(a) FROM {v} GROUP BY b",
)
GROUPING_SETS = (
    "SELECT a, b, count(*) FROM {v} GROUP BY ROLLUP(a, b)",
    "SELECT a, b, count(*) FROM {v} GROUP BY CUBE(a, b)",
    "SELECT a, count(*) FROM {v} GROUP BY GROUPING SETS ((a), (a))",
    "SELECT a, b FROM {v} GROUP BY GROUPING SETS ((a, b), (a))",
    "SELECT a FROM {v} GROUP BY GROUPING SETS ((a))",
    "SELECT count(*) FROM {v} GROUP BY GROUPING SETS (())",
    "SELECT a, b, count(*) FROM {v} GROUP BY a, ROLLUP(b)",
    "SELECT a, b FROM {v} GROUP BY a, b GROUPING SETS ((a), (b), ())",
    "SELECT a + 1, count(*) FROM {v} GROUP BY ROLLUP(a)",
    "SELECT a + b AS s, count(*) FROM {v} GROUP BY ROLLUP(a + b)",
    "SELECT a, count(*) FROM {v} GROUP BY ROLLUP(1)",
    "SELECT a AS x, count(*) FROM {v} GROUP BY ROLLUP(x)",
    "SELECT a, b, count(*) FROM {v} GROUP BY a, b WITH CUBE",
    "SELECT a, b, count(*) FROM {v} GROUP BY GROUPING SETS ((a, b), ROLLUP(a, b))",
    "SELECT a, sum(a) FROM {v} GROUP BY ROLLUP(a)",
    "SELECT a, count(*) FROM {v} GROUP BY ROLLUP(a) HAVING count(*) > 0",
    "SELECT a, count(*) FROM {v} GROUP BY ROLLUP(a, b) ORDER BY a",
    "SELECT count(*) FROM {v} GROUP BY ROLLUP(a, b) ORDER BY b",
    "SELECT a, count(DISTINCT b) FROM {v} GROUP BY CUBE(a)",
    "SELECT a, sum(b) OVER () FROM {v} GROUP BY ROLLUP(a, b)",
    "SELECT a, grouping(a) FROM {v} GROUP BY ROLLUP(a)",
    "SELECT count(*) FROM {v} GROUP BY ROLLUP(count(*))",
    "SELECT a FROM {v} GROUP BY ROLLUP(a, b) HAVING b > 0",
    "SELECT b FROM {v} GROUP BY ROLLUP(a)",
    "SELECT coalesce(a, 0) FROM {v} GROUP BY ROLLUP(a)",
    "SELECT a FROM {v} GROUP BY ROLLUP(3)",
    "SELECT a, b FROM {v} GROUP BY GROUPING SETS (a, b)",
    "SELECT a, b FROM {v} GROUP BY CUBE(a), ROLLUP(b)",
    "SELECT DISTINCT a FROM {v} GROUP BY ROLLUP(a, b)",
    "SELECT a, b, count(*) FROM {v} GROUP BY CUBE((a, b))",
    "SELECT a, b, c, count(*) FROM (SELECT a, b, a + b AS c FROM {v}) t GROUP BY CUBE(a, b, c)",
    "SELECT a, b, c, d, count(*) FROM (SELECT a, b, a + b AS c, a - b AS d FROM {v}) t "
    "GROUP BY ROLLUP(a, b, c, d)",
    "SELECT a + b, a AS x, b, count(*) FROM {v} GROUP BY CUBE(a + b, x, 3)",
    "SELECT a, b, a + b, count(*) FROM {v} GROUP BY a, ROLLUP(b), CUBE(a + b)",
    "SELECT a, b, count(*) FROM {v} GROUP BY GROUPING SETS (ROLLUP(a), CUBE(b), (a, b))",
    "SELECT 1 AS one FROM {v} GROUP BY GROUPING SETS (())",
    "SELECT a, b, count(*) FROM {v} GROUP BY GROUPING SETS ((a, a, b), (b, b))",
    "SELECT b, count(DISTINCT a), sum(DISTINCT b) FROM {v} GROUP BY GROUPING SETS ((a), (b), ())",
    "SELECT a, b, sum(b) FROM {v} GROUP BY CUBE(a, b) HAVING a IS NULL OR sum(b) > 0",
    "SELECT a, b, count(*) FROM {v} GROUP BY ROLLUP(a, b) ORDER BY b, count(*) DESC",
    "SELECT s.x, s.n + 1 FROM (SELECT a AS x, count(*) AS n FROM {v} GROUP BY CUBE(a)) s",
    "SELECT a, count(*) FROM {v} GROUP BY ROLLUP(a) "
    "UNION ALL SELECT a, count(*) FROM {v} GROUP BY a",
)
HAVING_ORDERS = (
    "SELECT sum(a) FROM p GROUP BY a HAVING sum(a) > 0 ORDER BY sum(a)",
    "SELECT avg(b) FROM p GROUP BY a HAVING avg(b) > 0 ORDER BY avg(b)",
    "SELECT try_sum(b) FROM p GROUP BY a HAVING try_sum(b) > 0 ORDER BY try_sum(b)",
    "SELECT try_avg(b) FROM q GROUP BY a HAVING try_avg(b) > 0 ORDER BY try_avg(b) DESC",
    "SELECT percentile_approx(b, 0.5) FROM p GROUP BY a"
    " HAVING percentile_approx(b, 0.5) > 0 ORDER BY percentile_approx(b, 0.5)",
    "SELECT a, count(*) FROM p GROUP BY a HAVING count(*) > 0 ORDER BY count(*) DESC",
    "SELECT a, sum(b) FROM p GROUP BY a HAVING sum(b) > 0 ORDER BY max(b)",
    "SELECT a, sum(b) FROM p GROUP BY a HAVING max(b) > 0 ORDER BY sum(b)",
    "SELECT a, sum(b), max(b) FROM p GROUP BY a HAVING max(b) > 0 ORDER BY sum(b)",
    "SELECT a FROM p GROUP BY a HAVING max(b) > 0 ORDER BY min(b)",
    "SELECT a FROM p GROUP BY a HAVING max(b) > 0 ORDER BY max(a)",
    "SELECT a, count(*) FROM p GROUP BY a HAVING count(*) > 0 ORDER BY sum(b)",
    "SELECT count(*) FROM p GROUP BY a HAVING count(*) > 1 ORDER BY max(a)",
    "SELECT sum(b) FROM p GROUP BY a HAVING a > 0 ORDER BY sum(b)",
    "SELECT sum(b) FROM p GROUP BY a HAVING sum(b) > 0 ORDER BY a",
    "SELECT a, sum(b) FROM p GROUP BY a HAVING a > 0 ORDER BY sum(b)",
    "SELECT a, sum(b) FROM p GROUP BY a HAVING a > 0 AND sum(b) > 0 ORDER BY a, sum(b) DESC",
    "SELECT sum(b) AS s FROM p GROUP BY a HAVING s > 0 ORDER BY sum(b)",
    "SELECT sum(b) AS s FROM p GROUP BY a HAVING sum(b) > 0 ORDER BY s",
    "SELECT a AS x, sum(b) AS s FROM p GROUP BY a HAVING x > 0 ORDER BY s, max(b)",
    "SELECT sum(b) AS s FROM p GROUP BY a HAVING s > 0 ORDER BY s + max(b)",
    "SELECT a, sum(b) FROM p GROUP BY a HAVING sum(b) > 0 ORDER BY 2",
    "SELECT a, sum(b) FROM p GROUP BY a HAVING max(b) > 0 ORDER BY 2",
    "SELECT a, sum(b) FROM p GROUP BY a HAVING sum(b) > 0 ORDER BY ALL",
    "SELECT a, sum(b) FROM p GROUP BY a HAVING max(b) > 0 ORDER BY ALL",
    "SELECT DISTINCT sum(b) FROM p GROUP BY a HAVING sum(b) > 0 ORDER BY sum(b)",
    "SELECT DISTINCT a, sum(b) FROM p GROUP BY a HAVING sum(b) > 0 ORDER BY sum(b) DESC",
    "SELECT sum(b) FROM p HAVING sum(b) > 0 ORDER BY sum(b)",
    "SELECT count(*) AS c FROM p HAVING count(*) > 0 ORDER BY max(b)",
    "SELECT a, sum(b) FROM p GROUP BY a HAVING sum(b) + 1 > 0 ORDER BY sum(b) * 2",
    "SELECT a, sum(b) FROM p GROUP BY a HAVING sum(b) > 0"
    " ORDER BY CASE WHEN sum(b) > 1 THEN 0 ELSE 1 END",
    "SELECT a, sum(b) FROM p GROUP BY a"
    " HAVING CASE WHEN sum(b) > 0 THEN true ELSE false END ORDER BY sum(b)",
    "SELECT a, sum(b) + 1 AS s FROM p GROUP BY a HAVING sum(b) + 1 > 0 ORDER BY sum(b) + 1",
    "SELECT a, sum(b) + 1 AS s FROM p GROUP BY a HAVING sum(b) > 0 ORDER BY sum(b)",
    "SELECT a, sum(b), rank() OVER (ORDER BY sum(b)) FROM p GROUP BY a"
    " HAVING sum(b) > 0 ORDER BY sum(b)",
    "SELECT a, sum(b) OVER () FROM p GROUP BY a, b HAVING max(b) > 0 ORDER BY a",
    "SELECT a, sum(b) FROM p GROUP BY a HAVING sum(b) > (SELECT 0) ORDER BY sum(b)",
    "SELECT a, sum(b) FROM p GROUP BY a HAVING sum(b) IN (SELECT b FROM q) ORDER BY sum(b)",
    "SELECT a, sum(b) FROM p GROUP BY a HAVING sum(b) > 0 ORDER BY sum(b) LIMIT 1",
    "SELECT a, sum(b) FROM p GROUP BY a HAVING sum(b) > 0 ORDER BY max(b) LIMIT 1 OFFSET 1",
    "SELECT * FROM (SELECT a, sum(b) AS s FROM p GROUP BY a HAVING sum(b) > 0 ORDER BY sum(b)) t",
    "WITH c AS (SELECT a, sum(b) AS s FROM p GROUP BY a HAVING sum(b) > 0 ORDER BY max(b))"
    " SELECT * FROM c",
    "(SELECT a, sum(b) FROM p GROUP BY a HAVING sum(b) > 0 ORDER BY sum(b) LIMIT 1)"
    " UNION ALL SELECT a, 1L FROM q",
    "SELECT a, 1L FROM q UNION ALL"
    " (SELECT a, sum(b) FROM p GROUP BY a HAVING sum(b) > 0 ORDER BY max(b))",
    "SELECT a, sum(b) FROM p GROUP BY a HAVING sum(b) > 0"
    " QUALIFY rank() OVER (ORDER BY sum(b)) = 1 ORDER BY sum(b)",
    "SELECT avg(b), try_avg(b) FROM p GROUP BY a HAVING avg(b) > 0 ORDER BY try_avg(b)",
    "SELECT a, count(DISTINCT b) FROM p GROUP BY a"
    " HAVING count(DISTINCT b) > 0 ORDER BY count(DISTINCT b)",
    "SELECT a, max(b) FROM q GROUP BY a HAVING max(b) IS NOT NULL ORDER BY max(b) NULLS LAST",
    "SELECT a, sum(b) FROM p GROUP BY a HAVING sum(b) > 0 ORDER BY sum(b), count(*)",
    "SELECT a, sum(b) FROM p GROUP BY a HAVING count(*) > 0 AND sum(b) > 0 ORDER BY sum(b)",
    "SELECT a, sum(b) FROM p GROUP BY a HAVING sum(b) > 0 ORDER BY SUM(B)",
    "SELECT a AS k, sum(b) FROM p GROUP BY a HAVING sum(b) > 0 ORDER BY k, sum(b)",
    "SELECT a, sum(b) FROM p GROUP BY a HAVING sum(b) > 0 SORT BY sum(b)",
    "SELECT a, sum(b) FROM p GROUP BY a HAVING sum(b) > 0 ORDER BY sum(a)",
    "SELECT a, sum(b) FROM p GROUP BY a HAVING max(b) > 0 ORDER BY sum(a)",
    "SELECT a, sum(b) FROM q GROUP BY a HAVING max(a) > 0 ORDER BY sum(b)",
    "SELECT sum(b) FROM p GROUP BY a"
    " HAVING EXISTS (SELECT 1 FROM q WHERE q.a = p.a) ORDER BY sum(b)",
    "SELECT a, sum(b) FROM p GROUP BY a"
    " HAVING EXISTS (SELECT 1 FROM q WHERE q.a = p.a) ORDER BY sum(b)",
    "SELECT a, 1 + sum(b) AS s FROM p GROUP BY a HAVING sum(b) + 1 > 0 ORDER BY count(*)",
    "SELECT a + 1 AS k, sum(b) FROM p GROUP BY a + 1 HAVING sum(b) > 0 ORDER BY max(b)",
    "SELECT a, sum(b) FROM p GROUP BY a HAVING sum(b) > 0"
    " ORDER BY sum(b) + max(b), a DESC NULLS FIRST",
    "SELECT a, sum(b) FROM p GROUP BY a HAVING max(b) > 0 ORDER BY count(*)",
    "SELECT a, sum(b) FROM p GROUP BY a HAVING max(b) > 0 ORDER BY a",
    "SELECT a, sum(b) FROM p GROUP BY a HAVING sum(b) > 0 ORDER BY sum(DISTINCT b)",
    "SELECT a, sum(b) + 1 AS s FROM p GROUP BY a HAVING sum(b) + 1 > 0 ORDER BY count(*)",
    "SELECT a, sum(b) + rand(1) AS r FROM p GROUP BY a HAVING sum(b) + rand(1) > 0 ORDER BY max(b)",
    "SELECT a, sum(b) AS s FROM p GROUP BY a HAVING sum(b) + rand(1) > 0 ORDER BY max(b)",
    "SELECT a, sum(b) + rand(1) AS r FROM p GROUP BY a HAVING sum(b) > 0 ORDER BY max(b)",
    "SELECT a, sum(b + rand(1)) AS r FROM p GROUP BY a HAVING sum(b + rand(1)) > 0 ORDER BY max(b)",
    "SELECT a, sum(b) FROM p GROUP BY a HAVING sum(b + rand(1)) > 0 ORDER BY max(b)",
    "SELECT a, sum(b) + rand() AS r FROM p GROUP BY a HAVING sum(b) + rand() > 0 ORDER BY count(*)",
    "SELECT a, concat(uuid(), sum(b)) AS r FROM p GROUP BY a"
    " HAVING concat(uuid(), sum(b)) IS NOT NULL ORDER BY max(b)",
    "SELECT a, if(current_timestamp() IS NULL, 0, sum(b)) AS r FROM p GROUP BY a"
    " HAVING if(current_timestamp() IS NULL, 0, sum(b)) > 0 ORDER BY max(b)",
    "SELECT b AS a, sum(b) FROM q GROUP BY a, b HAVING sum(b) > 0 ORDER BY a DESC, max(a)",
    "SELECT a, sum(b) AS b FROM p GROUP BY a HAVING sum(b) > 0 ORDER BY max(b)",
    "SELECT a AS b, sum(b) FROM p GROUP BY a HAVING b > 0 ORDER BY max(b)",
    "SELECT a, max(b) AS b FROM p GROUP BY a HAVING max(b) > 0 ORDER BY count(b)",
    "SELECT a, sum(b) AS b FROM p GROUP BY a HAVING sum(b) > 0 ORDER BY max(p.b)",
    "SELECT a AS b, sum(b) AS s FROM p GROUP BY a HAVING s > 0 ORDER BY sum(b) DESC",
)
AGG_SHAPES = ("keys", "ordinals", "paths", "checks", "calls", "having", "ordered", "above", "types")
AGG_WEIGHTS = {
    "keys": 6,
    "ordinals": 3,
    "paths": 2,
    "checks": 5,
    "calls": 3,
    "having": 5,
    "ordered": 5,
    "above": 3,
    "types": 5,
}


def _cell(setup: list[str], question: str, settings: list[tuple[str, str]]) -> Statement:
    return Statement(shape="", settings=settings, iceberg=False, setup=setup, question=question)


def _case(draws: Draws) -> list[tuple[str, str]]:
    return [(CASE_KEY, "true")] if draws.below(4) == 0 else []


def _view(draws: Draws) -> str:
    return draws.pick(("p", "q"))


def _numbers(draws: Draws) -> list[str]:
    if draws.below(4) == 0:
        return pair_view(draws.pick(SORT_VALUES), draws.pick(SORT_VALUES))
    return pair_view("0", draws.pick(("1", "CAST(NULL AS INT)", "0D", "''")))


def _keys(draws: Draws) -> Statement:
    select, key = draws.pick(SELECTS), draws.pick(KEYS)
    settings = _case(draws)
    if draws.below(5) == 0:
        settings.append((ALIASES_KEY, "false"))
    text = f"SELECT {select} FROM {_view(draws)} GROUP BY {key}"
    return _cell(_numbers(draws), text, settings)


def _ordinals(draws: Draws) -> Statement:
    select, key = draws.pick(ORDINAL_SELECTS), draws.pick(ORDINAL_KEYS)
    settings = [(ORDINAL_KEY, "false")] if draws.below(4) == 0 else []
    text = f"SELECT {select} FROM {_view(draws)} GROUP BY {key}"
    return _cell(_numbers(draws), text, settings)


def _paths(draws: Draws) -> Statement:
    left = draws.pick(("named_struct('a', 0)", "named_struct('A', 0)", "named_struct('a', '')"))
    right = draws.pick(("array(0)", "array(CAST(NULL AS INT))"))
    text = draws.pick(PATH_FORMS).format(v=_view(draws))
    return _cell(pair_view(left, right), text, _case(draws))


def _checks(draws: Draws) -> Statement:
    view = _view(draws)
    if draws.below(4) == 0:
        text = draws.pick(CHECK_FIXED).format(v=view)
    else:
        text = draws.pick(CHECK_FORMS).format(s=draws.pick(CHECK_SELECTS), v=view)
    return _cell(_numbers(draws), text, _case(draws))


def _calls(draws: Draws) -> Statement:
    text = draws.pick(CALL_FORMS).format(v=_view(draws))
    ansi = [(ANSI_KEY, "false")] if draws.below(4) == 0 else []
    return _cell(_numbers(draws), text, ansi)


def _having(draws: Draws) -> Statement:
    select, group = draws.pick(HAVING_SELECTS), draws.pick(HAVING_GROUPS)
    condition = draws.pick(HAVING_CONDITIONS)
    text = f"SELECT {select} FROM {_view(draws)}{group} HAVING {condition}"
    return _cell(pair_view("0", draws.pick(("1", "CAST(NULL AS INT)"))), text, _case(draws))


def _ordered(draws: Draws) -> Statement:
    select, key, tail = draws.pick(ORDER_SELECTS), draws.pick(ORDER_KEYS), draws.pick(ORDER_TAILS)
    group = " GROUP BY a" if draws.below(5) else ""
    text = f"SELECT {select} FROM {_view(draws)}{group}{tail} ORDER BY {key}"
    if tail.startswith(" LIMIT"):
        text = f"SELECT {select} FROM {_view(draws)}{group} ORDER BY {key}{tail}"
    return _cell(pair_view("0", draws.pick(("1", "CAST(NULL AS INT)"))), text, _case(draws))


def _above(draws: Draws) -> Statement:
    text = draws.pick(ABOVE_FORMS).format(v=_view(draws))
    return _cell(pair_view("0", draws.pick(("1", "CAST(NULL AS INT)"))), text, _case(draws))


def _types(draws: Draws) -> Statement:
    left, right = draws.pick(SORT_VALUES), draws.pick(SORT_VALUES)
    text = draws.pick(TYPE_FORMS).format(v=_view(draws))
    return _cell(pair_view(left, right), text, [(ANSI_KEY, draws.pick(("true", "false")))])


AGG_DRAWERS = {
    "keys": _keys,
    "ordinals": _ordinals,
    "paths": _paths,
    "checks": _checks,
    "calls": _calls,
    "having": _having,
    "ordered": _ordered,
    "above": _above,
    "types": _types,
}


def each_function() -> list[Statement]:
    """Return every declared aggregate once over a type it takes and once over one it refuses."""
    out: list[Statement] = []
    for name, good, bad in ONE_ARGUMENT:
        for value in (good, bad):
            out.append(_cell(pair_view(value, "0"), f"SELECT {name}(a) FROM p", []))
    for name, good, bad in TWO_ARGUMENTS:
        for value in (good, bad):
            out.append(_cell(pair_view(value, good), f"SELECT {name}(a, b) FROM q", []))
    for statement in out:
        statement["shape"] = "each"
    return out


def draw_aggregated(seed: int, count: int) -> list[Statement]:
    """Draw distinct GROUP BY, aggregate and HAVING statements, shape first, from one stream."""
    draws = Draws(seed)
    wheel = [shape for shape in AGG_SHAPES for _ in range(AGG_WEIGHTS[shape])]
    out: list[Statement] = []
    seen: set[str] = set()
    for _ in range(count * DRAW_LIMIT):
        if len(out) == count:
            break
        shape = draws.pick(wheel)
        drawn = AGG_DRAWERS[shape](draws)
        key = repr((drawn["settings"], drawn["setup"], drawn["question"]))
        if key in seen:
            continue
        seen.add(key)
        drawn["shape"] = shape
        out.append(drawn)
    return out


def aggregated_world() -> list[Statement]:
    """Return the sorted family's pair views and a pair for each value only this family reads."""
    out = sorted_world()
    for value in EXTRA_VALUES:
        for name in ("p", "q"):
            statement = _cell(pair_view(value, "0"), f"SELECT * FROM {name}", [])
            statement["shape"] = "world"
            out.append(statement)
    return out


def every_having_order() -> list[Statement]:
    """Return each HAVING and ORDER BY form over the pair views in both ANSI settings."""
    out: list[Statement] = []
    for question in HAVING_ORDERS:
        for ansi in ("true", "false"):
            statement = _cell(pair_view("0", "1"), question, [(ANSI_KEY, ansi)])
            statement["shape"] = "havingorder"
            out.append(statement)
    return out


def every_grouping_set() -> list[Statement]:
    """Return each grouping-set form over both pair views in both ANSI settings."""
    out: list[Statement] = []
    for form in GROUPING_SETS:
        for view in ("p", "q"):
            for ansi in ("true", "false"):
                question = form.format(v=view)
                statement = _cell(pair_view("0", "1"), question, [(ANSI_KEY, ansi)])
                statement["shape"] = "groupingsets"
                out.append(statement)
    return out
