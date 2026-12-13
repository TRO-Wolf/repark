from __future__ import annotations

import re
from collections.abc import Callable, Iterator
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from repark import ReparkSession
from repark import functions as sf
from repark.spark.session import _reset_active_session_for_tests
from repark.spark.window import Window

MAX = 2**63 - 1
MIN = -(2**63)
SETS: dict[str, list[int | None]] = {
    "ok": [1, 2, None, 3, 4],
    "last": [MAX - 1, 1, 1],
    "neg": [MIN, -1],
    "mid": [MAX, 1, -2],
    "dupover": [MAX, MAX, 1],
    "slide": [MAX, -5, 6],
    "maxexact": [MAX - 10, 4, 6],
    "minexact": [MIN + 10, -4, -6],
}
DOOR_SETS = ("ok", "last", "neg")
OVERFLOW = "ArithmeticException:ARITHMETIC_OVERFLOW:22003"
TRANSIENT = "transient/mid"


def make_views(session: Any, root: str) -> None:
    for name, values in SETS.items():
        path = f"{root}/{name}.parquet"
        keys = pa.array(range(1, len(values) + 1), pa.int32())
        groups = pa.array(["a"] * len(values), pa.string())
        pq.write_table(pa.table({"k": keys, "g": groups, "v": pa.array(values, pa.int64())}), path)
        session.read.parquet(path).createOrReplaceTempView(f"v_{name}")


def door_cells(session: Any, functions: Any, window: Any, name: str) -> dict[str, Any]:
    view = f"v_{name}"
    frame = session.table(view)
    running = window.orderBy("k")
    return {
        f"sql/{name}": lambda: session.sql(f"SELECT sum(v) AS s FROM {view}"),
        f"F.sum/{name}": lambda: frame.select(functions.sum("v").alias("s")),
        f"groupBy.agg/{name}": lambda: frame.groupBy("g").agg(functions.sum("v").alias("s")),
        f"groupBy.sum/{name}": lambda: frame.groupBy("g").sum("v"),
        f"agg-dict/{name}": lambda: frame.agg({"v": "sum"}),
        f"selectExpr/{name}": lambda: frame.selectExpr("sum(v) AS s"),
        f"subquery/{name}": lambda: session.sql(f"SELECT (SELECT sum(v) FROM {view}) AS s"),
        f"cte/{name}": lambda: session.sql(
            f"WITH c AS (SELECT sum(v) AS s FROM {view}) SELECT s FROM c"
        ),
        f"filter/{name}": lambda: session.sql(
            f"SELECT sum(v) FILTER (WHERE k > 0) AS s FROM {view}"
        ),
        f"grouped-sql/{name}": lambda: session.sql(
            f"SELECT g, sum(v) AS s FROM {view} GROUP BY g HAVING sum(v) IS NOT NULL"
        ),
        f"window-sql/{name}": lambda: session.sql(
            f"SELECT k, sum(v) OVER (ORDER BY k) AS s FROM {view} ORDER BY k"
        ),
        f"window-F/{name}": lambda: frame.select(
            "k", functions.sum("v").over(running).alias("s")
        ).orderBy("k"),
        f"try_sum-sql/{name}": lambda: session.sql(f"SELECT try_sum(v) AS s FROM {view}"),
        f"try_sum-F/{name}": lambda: frame.select(functions.try_sum("v").alias("s")),
    }


def extra_cells(session: Any) -> dict[str, Any]:
    return {
        "distinct/dupover": lambda: session.sql("SELECT sum(DISTINCT v) AS s FROM v_dupover"),
        "distinct/ok": lambda: session.sql("SELECT sum(DISTINCT v) AS s FROM v_ok"),
        "sliding/slide": lambda: session.sql(
            "SELECT k, sum(v) OVER (ORDER BY k ROWS 1 PRECEDING) AS s FROM v_slide ORDER BY k"
        ),
        "sliding/dupover": lambda: session.sql(
            "SELECT k, sum(v) OVER (ORDER BY k ROWS 1 PRECEDING) AS s FROM v_dupover ORDER BY k"
        ),
        "window-sql/slide": lambda: session.sql(
            "SELECT k, sum(v) OVER (ORDER BY k) AS s FROM v_slide ORDER BY k"
        ),
        "sql/maxexact": lambda: session.sql("SELECT sum(v) AS s FROM v_maxexact"),
        "sql/minexact": lambda: session.sql("SELECT sum(v) AS s FROM v_minexact"),
        "grouped-sql/maxexact": lambda: session.sql(
            "SELECT g, sum(v) AS s FROM v_maxexact GROUP BY g"
        ),
        TRANSIENT: lambda: session.sql("SELECT sum(v) AS s FROM v_mid"),
    }


def outcome(error: Exception) -> str:
    text = str(error)
    condition = re.search(r"\[([A-Z][A-Z0-9_]+)\]", text)
    state = re.search(r"SQLSTATE:\s*([0-9A-Z]{5})", text)
    parts = [condition.group(1) if condition else "-", state.group(1) if state else "-"]
    return ":".join([type(error).__name__, *parts])


def answer(cell: Callable[[], Any]) -> Any:
    try:
        rows = cell().collect()
    except Exception as error:
        return outcome(error)
    return [[None if value is None else str(value) for value in row] for row in rows]


def stored(session: Any, table: str, source: str) -> dict[str, Any]:
    session.sql(f"CREATE TABLE {table} (s BIGINT) USING iceberg").collect()
    statement = answer(lambda: session.sql(f"INSERT INTO {table} SELECT sum(v) FROM {source}"))
    return {
        "statement": "ok" if isinstance(statement, list) else statement,
        "rows": answer(lambda: session.table(table)),
    }


def measure(session: Any, functions: Any, window: Any, catalog: str) -> dict[str, Any]:
    cells: dict[str, Any] = {}
    for name in DOOR_SETS:
        cells.update(door_cells(session, functions, window, name))
    cells.update(extra_cells(session))
    found = {key: answer(cell) for key, cell in cells.items()}
    session.sql(f"CREATE NAMESPACE IF NOT EXISTS {catalog}.sumbig").collect()
    for name in ("ok", "last", "neg"):
        found[f"iceberg-insert/{name}"] = stored(
            session, f"{catalog}.sumbig.ins_{name}", f"v_{name}"
        )
    return found


SPARK: dict[str, dict[str, Any]] = {
    "false": {
        "F.sum/last": [["-9223372036854775808"]],
        "F.sum/neg": [["9223372036854775807"]],
        "F.sum/ok": [["10"]],
        "agg-dict/last": [["-9223372036854775808"]],
        "agg-dict/neg": [["9223372036854775807"]],
        "agg-dict/ok": [["10"]],
        "cte/last": [["-9223372036854775808"]],
        "cte/neg": [["9223372036854775807"]],
        "cte/ok": [["10"]],
        "distinct/dupover": [["-9223372036854775808"]],
        "distinct/ok": [["10"]],
        "filter/last": [["-9223372036854775808"]],
        "filter/neg": [["9223372036854775807"]],
        "filter/ok": [["10"]],
        "groupBy.agg/last": [["a", "-9223372036854775808"]],
        "groupBy.agg/neg": [["a", "9223372036854775807"]],
        "groupBy.agg/ok": [["a", "10"]],
        "groupBy.sum/last": [["a", "-9223372036854775808"]],
        "groupBy.sum/neg": [["a", "9223372036854775807"]],
        "groupBy.sum/ok": [["a", "10"]],
        "grouped-sql/last": [["a", "-9223372036854775808"]],
        "grouped-sql/maxexact": [["a", "9223372036854775807"]],
        "grouped-sql/neg": [["a", "9223372036854775807"]],
        "grouped-sql/ok": [["a", "10"]],
        "iceberg-insert/last": {"rows": [["-9223372036854775808"]], "statement": "ok"},
        "iceberg-insert/neg": {"rows": [["9223372036854775807"]], "statement": "ok"},
        "iceberg-insert/ok": {"rows": [["10"]], "statement": "ok"},
        "selectExpr/last": [["-9223372036854775808"]],
        "selectExpr/neg": [["9223372036854775807"]],
        "selectExpr/ok": [["10"]],
        "sliding/dupover": [
            ["1", "9223372036854775807"],
            ["2", "-2"],
            ["3", "-9223372036854775808"],
        ],
        "sliding/slide": [["1", "9223372036854775807"], ["2", "9223372036854775802"], ["3", "1"]],
        "sql/last": [["-9223372036854775808"]],
        "sql/maxexact": [["9223372036854775807"]],
        "sql/minexact": [["-9223372036854775808"]],
        "sql/neg": [["9223372036854775807"]],
        "sql/ok": [["10"]],
        "subquery/last": [["-9223372036854775808"]],
        "subquery/neg": [["9223372036854775807"]],
        "subquery/ok": [["10"]],
        "transient/mid": [["9223372036854775806"]],
        "try_sum-F/last": [[None]],
        "try_sum-F/neg": [[None]],
        "try_sum-F/ok": [["10"]],
        "try_sum-sql/last": [[None]],
        "try_sum-sql/neg": [[None]],
        "try_sum-sql/ok": [["10"]],
        "window-F/last": [
            ["1", "9223372036854775806"],
            ["2", "9223372036854775807"],
            ["3", "-9223372036854775808"],
        ],
        "window-F/neg": [["1", "-9223372036854775808"], ["2", "9223372036854775807"]],
        "window-F/ok": [["1", "1"], ["2", "3"], ["3", "3"], ["4", "6"], ["5", "10"]],
        "window-sql/last": [
            ["1", "9223372036854775806"],
            ["2", "9223372036854775807"],
            ["3", "-9223372036854775808"],
        ],
        "window-sql/neg": [["1", "-9223372036854775808"], ["2", "9223372036854775807"]],
        "window-sql/ok": [["1", "1"], ["2", "3"], ["3", "3"], ["4", "6"], ["5", "10"]],
        "window-sql/slide": [
            ["1", "9223372036854775807"],
            ["2", "9223372036854775802"],
            ["3", "-9223372036854775808"],
        ],
    },
    "true": {
        "F.sum/last": "ArithmeticException:ARITHMETIC_OVERFLOW:22003",
        "F.sum/neg": "ArithmeticException:ARITHMETIC_OVERFLOW:22003",
        "F.sum/ok": [["10"]],
        "agg-dict/last": "ArithmeticException:ARITHMETIC_OVERFLOW:22003",
        "agg-dict/neg": "ArithmeticException:ARITHMETIC_OVERFLOW:22003",
        "agg-dict/ok": [["10"]],
        "cte/last": "ArithmeticException:ARITHMETIC_OVERFLOW:22003",
        "cte/neg": "ArithmeticException:ARITHMETIC_OVERFLOW:22003",
        "cte/ok": [["10"]],
        "distinct/dupover": "ArithmeticException:ARITHMETIC_OVERFLOW:22003",
        "distinct/ok": [["10"]],
        "filter/last": "ArithmeticException:ARITHMETIC_OVERFLOW:22003",
        "filter/neg": "ArithmeticException:ARITHMETIC_OVERFLOW:22003",
        "filter/ok": [["10"]],
        "groupBy.agg/last": "ArithmeticException:ARITHMETIC_OVERFLOW:22003",
        "groupBy.agg/neg": "ArithmeticException:ARITHMETIC_OVERFLOW:22003",
        "groupBy.agg/ok": [["a", "10"]],
        "groupBy.sum/last": "ArithmeticException:ARITHMETIC_OVERFLOW:22003",
        "groupBy.sum/neg": "ArithmeticException:ARITHMETIC_OVERFLOW:22003",
        "groupBy.sum/ok": [["a", "10"]],
        "grouped-sql/last": "ArithmeticException:ARITHMETIC_OVERFLOW:22003",
        "grouped-sql/maxexact": [["a", "9223372036854775807"]],
        "grouped-sql/neg": "ArithmeticException:ARITHMETIC_OVERFLOW:22003",
        "grouped-sql/ok": [["a", "10"]],
        "iceberg-insert/last": {
            "rows": [],
            "statement": "ArithmeticException:ARITHMETIC_OVERFLOW:22003",
        },
        "iceberg-insert/neg": {
            "rows": [],
            "statement": "ArithmeticException:ARITHMETIC_OVERFLOW:22003",
        },
        "iceberg-insert/ok": {"rows": [["10"]], "statement": "ok"},
        "selectExpr/last": "ArithmeticException:ARITHMETIC_OVERFLOW:22003",
        "selectExpr/neg": "ArithmeticException:ARITHMETIC_OVERFLOW:22003",
        "selectExpr/ok": [["10"]],
        "sliding/dupover": "ArithmeticException:ARITHMETIC_OVERFLOW:22003",
        "sliding/slide": [["1", "9223372036854775807"], ["2", "9223372036854775802"], ["3", "1"]],
        "sql/last": "ArithmeticException:ARITHMETIC_OVERFLOW:22003",
        "sql/maxexact": [["9223372036854775807"]],
        "sql/minexact": [["-9223372036854775808"]],
        "sql/neg": "ArithmeticException:ARITHMETIC_OVERFLOW:22003",
        "sql/ok": [["10"]],
        "subquery/last": "Py4JJavaError:ARITHMETIC_OVERFLOW:22003",
        "subquery/neg": "Py4JJavaError:ARITHMETIC_OVERFLOW:22003",
        "subquery/ok": [["10"]],
        "transient/mid": "ArithmeticException:ARITHMETIC_OVERFLOW:22003",
        "try_sum-F/last": [[None]],
        "try_sum-F/neg": [[None]],
        "try_sum-F/ok": [["10"]],
        "try_sum-sql/last": [[None]],
        "try_sum-sql/neg": [[None]],
        "try_sum-sql/ok": [["10"]],
        "window-F/last": "ArithmeticException:ARITHMETIC_OVERFLOW:22003",
        "window-F/neg": "ArithmeticException:ARITHMETIC_OVERFLOW:22003",
        "window-F/ok": [["1", "1"], ["2", "3"], ["3", "3"], ["4", "6"], ["5", "10"]],
        "window-sql/last": "ArithmeticException:ARITHMETIC_OVERFLOW:22003",
        "window-sql/neg": "ArithmeticException:ARITHMETIC_OVERFLOW:22003",
        "window-sql/ok": [["1", "1"], ["2", "3"], ["3", "3"], ["4", "6"], ["5", "10"]],
        "window-sql/slide": "ArithmeticException:ARITHMETIC_OVERFLOW:22003",
    },
}
KEYS = sorted(key for key in SPARK["true"] if key != TRANSIENT)


def as_spark(found: Any, want: Any) -> bool:
    if isinstance(want, dict):
        return isinstance(found, dict) and all(as_spark(found[key], want[key]) for key in want)
    if isinstance(want, str) and want != "ok":
        _, measured = want.split(":", 1)
        return found == f"ArithmeticException:{measured}"
    return found == want


@pytest.fixture(scope="module", params=["true", "false"])
def found(
    request: pytest.FixtureRequest, tmp_path_factory: pytest.TempPathFactory
) -> Iterator[tuple[str, dict[str, Any]]]:
    root = tmp_path_factory.mktemp(f"sumbig-{request.param}")
    _reset_active_session_for_tests()
    session = (
        ReparkSession.builder.appName("test-sum-bigint-ansi-overflow-1")
        .config("spark.sql.catalog.lc", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lc.type", "hadoop")
        .config("spark.sql.catalog.lc.warehouse", str(root / "wh"))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.ansi.enabled", request.param)
        .getOrCreate()
    )
    make_views(session, str(root))
    answers = measure(session, sf, Window, "lc")
    session.stop()
    _reset_active_session_for_tests()
    yield request.param, answers


@pytest.mark.parametrize("key", KEYS)
def test_a_bigint_sum_answers_as_spark(found: tuple[str, dict[str, Any]], key: str) -> None:
    mode, answers = found
    assert as_spark(answers[key], SPARK[mode][key]), (mode, key, answers[key])


def test_a_transient_overflow_keeps_the_exact_total_where_spark_raises(
    found: tuple[str, dict[str, Any]],
) -> None:
    mode, answers = found
    assert SPARK["true"][TRANSIENT] == OVERFLOW
    assert SPARK["false"][TRANSIENT] == [[str(MAX - 1)]]
    assert answers[TRANSIENT] == [[str(MAX - 1)]], mode
