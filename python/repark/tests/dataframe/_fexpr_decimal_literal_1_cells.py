from __future__ import annotations

import itertools
from decimal import Decimal
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

LITERALS = (
    "1.25",
    "0.1",
    "0.10",
    ".5",
    "5.",
    "0.0",
    "-0.0",
    "-1.25",
    "- 1.25",
    "+1.25",
    "-(1.25)",
    "00.10",
    "123456789.123456789",
    "1e2",
    "1E2",
    "1.5e-3",
    ".5e1",
    "-1e2",
    "1.25BD",
    "1e2BD",
    "-1.5BD",
    "1.25D",
    "1.25F",
    "-0.0D",
    "5L",
    "5S",
    "5Y",
    "-128Y",
    "128Y",
    "5",
    "2147483647",
    "2147483648",
    "-2147483648",
    "9223372036854775807",
    "9223372036854775808",
    "12345678901234567890123456789012345678",
    "123456789012345678901234567890123456789",
    "0.12345678901234567890123456789012345678",
    "0.123456789012345678901234567890123456789",
    "0.1 + 0.2",
    "0.1 - 0.2",
    "0.1 * 0.2",
    "1.0 / 3",
    "1 / 3.0",
    "1.0 / 0",
    "5.0 % 3",
    "5.5 % 0",
    "mod(0.5, 0)",
    "'0.3' IN (0.3, 0.1)",
    "'0.30' IN (0.3, 0.1)",
    "1.25 * 2",
    "1 - 0.1",
    "1.5 + 1D",
    "1.5 + 1.5F",
    "1.5 * 1e2",
    "1.5 + 5L",
    "0.1 + 0.2 = 0.3",
    "0.1 + 0.2 = 0.3D",
    "0.1D + 0.2D = 0.3",
    "0.1 = 0.1F",
    "0.1 = '0.1'",
    "0.3 IN (0.1, 0.3)",
    "0.3D IN (0.1, 0.3)",
    "0.2 BETWEEN 0.1 AND 0.3",
    "abs(-1.25)",
    "coalesce(1.5, 2D)",
    "coalesce(1.5, 2)",
    "coalesce(CAST(-0.0 AS DOUBLE), 0.0)",
    "CAST(coalesce(CAST(-0.0 AS DOUBLE), 0.0) AS DOUBLE)",
    "CAST(-0.0D AS DOUBLE)",
    "greatest(1.5, 2)",
    "least(0.1, 0.05F)",
    "if(false, 0.5, 1D)",
    "CASE WHEN true THEN 1.5 ELSE 2 END",
    "CASE 0.3 WHEN 0.1 + 0.2 THEN 1 ELSE 0 END",
    "CAST(1.255 AS DECIMAL(10,2))",
    "CAST(1.255D AS DECIMAL(10,2))",
    "CAST(1.255F AS DECIMAL(10,2))",
    "CAST(1.255e0 AS DECIMAL(10,2))",
    "CAST(1.75 AS INT)",
    "CAST(-1.75 AS INT)",
    "CAST(3000000000.5 AS INT)",
    "CAST(1.50 AS STRING)",
    "CAST(0.0 AS BOOLEAN)",
    "CAST(0.1 + 0.2 AS DOUBLE)",
    "typeof(1.0 / 3)",
    "concat(1.50, 'a')",
    "array(1.5, 2)",
    "map(1.5, 'a')",
    "transform(array(1.5, 2.5), x -> x * 1.1)",
    "filter(array(0.1, 0.3), x -> x = 0.1 + 0.2)",
    "aggregate(array(0.1, 0.2), 0D, (a, x) -> a + x)",
    "sqrt(2.25)",
    "nanvl(1.5, 2.5)",
    "bround(CAST(2.5 AS DECIMAL(3,1)))",
    "mod(1.5, 2D)",
    "pmod(0.5, 0.2D)",
    "try_add(1.5, 2)",
    "try_subtract(1.5, 2)",
    "try_multiply(1.5, 2)",
    "try_divide(1.5, 2)",
    "try_mod(2.5, 1.5)",
    "1.5 LIKE '1%'",
    "format_string('%s', 1.50)",
    "map(0.5, 'a')[0.50]",
    "map(1.5, 'a')[10.5]",
    "(SELECT max(v) FROM VALUES (1.5), (2) AS t(v))",
    "(SELECT sum(v) FROM VALUES (1.5), (2D) AS t(v))",
    "(SELECT 0.1 + 0.2)",
    "EXISTS (SELECT 1 WHERE 0.1 + 0.2 = 0.3)",
)
PREDICATES = (
    "{c} = 0.3",
    "{c} = 0.1 + 0.2",
    "0.1 + 0.2 = {c}",
    "{c} <=> 0.3",
    "{c} <> 0.3",
    "{c} < 0.3",
    "{c} >= 0.1 + 0.2",
    "{c} = -1.5",
    "{c} = .3",
    "{c} = 3e-1",
    "{c} IN (0.3, 0.1)",
    "{c} NOT IN (0.3, 0.1)",
    "{c} BETWEEN 0.1 AND 0.1 + 0.2",
    "NOT ({c} = 0.3)",
    "{c} = 0.3 OR {c} = 0.1",
    "coalesce({c}, 0.0) = 0.0",
    "CASE WHEN {c} = 0.1 + 0.2 THEN true ELSE false END",
)
VALUES = (
    "coalesce({c}, 0.125)",
    "if({c} IS NULL, 0.5, {c})",
    "CASE WHEN {c} > 0.25 THEN 1.5 ELSE {c} END",
    "CASE {c} WHEN 0.3 THEN 'a' WHEN 0.1 THEN 'b' ELSE 'c' END",
    "array({c}, 0.5)",
)
ARITHMETIC = (
    "{c} + 0.1",
    "{c} - 0.1",
    "{c} * 1.1",
    "1.1 * {c}",
    "{c} / 0.3",
    "{c} % 0.2",
    "{c} + 0.1 + 0.2",
    "{c} + 0.1D",
    "-{c} + 0.5",
    "greatest({c}, 0.25)",
)
VALUES_OF_ONE_COLUMN = (
    "sum(d * 1.1) OVER (ORDER BY id)",
    "lag(db, 1, 0.5) OVER (ORDER BY id)",
    "s LIKE 0.3",
    "d LIKE '0.3%'",
    "format_string('%s', d)",
    "map(coalesce(db, 0.0), 'a')[0.3]",
    "nullif(s, 0.3)",
    "try_add(d, i)",
    "try_add(s, 0.5)",
    "mod(0.5, d + 10)",
    "mod(db, 0.5)",
    "pow(i, 2.0)",
    "CAST(d AS BOOLEAN)",
)
AGGREGATES = (
    "sum(d * 1.1)",
    "avg(d + 0.5)",
    "max(coalesce(d, 0.5))",
    "sum(d) FILTER (WHERE d > 0.1 + 0.2)",
    "count_if(db >= 0.1 + 0.2)",
    "sum(f * 1.1)",
    "max(coalesce(s, 0.5))",
    "percentile_approx(db, 0.5)",
    "sum(0.1 * i)",
    "sum(0.1)",
    "avg(0.1)",
)
ALL_COLUMNS = ("d", "db", "f", "i", "l", "s")
NUMERIC_COLUMNS = ("d", "db", "f", "i", "l")


def texts() -> dict[str, list[str]]:
    predicates = [text.format(c=c) for c in ALL_COLUMNS for text in PREDICATES]
    values = [text.format(c=c) for c in ALL_COLUMNS for text in VALUES]
    values += [text.format(c=c) for c in NUMERIC_COLUMNS for text in ARITHMETIC]
    values += VALUES_OF_ONE_COLUMN
    return {
        "literal": list(LITERALS),
        "predicate": predicates,
        "value": values,
        "aggregate": list(AGGREGATES),
    }


def write_frame(path: Path) -> str:
    table = pa.table(
        {
            "id": pa.array([1, 2, 3, 4, 5, 6], pa.int32()),
            "d": pa.array(
                [Decimal(v) if v else None for v in ("0.30", "0.10", "1.25", "-1.50", "", "0.00")],
                pa.decimal128(10, 2),
            ),
            "db": pa.array([0.3, 0.1, 1.25, -1.5, None, 0.1 + 0.2], pa.float64()),
            "f": pa.array([0.3, 0.1, 1.25, -1.5, None, 0.0], pa.float32()),
            "i": pa.array([3, 0, 1, -2, None, 0], pa.int32()),
            "l": pa.array([3, 0, 1, -2, None, 9007199254740993], pa.int64()),
            "s": pa.array(["0.3", "0.1", "1.25", "-1.5", None, "0.30"], pa.string()),
        }
    )
    pq.write_table(table, path)
    return str(path)


def answer(frame: Any) -> dict[str, Any]:
    field = frame.schema[-1]
    rows = [[repr(value) for value in row] for row in frame.collect()]
    return {"type": field.dataType.simpleString(), "rows": sorted(rows)}


def attempt(build: Any) -> dict[str, Any]:
    try:
        return build()
    except Exception as error:
        return {"error": type(error).__name__}


def select_frame(session: Any, functions: Any, kind: str, text: str) -> Any:
    column = functions.expr(text).alias("v")
    if kind == "literal":
        return session.range(1).select(column)
    source = session.table("fexpr_decimal")
    return source.agg(column) if kind == "aggregate" else source.select("id", column)


def kept_ids(frame: Any) -> list[int]:
    return sorted(row["id"] for row in frame.collect())


def measure(session: Any, functions: Any, path: str) -> dict[str, Any]:
    session.read.parquet(path).createOrReplaceTempView("fexpr_decimal")
    found: dict[str, Any] = {}
    for kind, items in texts().items():
        for text in items:
            found[f"{kind}/{text}"] = attempt(
                lambda kind=kind, text=text: answer(select_frame(session, functions, kind, text))
            )
            if kind == "predicate":
                source = session.table("fexpr_decimal")
                found[f"filter/{text}"] = attempt(
                    lambda source=source, text=text: {
                        "ids": kept_ids(source.filter(functions.expr(text)))
                    }
                )
    return found


NUMBERS = ("0.1", ".5", "1.25", "3.", "10.00", "-2.5", "7", "1e1", "2.5D", "0.5F", "1.5BD", "3L")
OPERATORS = ("+", "-", "*", "/", "%", "=", "<", "<=>")
CALLS = (
    "coalesce({a}, {b})",
    "greatest({a}, {b})",
    "CASE WHEN {a} > {b} THEN {a} ELSE {b} END",
    "{a} IN ({b}, 0.1)",
    "pow({a}, {b})",
    "try_add({a}, {b})",
)


def generated() -> list[str]:
    pairs = list(itertools.product(NUMBERS, NUMBERS))
    binary = [
        f"{left} {operator} {right}"
        for index, (left, right) in enumerate(pairs)
        for operator in (OPERATORS[index % 8], OPERATORS[(index + 3) % 8])
    ]
    calls = [
        CALLS[(index + shift) % len(CALLS)].format(a=left, b=right)
        for index, (left, right) in enumerate(pairs)
        for shift in (0, 2)
    ]
    return binary + calls
