from __future__ import annotations

from functools import partial

from _spark_numbers_kit_1 import (
    BOTH_CAUSE,
    BOTH_CONTROL,
    NULL_FIELDS,
    OFF_CAUSE,
    OFF_CONTROL,
    Cell,
    aggregate,
    run_sql,
    select_column,
    select_expr,
    sql_cells,
    store,
)


def _log_cells() -> list[Cell]:
    cause = "b-log-nonpositive"
    found: list[Cell] = []
    literals = {"ln": "-1.0", "log10": "0.0", "log2": "-0.0"}
    for name, literal in literals.items():
        found += sql_cells(
            cause,
            [
                (f"b/log/{name}/sql-column", BOTH_CAUSE, f"SELECT id, {name}(x) AS v FROM {{u}}"),
                (
                    f"b/log/{name}/sql-literal",
                    BOTH_CAUSE,
                    f"SELECT {name}(CAST('{literal}' AS DOUBLE)) AS v",
                ),
                (
                    f"b/log/{name}/sql-filter",
                    BOTH_CAUSE,
                    f"SELECT id FROM {{u}} WHERE {name}(x) IS NULL",
                ),
                (
                    f"b/log/{name}/sql-positive",
                    BOTH_CONTROL,
                    f"SELECT id, {name}(x) AS v FROM {{u}} WHERE x > 0.0D",
                ),
            ],
        )
        found.append(
            Cell(
                f"b/log/{name}/expr-column",
                cause,
                BOTH_CAUSE,
                partial(select_expr, "u", f"{name}(x)"),
            )
        )
    found += [
        Cell(
            "b/log/ln/typed",
            cause,
            BOTH_CAUSE,
            partial(select_column, "u", lambda fn: fn.ln(fn.col("x"))),
        ),
        Cell(
            "b/log/log10/typed",
            cause,
            BOTH_CAUSE,
            partial(select_column, "u", lambda fn: fn.log10(fn.col("x"))),
        ),
        Cell(
            "b/log/log2/typed",
            cause,
            BOTH_CONTROL,
            partial(select_column, "u", lambda fn: fn.log2(fn.col("x"))),
        ),
        Cell(
            "b/log/log/typed",
            cause,
            BOTH_CONTROL,
            partial(select_column, "u", lambda fn: fn.log(fn.col("x"))),
        ),
        Cell(
            "b/log/log1p/typed",
            cause,
            BOTH_CONTROL,
            partial(select_column, "u", lambda fn: fn.log1p(fn.col("x"))),
        ),
        Cell(
            "b/log/write",
            cause,
            BOTH_CAUSE,
            partial(
                store,
                "log_store",
                "id INT, a DOUBLE, b DOUBLE, c DOUBLE",
                ("INSERT INTO {d} SELECT id, ln(x), log10(x), log2(x) FROM {u}",),
                "",
            ),
        ),
    ]
    found += sql_cells(
        cause,
        [
            ("b/log/log/sql-column", BOTH_CONTROL, "SELECT id, log(x) AS v FROM {u}"),
            ("b/log/log1p/sql-column", BOTH_CONTROL, "SELECT id, log1p(x) AS v FROM {u}"),
            ("b/log/log-base/sql-column", BOTH_CONTROL, "SELECT id, log(2.0D, x) AS v FROM {u}"),
        ],
    )
    return found


def _signum_cells() -> list[Cell]:
    cause = "b-signum-negative-zero"
    found = sql_cells(
        cause,
        [
            ("b/signum/sql-column", BOTH_CAUSE, "SELECT id, signum(x) AS v FROM {u}"),
            ("b/signum/sql-literal", BOTH_CAUSE, "SELECT signum(CAST('-0.0' AS DOUBLE)) AS v"),
            ("b/signum/sql-filter", BOTH_CONTROL, "SELECT id FROM {u} WHERE signum(x) IS NULL"),
            (
                "b/signum/sql-negative-literal",
                BOTH_CONTROL,
                "SELECT signum(CAST('-2.5' AS DOUBLE)) AS v",
            ),
        ],
    )
    found += [
        Cell("b/signum/expr-column", cause, BOTH_CAUSE, partial(select_expr, "u", "signum(x)")),
        Cell(
            "b/signum/typed",
            cause,
            BOTH_CAUSE,
            partial(select_column, "u", lambda fn: fn.signum(fn.col("x"))),
        ),
        Cell(
            "b/signum/write",
            cause,
            BOTH_CAUSE,
            partial(
                store,
                "signum_store",
                "id INT, a DOUBLE",
                ("INSERT INTO {d} SELECT id, signum(x) FROM {u}",),
                "",
            ),
        ),
    ]
    return found


def _atan2_cells() -> list[Cell]:
    cause = "b-atan2-negative-zero"
    found = sql_cells(
        cause,
        [
            ("b/atan2/sql-column", BOTH_CAUSE, "SELECT id, atan2(x, y) AS v FROM {p}"),
            (
                "b/atan2/sql-column-literal",
                BOTH_CAUSE,
                "SELECT id, atan2(x, CAST('-1.0' AS DOUBLE)) AS v FROM {p}",
            ),
            ("b/atan2/sql-nonzero", BOTH_CONTROL, "SELECT id, atan2(x, y) AS v FROM {pn}"),
        ],
    )
    found += [
        Cell("b/atan2/expr-column", cause, BOTH_CAUSE, partial(select_expr, "p", "atan2(x, y)")),
        Cell(
            "b/atan2/typed",
            cause,
            BOTH_CAUSE,
            partial(select_column, "p", lambda fn: fn.atan2(fn.col("x"), fn.col("y"))),
        ),
        Cell(
            "b/atan2/typed-nonzero",
            cause,
            BOTH_CONTROL,
            partial(select_column, "pn", lambda fn: fn.atan2(fn.col("x"), fn.col("y"))),
        ),
        Cell(
            "b/atan2/write",
            cause,
            BOTH_CAUSE,
            partial(
                store,
                "atan2_store",
                "id INT, a DOUBLE",
                ("INSERT INTO {d} SELECT id, atan2(x, y) FROM {p}",),
                "",
            ),
        ),
    ]
    return found


def _zero_equality_cells() -> list[Cell]:
    cause = "b-signed-zero-equality"
    found = sql_cells(
        cause,
        [
            ("b/zero-eq/nullif/sql", BOTH_CAUSE, "SELECT id, nullif(x, 0.0D) AS v FROM {z}"),
            ("b/zero-eq/nullif-left/sql", BOTH_CAUSE, "SELECT id, nullif(0.0D, x) AS v FROM {z}"),
            (
                "b/zero-eq/nullif-negative/sql",
                BOTH_CAUSE,
                "SELECT id, nullif(x, CAST('-0.0' AS DOUBLE)) AS v FROM {z}",
            ),
            (
                "b/zero-eq/nullif/sql-literal",
                BOTH_CAUSE,
                "SELECT nullif(CAST('-0.0' AS DOUBLE), 0.0D) AS v",
            ),
            (
                "b/zero-eq/array-contains/sql",
                BOTH_CAUSE,
                "SELECT id, array_contains(array(0.0D, 1.0D), x) AS v FROM {z}",
            ),
            (
                "b/zero-eq/array-contains-negative/sql",
                BOTH_CAUSE,
                "SELECT id, array_contains(array(CAST('-0.0' AS DOUBLE), 1.0D), x) AS v FROM {z}",
            ),
            (
                "b/zero-eq/array-position/sql",
                BOTH_CAUSE,
                "SELECT id, array_position(array(1.0D, 0.0D), x) AS v FROM {z}",
            ),
            (
                "b/zero-eq/greatest-columns/sql",
                BOTH_CAUSE,
                "SELECT id, greatest(x, y) AS v FROM {z}",
            ),
            ("b/zero-eq/least-columns/sql", BOTH_CAUSE, "SELECT id, least(x, y) AS v FROM {z}"),
            ("b/zero-eq/equal/sql", BOTH_CONTROL, "SELECT id, x = 0.0D AS v FROM {z}"),
            ("b/zero-eq/in/sql", BOTH_CONTROL, "SELECT id, x IN (0.0D) AS v FROM {z}"),
            ("b/zero-eq/null-safe/sql", BOTH_CONTROL, "SELECT id, x <=> 0.0D AS v FROM {z}"),
            (
                "b/zero-eq/case/sql",
                BOTH_CONTROL,
                "SELECT id, CASE x WHEN 0.0D THEN 'zero' ELSE 'other' END AS v FROM {z}",
            ),
            ("b/zero-eq/nullif-one/sql", BOTH_CONTROL, "SELECT id, nullif(x, 1.0D) AS v FROM {z}"),
            (
                "b/zero-eq/array-contains-one/sql",
                BOTH_CONTROL,
                "SELECT id, array_contains(array(1.0D), x) AS v FROM {z}",
            ),
        ],
    )
    found += [
        Cell(
            "b/zero-eq/nullif/expr", cause, BOTH_CAUSE, partial(select_expr, "z", "nullif(x, 0.0D)")
        ),
        Cell(
            "b/zero-eq/nullif/typed",
            cause,
            BOTH_CAUSE,
            partial(select_column, "z", lambda fn: fn.nullif(fn.col("x"), fn.lit(0.0))),
        ),
        Cell(
            "b/zero-eq/array-contains/expr",
            cause,
            BOTH_CAUSE,
            partial(select_expr, "z", "array_contains(array(0.0D, 1.0D), x)"),
        ),
        Cell(
            "b/zero-eq/array-contains/typed",
            cause,
            BOTH_CAUSE,
            partial(
                select_column,
                "z",
                lambda fn: fn.array_contains(fn.array(fn.lit(0.0), fn.lit(1.0)), fn.col("x")),
            ),
        ),
        Cell(
            "b/zero-eq/array-position/expr",
            cause,
            BOTH_CAUSE,
            partial(select_expr, "z", "array_position(array(1.0D, 0.0D), x)"),
        ),
        Cell(
            "b/zero-eq/isin/typed",
            cause,
            BOTH_CONTROL,
            partial(select_column, "z", lambda fn: fn.col("x").isin(0.0)),
        ),
        Cell(
            "b/zero-eq/write",
            cause,
            BOTH_CAUSE,
            partial(
                store,
                "zero_store",
                "id INT, a DOUBLE, b BOOLEAN",
                (
                    "INSERT INTO {d} SELECT id, nullif(x, 0.0D), "
                    "array_contains(array(0.0D, 1.0D), x) FROM {z}",
                ),
                "",
            ),
        ),
    ]
    return found


def _width_bucket_cells() -> list[Cell]:
    cause = "b-width-bucket-infinite"
    found = sql_cells(
        cause,
        [
            (
                "b/width-bucket/ascending/sql",
                BOTH_CAUSE,
                "SELECT id, width_bucket(x, 0.0D, 1.0D, 4L) AS v FROM {wb}",
            ),
            (
                "b/width-bucket/descending/sql",
                BOTH_CAUSE,
                "SELECT id, width_bucket(x, 1.0D, 0.0D, 4L) AS v FROM {wb}",
            ),
            (
                "b/width-bucket/infinity/sql-literal",
                BOTH_CAUSE,
                "SELECT width_bucket(CAST('Infinity' AS DOUBLE), 0.0D, 1.0D, 4L) AS v",
            ),
            (
                "b/width-bucket/minus-infinity/sql-literal",
                BOTH_CAUSE,
                "SELECT width_bucket(CAST('-Infinity' AS DOUBLE), 0.0D, 1.0D, 4L) AS v",
            ),
            (
                "b/width-bucket/finite/sql",
                BOTH_CONTROL,
                "SELECT id, width_bucket(x, 0.0D, 1.0D, 4L) AS v FROM {wbf}",
            ),
        ],
    )
    found += [
        Cell(
            "b/width-bucket/ascending/expr",
            cause,
            BOTH_CAUSE,
            partial(select_expr, "wb", "width_bucket(x, 0.0D, 1.0D, 4L)"),
        ),
        Cell(
            "b/width-bucket/ascending/typed",
            cause,
            BOTH_CAUSE,
            partial(
                select_column,
                "wb",
                lambda fn: fn.width_bucket(fn.col("x"), fn.lit(0.0), fn.lit(1.0), fn.lit(4)),
            ),
        ),
        Cell(
            "b/width-bucket/finite/typed",
            cause,
            BOTH_CONTROL,
            partial(
                select_column,
                "wbf",
                lambda fn: fn.width_bucket(fn.col("x"), fn.lit(0.0), fn.lit(1.0), fn.lit(4)),
            ),
        ),
        Cell(
            "b/width-bucket/write",
            cause,
            BOTH_CAUSE,
            partial(
                store,
                "width_bucket_store",
                "id INT, a BIGINT",
                ("INSERT INTO {d} SELECT id, width_bucket(x, 0.0D, 1.0D, 4L) FROM {wb}",),
                "",
            ),
        ),
    ]
    return found


def _divide_cells() -> list[Cell]:
    cause = "b-divide-negative-zero"
    found = sql_cells(
        cause,
        [
            ("b/divide-zero/divide/sql", OFF_CAUSE, "SELECT id, x / y AS v FROM {dz}"),
            ("b/divide-zero/remainder/sql", OFF_CAUSE, "SELECT id, x % y AS v FROM {dz}"),
            ("b/divide-zero/mod/sql", OFF_CAUSE, "SELECT id, mod(x, y) AS v FROM {dz}"),
            ("b/divide-zero/pmod/sql", OFF_CAUSE, "SELECT id, pmod(x, y) AS v FROM {dz}"),
            (
                "b/divide-zero/try-divide/sql",
                BOTH_CONTROL,
                "SELECT id, try_divide(x, y) AS v FROM {dz}",
            ),
            (
                "b/divide-zero/divide/sql-literal",
                OFF_CAUSE,
                "SELECT CAST('1.0' AS DOUBLE) / CAST('-0.0' AS DOUBLE) AS v",
            ),
            ("b/divide-zero/divide-positive/sql", BOTH_CONTROL, "SELECT id, x / y AS v FROM {dp}"),
            (
                "b/divide-zero/remainder-positive/sql",
                OFF_CONTROL,
                "SELECT id, x % y AS v FROM {dp}",
            ),
            (
                "b/divide-zero/try-divide-positive/sql",
                BOTH_CONTROL,
                "SELECT id, try_divide(x, y) AS v FROM {dp}",
            ),
        ],
    )
    found += [
        Cell("b/divide-zero/divide/expr", cause, OFF_CAUSE, partial(select_expr, "dz", "x / y")),
        Cell(
            "b/divide-zero/divide/typed",
            cause,
            OFF_CAUSE,
            partial(select_column, "dz", lambda fn: fn.col("x") / fn.col("y")),
        ),
        Cell(
            "b/divide-zero/remainder/typed",
            cause,
            OFF_CAUSE,
            partial(select_column, "dz", lambda fn: fn.col("x") % fn.col("y")),
        ),
        Cell(
            "b/divide-zero/pmod/typed",
            cause,
            OFF_CAUSE,
            partial(select_column, "dz", lambda fn: fn.pmod(fn.col("x"), fn.col("y"))),
        ),
        Cell(
            "b/divide-zero/divide-positive/typed",
            cause,
            OFF_CONTROL,
            partial(select_column, "dp", lambda fn: fn.col("x") / fn.col("y")),
        ),
        Cell(
            "b/divide-zero/write",
            cause,
            OFF_CAUSE,
            partial(
                store,
                "divide_store",
                "id INT, a DOUBLE, b DOUBLE",
                ("INSERT INTO {d} SELECT id, x / y, x % y FROM {dz}",),
                "",
            ),
        ),
    ]
    return found


def _sum_cells() -> list[Cell]:
    cause = "b-sum-order"
    found = sql_cells(
        cause,
        [
            ("b/sum/sql", BOTH_CAUSE, "SELECT sum(v + 0.2D) AS v FROM {fsum}"),
            ("b/sum/avg/sql", BOTH_CAUSE, "SELECT avg(v + 0.2D) AS v FROM {fsum}"),
            ("b/sum/plain/sql", BOTH_CONTROL, "SELECT sum(v) AS v FROM {fsum}"),
            (
                "b/sum/window/sql",
                BOTH_CONTROL,
                "SELECT id, sum(v + 0.2D) OVER (ORDER BY id) AS v FROM {fsum}",
            ),
            ("b/sum/integers/sql", BOTH_CONTROL, "SELECT sum(v) AS v FROM {fi}"),
        ],
    )
    found += [
        Cell(
            "b/sum/typed",
            cause,
            BOTH_CAUSE,
            partial(aggregate, "fsum", lambda fn: fn.sum(fn.col("v") + fn.lit(0.2))),
        ),
        Cell(
            "b/sum/expr",
            cause,
            BOTH_CAUSE,
            partial(aggregate, "fsum", lambda fn: fn.expr("sum(v + 0.2D)")),
        ),
        Cell(
            "b/sum/write",
            cause,
            BOTH_CAUSE,
            partial(
                store,
                "sum_store",
                "a DOUBLE, b DOUBLE",
                ("INSERT INTO {d} SELECT sum(v + 0.2D), avg(v + 0.2D) FROM {fsum}",),
                "",
            ),
        ),
    ]
    return found


def _power_cells() -> list[Cell]:
    cause = "b-power-null-base"
    found = sql_cells(
        cause,
        [
            ("b/power/sql", BOTH_CAUSE, "SELECT id, power(v, 0.0D) AS v FROM {fz}"),
            ("b/power/integer-exponent/sql", BOTH_CAUSE, "SELECT id, power(v, 0) AS v FROM {fz}"),
            ("b/power/pow/sql", BOTH_CAUSE, "SELECT id, pow(v, 0.0D) AS v FROM {fz}"),
            (
                "b/power/sql-filter",
                BOTH_CAUSE,
                "SELECT id FROM {fz} WHERE power(v, 0.0D) = 1.0D",
            ),
            ("b/power/one/sql", BOTH_CONTROL, "SELECT id, power(v, 1.0D) AS v FROM {fz}"),
            (
                "b/power/null-literal/sql",
                BOTH_CONTROL,
                "SELECT power(CAST(NULL AS DOUBLE), 0.0D) AS v",
            ),
        ],
    )
    found += [
        Cell(
            "b/power/typed",
            cause,
            BOTH_CAUSE,
            partial(select_column, "fz", lambda fn: fn.pow(fn.col("v"), fn.lit(0.0))),
        ),
        Cell("b/power/expr", cause, BOTH_CAUSE, partial(select_expr, "fz", "power(v, 0.0D)")),
        Cell(
            "b/power/write",
            cause,
            BOTH_CAUSE,
            partial(
                store,
                "power_store",
                "id INT, a DOUBLE",
                ("INSERT INTO {d} SELECT id, power(v, 0.0D) FROM {fz}",),
                "",
            ),
        ),
    ]
    return found


def _in_list_cells() -> list[Cell]:
    cause = "b-in-not-in-null"
    and_null = "v IN (1, 2, 3, 4) AND v NOT IN (5, NULL)"
    found = sql_cells(
        cause,
        [
            ("b/in-list/and-null/sql", BOTH_CAUSE, f"SELECT id, ({and_null}) AS v FROM {{fi}}"),
            (
                "b/in-list/and-null-reversed/sql",
                BOTH_CAUSE,
                "SELECT id, (v NOT IN (5, NULL) AND v IN (1, 2, 3, 4)) AS v FROM {fi}",
            ),
            (
                "b/in-list/overlap/sql",
                BOTH_CAUSE,
                "SELECT id, (v IN (1, 2) AND v NOT IN (2, NULL)) AS v FROM {fi}",
            ),
            (
                "b/in-list/no-null/sql",
                BOTH_CONTROL,
                "SELECT id, (v IN (1, 2, 3, 4) AND v NOT IN (5, 6)) AS v FROM {fi}",
            ),
            (
                "b/in-list/not-in-null/sql",
                BOTH_CONTROL,
                "SELECT id, (v NOT IN (5, NULL)) AS v FROM {fi}",
            ),
            (
                "b/in-list/and-null/sql-filter",
                BOTH_CONTROL,
                f"SELECT id FROM {{fi}} WHERE NOT ({and_null})",
            ),
        ],
    )
    found += [
        Cell("b/in-list/and-null/expr", cause, BOTH_CAUSE, partial(select_expr, "fi", and_null)),
        Cell(
            "b/in-list/and-null/typed",
            cause,
            BOTH_CAUSE,
            partial(
                select_column,
                "fi",
                lambda fn: fn.col("v").isin(1, 2, 3, 4) & ~fn.col("v").isin(5, None),
            ),
        ),
        Cell(
            "b/in-list/write",
            cause,
            BOTH_CAUSE,
            partial(
                store,
                "in_list_store",
                "id INT, a BOOLEAN",
                (f"INSERT INTO {{d}} SELECT id, {and_null} FROM {{fi}}",),
                "",
            ),
        ),
    ]
    return found


def _number_text_cells() -> list[Cell]:
    cause = "b-java-number-grammar"
    found = sql_cells(
        cause,
        [
            (
                "b/number-text/cast-hex/sql-literal",
                OFF_CAUSE,
                "SELECT CAST('0x1p3' AS DOUBLE) AS v",
            ),
            (
                "b/number-text/cast-hex-fraction/sql-literal",
                OFF_CAUSE,
                "SELECT CAST('0x1.8p1' AS DOUBLE) AS v",
            ),
            (
                "b/number-text/try-cast-hex/sql-literal",
                BOTH_CAUSE,
                "SELECT try_cast('0x1p3' AS DOUBLE) AS v",
            ),
            (
                "b/number-text/cast/sql-column",
                OFF_CAUSE,
                "SELECT id, CAST(t AS DOUBLE) AS v FROM {st}",
            ),
            (
                "b/number-text/try-cast/sql-column",
                BOTH_CAUSE,
                "SELECT id, try_cast(t AS DOUBLE) AS v FROM {st}",
            ),
            (
                "b/number-text/from-csv/sql-column",
                BOTH_CAUSE,
                "SELECT id, from_csv(t, 'a DOUBLE').a AS v FROM {st}",
            ),
            (
                "b/number-text/from-csv-space/sql-literal",
                BOTH_CAUSE,
                "SELECT from_csv(' 0.8', 'a DOUBLE').a AS v",
            ),
            (
                "b/number-text/from-csv-suffix/sql-literal",
                BOTH_CAUSE,
                "SELECT from_csv('1d', 'a DOUBLE').a AS v",
            ),
            (
                "b/number-text/from-csv-inf/sql-literal",
                BOTH_CAUSE,
                "SELECT from_csv('inf', 'a DOUBLE').a AS v",
            ),
            (
                "b/number-text/cast-plain/sql-literal",
                BOTH_CONTROL,
                "SELECT CAST('1.5' AS DOUBLE) AS v",
            ),
            (
                "b/number-text/from-csv-plain/sql-literal",
                BOTH_CONTROL,
                "SELECT from_csv('2.5', 'a DOUBLE').a AS v",
            ),
        ],
    )
    found += [
        Cell(
            "b/number-text/cast/typed",
            cause,
            OFF_CAUSE,
            partial(select_column, "st", lambda fn: fn.col("t").cast("double")),
        ),
        Cell(
            "b/number-text/cast/expr",
            cause,
            OFF_CAUSE,
            partial(select_expr, "st", "CAST(t AS DOUBLE)"),
        ),
        Cell(
            "b/number-text/from-csv/typed",
            cause,
            BOTH_CAUSE,
            partial(
                select_column, "st", lambda fn: fn.from_csv(fn.col("t"), "a DOUBLE").getField("a")
            ),
        ),
        Cell(
            "b/number-text/write",
            cause,
            BOTH_CAUSE,
            partial(
                store,
                "number_text_store",
                "id INT, a DOUBLE, b DOUBLE",
                (
                    "INSERT INTO {d} SELECT id, from_csv(t, 'a DOUBLE').a, "
                    "try_cast(t AS DOUBLE) FROM {st}",
                ),
                "",
            ),
        ),
    ]
    return found


def _nan_order_cells() -> list[Cell]:
    cause = "b-sign-set-nan-order"
    shapes = {
        "array-min": "SELECT id, array_min(array(x, 1.0D)) AS v FROM {src}",
        "array-max": "SELECT id, array_max(array(x, 1.0D)) AS v FROM {src}",
        "greater": "SELECT id, x > 1.0D AS v FROM {src}",
        "less": "SELECT id, x < 1.0D AS v FROM {src}",
        "median": "SELECT median(x) AS v FROM {src}",
        "percentile-cont": "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY x) AS v FROM {src}",
    }
    array_shapes = {
        "column-sort-array": "SELECT id, sort_array(xs) AS v FROM {src}",
        "column-sort-array-descending": "SELECT id, sort_array(xs, false) AS v FROM {src}",
        "column-array-sort": "SELECT id, array_sort(xs) AS v FROM {src}",
        "column-array-min": "SELECT id, array_min(xs) AS v FROM {src}",
        "column-array-max": "SELECT id, array_max(xs) AS v FROM {src}",
    }
    rows = []
    for name, text in shapes.items():
        rows.append((f"b/nan-order/{name}/sql", BOTH_CAUSE, text.replace("{src}", "{nn}")))
        rows.append(
            (f"b/nan-order/{name}-canonical/sql", BOTH_CONTROL, text.replace("{src}", "{np}"))
        )
    for name, text in array_shapes.items():
        rows.append((f"b/nan-order/{name}/sql", BOTH_CAUSE, text.replace("{src}", "{nna}")))
        rows.append(
            (f"b/nan-order/{name}-canonical/sql", BOTH_CONTROL, text.replace("{src}", "{npa}"))
        )
    approx = "SELECT percentile_approx(x, 0.5D) AS v FROM {src}"
    rows.append(
        ("b/nan-order/percentile-approx/sql", BOTH_CONTROL, approx.replace("{src}", "{nn}"))
    )
    rows.append(
        (
            "b/nan-order/percentile-approx-canonical/sql",
            BOTH_CONTROL,
            approx.replace("{src}", "{np}"),
        )
    )
    found = sql_cells(cause, rows)
    found += [
        Cell(
            "b/nan-order/array-min/expr",
            cause,
            BOTH_CAUSE,
            partial(select_expr, "nn", "array_min(array(x, 1.0D))"),
        ),
        Cell(
            "b/nan-order/array-min/typed",
            cause,
            BOTH_CAUSE,
            partial(
                select_column, "nn", lambda fn: fn.array_min(fn.array(fn.col("x"), fn.lit(1.0)))
            ),
        ),
        Cell(
            "b/nan-order/median/typed",
            cause,
            BOTH_CAUSE,
            partial(aggregate, "nn", lambda fn: fn.median("x")),
        ),
        Cell(
            "b/nan-order/write",
            cause,
            BOTH_CAUSE,
            partial(
                store,
                "nan_order_store",
                "id INT, a DOUBLE, b BOOLEAN",
                ("INSERT INTO {d} SELECT id, array_min(array(x, 1.0D)), x > 1.0D FROM {nn}",),
                "",
            ),
        ),
    ]
    return found


def _to_json_cells() -> list[Cell]:
    cause = "b-to-json-null-fields"
    struct_text = "to_json(named_struct('a', 1, 'b', CAST(NULL AS INT)))"
    settings_rows = {
        "struct": f"SELECT {struct_text} AS v",
        "nested": "SELECT to_json(named_struct('a', named_struct('c', CAST(NULL AS STRING)), "
        "'b', array(1, NULL))) AS v",
        "array-of-struct": "SELECT to_json(array(named_struct('a', CAST(NULL AS INT)))) AS v",
    }
    found = [
        Cell(f"b/to-json/{name}/sql", cause, BOTH_CAUSE, partial(run_sql, text), NULL_FIELDS)
        for name, text in settings_rows.items()
    ]
    found += [
        Cell(
            "b/to-json/map/sql",
            cause,
            BOTH_CONTROL,
            partial(run_sql, "SELECT to_json(map('k', CAST(NULL AS INT))) AS v"),
            NULL_FIELDS,
        ),
        Cell(
            "b/to-json/columns/typed",
            cause,
            BOTH_CAUSE,
            partial(
                select_column, "fi", lambda fn: fn.to_json(fn.struct(fn.col("id"), fn.col("v")))
            ),
            NULL_FIELDS,
        ),
        Cell(
            "b/to-json/columns/expr",
            cause,
            BOTH_CAUSE,
            partial(select_expr, "fi", "to_json(named_struct('id', id, 'v', v))"),
            NULL_FIELDS,
        ),
        Cell(
            "b/to-json/option/sql",
            cause,
            BOTH_CAUSE,
            partial(
                run_sql,
                "SELECT to_json(named_struct('a', 1, 'b', CAST(NULL AS INT)), "
                "map('ignoreNullFields', 'false')) AS v",
            ),
        ),
        Cell(
            "b/to-json/struct-default/sql",
            cause,
            BOTH_CONTROL,
            partial(run_sql, f"SELECT {struct_text} AS v"),
        ),
        Cell(
            "b/to-json/columns-default/typed",
            cause,
            BOTH_CONTROL,
            partial(
                select_column, "fi", lambda fn: fn.to_json(fn.struct(fn.col("id"), fn.col("v")))
            ),
        ),
        Cell(
            "b/to-json/write",
            cause,
            BOTH_CAUSE,
            partial(
                store,
                "to_json_store",
                "id INT, j STRING",
                ("INSERT INTO {d} SELECT id, to_json(named_struct('id', id, 'v', v)) FROM {fi}",),
                "",
            ),
            NULL_FIELDS,
        ),
    ]
    return found


def _empty_decimal_cells() -> list[Cell]:
    cause = "b-empty-string-decimal"
    found = sql_cells(
        cause,
        [
            (
                "b/empty-decimal/empty/sql-literal",
                OFF_CAUSE,
                "SELECT CAST('' AS DECIMAL(10,2)) AS v",
            ),
            (
                "b/empty-decimal/blank/sql-literal",
                OFF_CAUSE,
                "SELECT CAST(' ' AS DECIMAL(10,2)) AS v",
            ),
            (
                "b/empty-decimal/try-cast/sql-literal",
                BOTH_CAUSE,
                "SELECT try_cast('' AS DECIMAL(10,2)) AS v",
            ),
            (
                "b/empty-decimal/plain/sql-literal",
                BOTH_CONTROL,
                "SELECT CAST('1.5' AS DECIMAL(10,2)) AS v",
            ),
        ],
    )
    found.append(
        Cell(
            "b/empty-decimal/write",
            cause,
            OFF_CAUSE,
            partial(
                store,
                "empty_decimal_store",
                "id INT, a DECIMAL(10,2)",
                ("INSERT INTO {d} SELECT 1, CAST('' AS DECIMAL(10,2))",),
                "",
            ),
        )
    )
    return found


def part_b_cells() -> list[Cell]:
    return (
        _log_cells()
        + _signum_cells()
        + _atan2_cells()
        + _zero_equality_cells()
        + _width_bucket_cells()
        + _divide_cells()
        + _sum_cells()
        + _power_cells()
        + _in_list_cells()
        + _number_text_cells()
        + _nan_order_cells()
        + _to_json_cells()
        + _empty_decimal_cells()
    )
