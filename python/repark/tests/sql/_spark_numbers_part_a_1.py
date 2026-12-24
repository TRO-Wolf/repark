from __future__ import annotations

from collections.abc import Callable
from decimal import Decimal
from functools import partial
from typing import Any

from _spark_numbers_kit_1 import (
    A_ROWS,
    A_SCHEMA,
    BIG,
    BOTH_CAUSE,
    BOTH_CONTROL,
    FORMATS,
    OFF_CAUSE,
    SMALL,
    Cell,
    Context,
    sql_cells,
    store,
)


def _a_filters() -> list[Cell]:
    filters = {
        "l-lt-big": (BOTH_CAUSE, "{t}", f"l < {BIG}"),
        "big-gt-l": (BOTH_CAUSE, "{t}", f"{BIG} > l"),
        "l-ge-small": (BOTH_CAUSE, "{t}", f"l >= {SMALL}"),
        "i-le-far": (BOTH_CAUSE, "{t}", "i <= 99999999999999999999"),
        "far-negative-lt-i": (BOTH_CAUSE, "{t}", "-99999999999999999999 < i"),
        "l-lt-38-digits": (BOTH_CAUSE, "{t}", "l < " + "9" * 38),
        "l-le-half-above": (BOTH_CAUSE, "{t}", "l <= 9223372036854775807.5"),
        "l-plus-zero-le-fraction": (BOTH_CAUSE, "{t}", "l + 0 <= 9223372036854775808.25"),
        "abs-i-lt-bd": (OFF_CAUSE, "{t}", "abs(i) < 9223372036854775808BD"),
        "cast-i-gt-half-below": (BOTH_CAUSE, "{t}", "CAST(i AS BIGINT) > -9223372036854775808.5"),
        "parquet-l-lt-big": (BOTH_CAUSE, "{pa}", f"l < {BIG}"),
        "parquet-smallint-gt-far": (BOTH_CAUSE, "{pa}", "s > -99999999999999999999"),
        "parquet-tinyint-lt-big": (BOTH_CAUSE, "{pa}", f"b < {BIG}"),
        "parquet-big-ge-smallint": (BOTH_CAUSE, "{pa}", f"{BIG} >= s"),
        "l-eq-big": (BOTH_CONTROL, "{t}", f"l = {BIG}"),
        "l-ne-big": (BOTH_CONTROL, "{t}", f"l <> {BIG}"),
        "l-null-safe-big": (BOTH_CONTROL, "{t}", f"l <=> {BIG}"),
        "l-in-big": (BOTH_CONTROL, "{t}", f"l IN (5, {BIG})"),
        "l-not-in-big": (BOTH_CONTROL, "{t}", f"l NOT IN (5, {BIG})"),
        "l-lt-double": (BOTH_CONTROL, "{t}", "l < 1e30"),
        "l-lt-big-double": (BOTH_CONTROL, "{t}", f"l < {BIG}D"),
        "cast-l-decimal-lt-big": (BOTH_CONTROL, "{t}", f"CAST(l AS DECIMAL(20,0)) < {BIG}"),
        "l-lt-cast-big": (BOTH_CONTROL, "{t}", f"l < CAST({BIG} AS DECIMAL(20,0))"),
        "l-gt-in-range": (BOTH_CONTROL, "{t}", "l > 2.5"),
        "i-lt-in-range-edge": (BOTH_CONTROL, "{t}", "i < 2147483647.5"),
        "l-gt-big": (BOTH_CONTROL, "{t}", f"l > {BIG}"),
        "i-lt-bigint-literal": (BOTH_CONTROL, "{t}", "i < 2147483648"),
    }
    return sql_cells(
        "a-beyond-long-literal",
        [
            (f"a/filter/{name}", roles, f"SELECT id FROM {source} WHERE {where}")
            for name, (roles, source, where) in filters.items()
        ],
    )


def _a_projections() -> list[Cell]:
    projections = {
        "l-lt-big": (BOTH_CAUSE, f"l < {BIG}"),
        "l-gt-big": (BOTH_CAUSE, f"l > {BIG}"),
        "small-lt-i": (BOTH_CAUSE, f"{SMALL} < i"),
        "case": (BOTH_CAUSE, f"CASE WHEN l < {BIG} THEN 1 ELSE 0 END"),
        "l-lt-double": (BOTH_CONTROL, "l < 1e30"),
        "l-eq-big": (BOTH_CONTROL, f"l = {BIG}"),
    }
    return sql_cells(
        "a-beyond-long-literal",
        [
            (f"a/project/{name}", roles, f"SELECT id, {value} AS r FROM {{t}}")
            for name, (roles, value) in projections.items()
        ],
    )


def _a_contexts() -> list[Cell]:
    contexts = {
        "not-ge": (BOTH_CAUSE, f"NOT (l >= {BIG})"),
        "not-gt": (BOTH_CAUSE, f"NOT (l > {BIG})"),
        "not-le-small": (BOTH_CAUSE, f"NOT (l <= {SMALL})"),
        "and": (BOTH_CAUSE, f"l < {BIG} AND id > 2"),
        "or": (BOTH_CAUSE, f"l < {BIG} OR id = 0"),
        "between": (BOTH_CAUSE, f"l BETWEEN {SMALL} AND {BIG}"),
        "between-int": (BOTH_CAUSE, f"i BETWEEN {SMALL} AND {BIG}"),
        "case-when": (BOTH_CAUSE, f"CASE WHEN l < {BIG} THEN true ELSE false END"),
        "if": (BOTH_CAUSE, f"if(l < {BIG}, true, false)"),
        "coalesce": (BOTH_CAUSE, f"coalesce(l < {BIG}, false)"),
        "equals-true": (BOTH_CAUSE, f"(l < {BIG}) = true"),
        "is-null": (BOTH_CAUSE, f"(l < {BIG}) IS NULL"),
        "is-not-null": (BOTH_CAUSE, f"(l > {BIG}) IS NOT NULL"),
        "nested": (BOTH_CAUSE, f"(l < {BIG} AND i < {BIG}) OR id = 0"),
        "not-lt": (BOTH_CONTROL, f"NOT (l < {BIG})"),
        "and-false": (BOTH_CONTROL, f"l > {BIG} AND id > 2"),
        "or-false": (BOTH_CONTROL, f"l > {BIG} OR id = 4"),
        "between-zero": (BOTH_CONTROL, f"l BETWEEN 0 AND {BIG}"),
        "not-between": (BOTH_CONTROL, f"l NOT BETWEEN {SMALL} AND {BIG}"),
        "case-null": (BOTH_CONTROL, f"CASE WHEN l > {BIG} THEN false END IS NULL"),
    }
    rows = [
        (f"a/context/{name}", roles, f"SELECT id FROM {{t}} WHERE {where}")
        for name, (roles, where) in contexts.items()
    ]
    rows += [
        ("a/context/count", BOTH_CAUSE, f"SELECT count(*) AS c FROM {{t}} WHERE l < {BIG}"),
        (
            "a/context/having",
            BOTH_CAUSE,
            f"SELECT id, max(l) AS m FROM {{t}} GROUP BY id HAVING max(l) < {BIG}",
        ),
        (
            "a/context/subquery",
            BOTH_CAUSE,
            f"SELECT id FROM (SELECT id, l FROM {{t}}) WHERE l < {BIG}",
        ),
        (
            "a/context/join-inner",
            BOTH_CAUSE,
            f"SELECT a.id, b.id AS bid FROM {{t}} a JOIN {{t}} b ON a.id = b.id AND a.l < {BIG}",
        ),
        (
            "a/context/join-left",
            BOTH_CAUSE,
            f"SELECT a.id, b.id AS bid FROM {{t}} a LEFT JOIN {{t}} b "
            f"ON a.id = b.id AND b.l < {BIG}",
        ),
        (
            "a/context/join-literal-left",
            BOTH_CAUSE,
            f"SELECT a.id, b.id AS bid FROM {{t}} a JOIN {{t}} b ON a.id = b.id AND {BIG} > b.l",
        ),
        (
            "a/context/join-equal-control",
            BOTH_CONTROL,
            f"SELECT a.id, b.id AS bid FROM {{t}} a JOIN {{t}} b ON a.id = b.id AND a.l <> {BIG}",
        ),
    ]
    return sql_cells("a-beyond-long-literal", rows)


def _a_frame(build: Callable[[Any, Any, Decimal, Decimal], Any], context: Context) -> Any:
    return build(context.frames["a"], context.functions, Decimal(BIG), Decimal(SMALL))


def _a_parquet(build: Callable[[Any, Any, Decimal, Decimal], Any], context: Context) -> Any:
    return build(context.frames["pa"], context.functions, Decimal(BIG), Decimal(SMALL))


def _a_join(context: Context) -> Any:
    frame, fn = context.frames["a"], context.functions
    left, right = frame.alias("left_side"), frame.alias("right_side")
    on = (fn.col("left_side.id") == fn.col("right_side.id")) & (
        fn.col("left_side.l") < fn.lit(Decimal(BIG))
    )
    return left.join(right, on).select(fn.col("left_side.id"))


def _a_sql_view(context: Context) -> Any:
    view = f"{context.names['p_']}_view"
    context.session.sql(
        f"CREATE OR REPLACE TEMP VIEW {view} AS SELECT id FROM {context.names['t']} WHERE l < {BIG}"
    ).collect()
    return context.session.table(view)


def _a_sql_view_control(context: Context) -> Any:
    view = f"{context.names['p_']}_view_control"
    context.session.sql(
        f"CREATE OR REPLACE TEMP VIEW {view} AS SELECT id FROM {context.names['t']} "
        f"WHERE l <> {BIG}"
    ).collect()
    return context.session.table(view)


def _a_frame_view(context: Context) -> Any:
    view = f"{context.names['p_']}_frame_view"
    fn = context.functions
    context.frames["a"].filter(fn.col("l") < fn.lit(Decimal(BIG))).createOrReplaceTempView(view)
    return context.session.sql(f"SELECT id FROM {view}")


def _a_frame_cache(context: Context) -> Any:
    fn = context.functions
    return context.frames["a"].filter(fn.col("l") < fn.lit(Decimal(BIG))).select("id").cache()


def _a_frame_append(context: Context) -> Any:
    table = f"{context.names['ns']}.frame_append"
    context.session.sql(f"CREATE TABLE {table} (id INT, l BIGINT) USING iceberg").collect()
    fn = context.functions
    source = context.frames["a"].filter(fn.col("l") < fn.lit(Decimal(BIG)))
    source.select("id", "l").writeTo(table).append()
    return context.session.table(table)


def _a_frames() -> list[Cell]:
    typed: dict[str, tuple[tuple[tuple[str, str], ...], Callable[..., Any]]] = {
        "typed/col-lt-lit": (
            BOTH_CAUSE,
            lambda d, fn, big, small: d.filter(fn.col("l") < fn.lit(big)).select("id"),
        ),
        "typed/lit-gt-col": (
            BOTH_CAUSE,
            lambda d, fn, big, small: d.filter(fn.lit(big) > fn.col("l")).select("id"),
        ),
        "typed/col-lt-decimal": (
            BOTH_CAUSE,
            lambda d, fn, big, small: d.filter(fn.col("l") < big).select("id"),
        ),
        "typed/col-gt-small": (
            BOTH_CAUSE,
            lambda d, fn, big, small: d.filter(fn.col("l") > fn.lit(small)).select("id"),
        ),
        "typed/not-ge": (
            BOTH_CAUSE,
            lambda d, fn, big, small: d.filter(~(fn.col("l") >= fn.lit(big))).select("id"),
        ),
        "typed/between": (
            BOTH_CAUSE,
            lambda d, fn, big, small: d.filter(
                fn.col("l").between(fn.lit(small), fn.lit(big))
            ).select("id"),
        ),
        "typed/and": (
            BOTH_CAUSE,
            lambda d, fn, big, small: d.filter(
                (fn.col("l") < fn.lit(big)) & (fn.col("id") > 2)
            ).select("id"),
        ),
        "typed/or": (
            BOTH_CAUSE,
            lambda d, fn, big, small: d.filter(
                (fn.col("l") < fn.lit(big)) | (fn.col("id") == 0)
            ).select("id"),
        ),
        "typed/when": (
            BOTH_CAUSE,
            lambda d, fn, big, small: d.select(
                "id", fn.when(fn.col("l") < fn.lit(big), 1).otherwise(0).alias("r")
            ),
        ),
        "typed/project": (
            BOTH_CAUSE,
            lambda d, fn, big, small: d.select("id", (fn.col("l") < fn.lit(big)).alias("r")),
        ),
        "typed/project-int": (
            BOTH_CAUSE,
            lambda d, fn, big, small: d.select("id", (fn.col("i") >= fn.lit(small)).alias("r")),
        ),
        "typed/col-eq-lit": (
            BOTH_CONTROL,
            lambda d, fn, big, small: d.filter(fn.col("l") == fn.lit(big)).select("id"),
        ),
        "typed/col-isin": (
            BOTH_CONTROL,
            lambda d, fn, big, small: d.filter(fn.col("l").isin(big)).select("id"),
        ),
        "typed/col-lt-double": (
            BOTH_CONTROL,
            lambda d, fn, big, small: d.filter(fn.col("l") < fn.lit(1e30)).select("id"),
        ),
        "typed/cast-col-lt-lit": (
            BOTH_CONTROL,
            lambda d, fn, big, small: d.filter(
                fn.col("l").cast("decimal(20,0)") < fn.lit(big)
            ).select("id"),
        ),
        "expr/filter": (
            BOTH_CAUSE,
            lambda d, fn, big, small: d.filter(fn.expr(f"l < {BIG}")).select("id"),
        ),
        "expr/project": (
            BOTH_CAUSE,
            lambda d, fn, big, small: d.select("id", fn.expr(f"l < {BIG}").alias("r")),
        ),
        "expr/filter-ne": (
            BOTH_CONTROL,
            lambda d, fn, big, small: d.filter(fn.expr(f"l <> {BIG}")).select("id"),
        ),
        "expr/filter-double": (
            BOTH_CONTROL,
            lambda d, fn, big, small: d.filter(fn.expr("l < 1e30")).select("id"),
        ),
        "method/filter-text": (
            BOTH_CAUSE,
            lambda d, fn, big, small: d.filter(f"l < {BIG}").select("id"),
        ),
        "method/where-not": (
            BOTH_CAUSE,
            lambda d, fn, big, small: d.where(f"NOT (l >= {BIG})").select("id"),
        ),
        "method/select-expr": (
            BOTH_CAUSE,
            lambda d, fn, big, small: d.selectExpr("id", f"l < {BIG} AS r"),
        ),
        "method/filter-text-ne": (
            BOTH_CONTROL,
            lambda d, fn, big, small: d.filter(f"l <> {BIG}").select("id"),
        ),
        "method/select-expr-double": (
            BOTH_CONTROL,
            lambda d, fn, big, small: d.selectExpr("id", "l < 1e30 AS r"),
        ),
    }
    found = [
        Cell(f"a/{name}", "a-beyond-long-literal", roles, partial(_a_frame, build))
        for name, (roles, build) in typed.items()
    ]
    found += [
        Cell(
            "a/typed/parquet-col-lt-lit",
            "a-beyond-long-literal",
            BOTH_CAUSE,
            partial(
                _a_parquet,
                lambda d, fn, big, small: d.filter(fn.col("l") < fn.lit(big)).select("id"),
            ),
        ),
        Cell(
            "a/typed/parquet-smallint-project",
            "a-beyond-long-literal",
            BOTH_CAUSE,
            partial(
                _a_parquet,
                lambda d, fn, big, small: d.select("id", (fn.col("s") > fn.lit(small)).alias("r")),
            ),
        ),
        Cell("a/typed/join", "a-beyond-long-literal", BOTH_CAUSE, _a_join),
        Cell("a/view/sql-view", "a-beyond-long-literal", BOTH_CAUSE, _a_sql_view),
        Cell("a/view/sql-view-ne", "a-beyond-long-literal", BOTH_CONTROL, _a_sql_view_control),
        Cell("a/view/frame-view", "a-beyond-long-literal", BOTH_CAUSE, _a_frame_view),
        Cell("a/view/frame-cache", "a-beyond-long-literal", BOTH_CAUSE, _a_frame_cache),
        Cell("a/write/frame-append", "a-beyond-long-literal", BOTH_CAUSE, _a_frame_append),
    ]
    return found


def _a_writes() -> list[Cell]:
    statements = {
        "delete-lt": (BOTH_CAUSE, f"DELETE FROM {{d}} WHERE l < {BIG}"),
        "delete-not": (BOTH_CAUSE, f"DELETE FROM {{d}} WHERE NOT (l >= {BIG})"),
        "delete-between": (BOTH_CAUSE, f"DELETE FROM {{d}} WHERE l BETWEEN {SMALL} AND {BIG}"),
        "delete-and": (BOTH_CAUSE, f"DELETE FROM {{d}} WHERE l > {SMALL} AND id <> 2"),
        "update-le": (BOTH_CAUSE, f"UPDATE {{d}} SET i = 0 WHERE l <= {BIG}"),
        "update-literal-left": (BOTH_CAUSE, f"UPDATE {{d}} SET i = 0 WHERE {BIG} > l"),
        "update-set": (BOTH_CAUSE, f"UPDATE {{d}} SET b = CASE WHEN l < {BIG} THEN 1 ELSE 0 END"),
        "merge-on-delete": (
            BOTH_CAUSE,
            f"MERGE INTO {{d}} t USING (SELECT 1 AS k) s ON t.l < {BIG} WHEN MATCHED THEN DELETE",
        ),
        "merge-matched-and": (
            BOTH_CAUSE,
            f"MERGE INTO {{d}} t USING (SELECT id AS k FROM {{d}}) s ON t.id = s.k "
            f"WHEN MATCHED AND t.l < {BIG} THEN UPDATE SET i = 0",
        ),
        "merge-not-matched": (
            BOTH_CAUSE,
            f"MERGE INTO {{d}} t USING (SELECT id + 10 AS k, l FROM {{d}}) s ON t.id = s.k "
            f"WHEN NOT MATCHED AND s.l < {BIG} THEN INSERT (id, l, i, s, b) "
            "VALUES (s.k, s.l, 1, 1, 1)",
        ),
        "merge-not-matched-by-source": (
            BOTH_CAUSE,
            f"MERGE INTO {{d}} t USING (SELECT 100 AS k) s ON t.id = s.k "
            f"WHEN NOT MATCHED BY SOURCE AND t.l < {BIG} THEN DELETE",
        ),
        "insert-select": (
            BOTH_CAUSE,
            f"INSERT INTO {{d}} SELECT id + 20, l, i, s, b FROM {{d}} WHERE l < {BIG}",
        ),
        "delete-ne": (BOTH_CONTROL, f"DELETE FROM {{d}} WHERE l <> {BIG}"),
        "delete-double": (BOTH_CONTROL, "DELETE FROM {d} WHERE l < 1e30"),
        "delete-or-false": (BOTH_CONTROL, f"DELETE FROM {{d}} WHERE l > {BIG} OR id = 2"),
        "replace-where": (
            BOTH_CONTROL,
            f"INSERT INTO {{d}} REPLACE WHERE l < {BIG} SELECT 30, 1, 1, 1, 1",
        ),
    }
    found = []
    for table_format, properties in FORMATS.items():
        for name, (roles, statement) in statements.items():
            table = f"{table_format}_{name.replace('-', '_')}"
            build = partial(
                store,
                table,
                A_SCHEMA,
                (f"INSERT INTO {{d}} VALUES {A_ROWS}", statement),
                properties,
            )
            found.append(
                Cell(f"a/write/{table_format}/{name}", "a-beyond-long-literal", roles, build)
            )
    found.append(
        Cell(
            "a/write/insert-project",
            "a-beyond-long-literal",
            BOTH_CAUSE,
            partial(
                store,
                "insert_project",
                "id INT, r BOOLEAN",
                (f"INSERT INTO {{d}} SELECT id, l < {BIG} FROM {{t}}",),
                "",
            ),
        )
    )
    return found


def part_a_cells() -> list[Cell]:
    return _a_filters() + _a_projections() + _a_contexts() + _a_frames() + _a_writes()
