"""Explicit DataFrame calls for the 37 recorded Python cases. No dynamic execution."""

from __future__ import annotations

from typing import Any


def run_frame(session: Any, functions: Any, key: str, text: str) -> Any:
    """Dispatch the pinned expressions, using their SQL literals only as SQL."""
    parts = text.split("'")
    if "-view" in key:
        session.sql(parts[1]).collect()
        return session.sql(parts[3])
    if "-seat-selectexpr" in key:
        return session.range(1).selectExpr(parts[1])
    if "-seat-fexpr" in key:
        return session.range(1).select(functions.expr(parts[1]).alias("a"))
    if "-seat-filter" in key:
        return session.range(100).filter(parts[1])
    if "-w-writeto" in key:
        return session.sql(parts[1]).writeTo(parts[3]).append()
    if "-w-insertinto" in key:
        return session.sql(parts[1]).write.insertInto(parts[3])
    if "-w-save" in key:
        return session.sql(parts[1]).write.saveAsTable(parts[3])
    if key.startswith("f4-r-filter-"):
        return session.table("t").filter(parts[3])
    if key == "f4-r-selectexpr-p2n":
        return session.table("t").selectExpr("id", parts[5])
    if key == "f4-r-fexpr-p0n":
        return session.table("t").select("id", functions.expr(parts[5]).alias("a"))
    if key in ("f6-r-df-join", "f6-r-df-filter"):
        left, right = session.table("t").alias("t"), session.table("s").alias("a")
        predicate = "a.x = t.a.x"
        if key == "f6-r-df-filter":
            return left.crossJoin(right).filter(predicate).select("t.id")
        return left.join(right, functions.expr(predicate)).select("t.id")
    return _group(session.table("u"), functions, key)


def _group(table: Any, functions: Any, key: str) -> Any:
    col, expr = functions.col, functions.expr
    count = functions.count("*").alias("y")
    if key == "f1-df-groupingsets":
        return table.groupingSets(
            [[expr("nvl(k, 0)")], [col("v")], [expr("coalesce(k, 0)")]], expr("nvl(k, 0)"), col("v")
        ).agg(count)
    if key == "f1-df-rollup":
        group = table.rollup(expr("nvl(k, 0)"), expr("coalesce(k, 0)"))
    elif key == "f1-df-cube":
        group = table.cube(expr("nvl(k, 0)"), expr("coalesce(k, 0)"))
    elif key == "f1-df-cube-add":
        group = table.cube(col("k") + 1, functions.lit(1) + col("k"))
    elif key == "f1-df-cube-diff":
        group = table.cube(col("k") % 2, col("k") + 1)
    elif key == "f1-df-rollup-plain":
        group = table.rollup("k", "v")
    elif key == "f2-df-rollup-alias":
        group = table.select(col("k").alias("a"), "k").rollup("k", "a")
    else:
        raise ValueError(f"Unknown DataFrame case {key}")
    return group.agg(count, functions.grouping_id().alias("x"))
