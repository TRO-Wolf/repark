from __future__ import annotations

import gc
import re
import threading
from collections.abc import Callable
from typing import Any

SCHEMA = "id INT, src STRING"
SEED = {
    "view": (1, "view"),
    "other": (2, "other"),
    "first": (1, "first"),
    "second": (2, "second"),
    "table": (1, "table"),
    "global": (1, "global"),
    "cached": (1, "cached"),
    "dropme": (1, "dropme"),
}
KINDS = (
    "temp-view",
    "global-temp-view",
    "parquet-table",
    "iceberg-table",
    "nothing",
    "cached-view",
    "dropped-view",
    "other-frame-alias",
)
STAGES = ("alias", "collected")
SESSIONS = {"iceberg-table": "second-catalog"}
OBSERVED = ("select", "table", "listed", "exists", "frame", "insert", "drop")
TWO_FRAME_RUNS = 20
CLASS = re.compile(r"\[([A-Z][A-Z0-9_]+(?:\.[A-Z0-9_]+)*)\]")


def answer(build: Callable[[], Any]) -> dict[str, Any]:
    try:
        got = build()
    except Exception as error:
        text = " ".join(str(error).split())
        found = CLASS.search(text)
        return {"refused": found.group(1) if found else None, "text": text[:160]}
    if isinstance(got, list):
        return {"rows": sorted(([*row] for row in got), key=repr)}
    if isinstance(got, tuple):
        return {"value": [*got]}
    return {"value": got}


def ran(spark: Any, statement: str) -> str:
    spark.sql(statement).collect()
    return "done"


def view(spark: Any, seed: str, name: str) -> None:
    spark.createDataFrame([SEED[seed]], SCHEMA).createOrReplaceTempView(name)


def listed(spark: Any) -> tuple[str, ...]:
    return tuple(sorted(table.name for table in spark.catalog.listTables()))


def card_probe(spark: Any, functions: Any) -> dict[str, Any]:
    view(spark, "view", "y")
    view(spark, "other", "u")
    seen: dict[str, Any] = {"before": answer(lambda: spark.sql("SELECT * FROM y").collect())}
    aliased = spark.table("u").alias("y")
    seen["after alias only"] = answer(lambda: spark.sql("SELECT * FROM y").collect())
    aliased.collect()
    seen["after alias collect"] = answer(lambda: spark.sql("SELECT * FROM y").collect())
    spark.table("u").alias("x").join(
        spark.table("u").alias("y"), functions.col("x.id") == functions.col("y.id")
    ).collect()
    seen["after alias join"] = answer(lambda: spark.sql("SELECT * FROM y").collect())
    seen["table y"] = answer(lambda: spark.table("y").collect())
    seen["listed"] = answer(lambda: listed(spark))
    return seen


def frame_forms(frame: Any, other: Any, functions: Any) -> dict[str, Callable[[], Any]]:
    return {
        "string": lambda: frame.select("y.src").collect(),
        "col": lambda: frame.select(functions.col("y.src")).collect(),
        "item": lambda: frame.select(frame["y.src"]).collect(),
        "star": lambda: frame.select("y.*").collect(),
        "select-expr": lambda: frame.selectExpr("y.src").collect(),
        "expr": lambda: frame.select(functions.expr("y.src")).collect(),
        "filter": lambda: frame.filter("y.id > 0").select("src").collect(),
        "join": lambda: (
            frame.join(other.alias("z"), functions.expr("y.id <> z.id"))
            .select("y.src", "z.src")
            .collect()
        ),
        "subquery": lambda: frame.selectExpr("(SELECT max(src) FROM y) AS m").collect(),
    }


def controls(spark: Any, other: Any) -> dict[str, Any]:
    return {
        "control sql": answer(lambda: spark.sql("SELECT * FROM y").collect()),
        "control subquery": answer(
            lambda: other.selectExpr("(SELECT max(src) FROM y) AS m").collect()
        ),
    }


def two_frames_one_thread(spark: Any, functions: Any) -> dict[str, Any]:
    view(spark, "first", "p")
    view(spark, "second", "q")
    other = spark.table("p")
    seen = controls(spark, other)
    for run in range(TWO_FRAME_RUNS):
        first = spark.table("p").alias("y")
        second = spark.table("q").alias("y")
        order = (("first", first), ("second", second))
        for label, frame in order if run % 2 == 0 else order[::-1]:
            for form, build in frame_forms(frame, other, functions).items():
                got = answer(build)
                key = f"{label}|{form}"
                if seen.setdefault(key, got) != got:
                    seen[key] = {"unstable": [seen[key], got]}
    seen["sql"] = answer(lambda: spark.sql("SELECT * FROM y").collect())
    seen["listed"] = answer(lambda: listed(spark))
    return seen


def two_frames_two_threads(spark: Any, functions: Any) -> dict[str, Any]:
    view(spark, "first", "p")
    view(spark, "second", "q")
    other = spark.table("p")
    held = controls(spark, other)
    made = threading.Barrier(2)
    used = threading.Barrier(2)
    seen: dict[str, dict[str, Any]] = {"first": {}, "second": {}}
    failures: list[BaseException] = []

    def side(label: str, source: str) -> None:
        try:
            for _ in range(TWO_FRAME_RUNS):
                frame = spark.table(source).alias("y")
                made.wait(timeout=60)
                for form, build in frame_forms(frame, other, functions).items():
                    got = answer(build)
                    if seen[label].setdefault(form, got) != got:
                        seen[label][form] = {"unstable": [seen[label][form], got]}
                used.wait(timeout=60)
        except BaseException as error:
            failures.append(error)
            made.abort()
            used.abort()

    threads = [
        threading.Thread(target=side, args=("first", "p")),
        threading.Thread(target=side, args=("second", "q")),
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=600)
    flat = held
    flat.update(
        {f"{label}|{form}": got for label, forms in seen.items() for form, got in forms.items()}
    )
    flat["failures"] = {"value": [type(error).__name__ for error in failures]}
    flat["sql"] = answer(lambda: spark.sql("SELECT * FROM y").collect())
    return flat


def setup(spark: Any, kind: str, name: str) -> None:
    if kind == "temp-view":
        view(spark, "view", name)
    elif kind == "global-temp-view":
        answer(lambda: spark.createDataFrame([SEED["global"]], SCHEMA).createGlobalTempView(name))
    elif kind == "parquet-table":
        spark.sql(f"CREATE TABLE {name} (id INT, src STRING) USING parquet").collect()
        spark.sql(f"INSERT INTO {name} VALUES (1, 'table')").collect()
    elif kind == "iceberg-table":
        spark.sql("CREATE NAMESPACE IF NOT EXISTS hc.db").collect()
        spark.sql("USE hc.db").collect()
        spark.sql(f"CREATE TABLE {name} (id INT, src STRING) USING iceberg").collect()
        spark.sql(f"INSERT INTO {name} VALUES (1, 'table')").collect()
    elif kind in ("cached-view", "dropped-view"):
        view(spark, "cached" if kind == "cached-view" else "dropme", name)
        if kind == "cached-view":
            spark.catalog.cacheTable(name)


def name_beside_alias(
    spark: Any, functions: Any, kind: str, stage: str, aliased: bool
) -> dict[str, Any]:
    name = "y"
    view(spark, "other", "u")
    view(spark, "second", "w")
    setup(spark, kind, name)

    def make(source: str) -> Any:
        frame = spark.table(source)
        return frame.alias(name) if aliased else frame

    held = make("w") if kind == "other-frame-alias" else None
    frame = make("u")
    seen: dict[str, Any] = {}
    if kind == "dropped-view":
        seen["before drop"] = answer(lambda: spark.sql(f"SELECT * FROM {name}").collect())
    kept = frame.select("src") if not aliased else frame.select(functions.col(f"{name}.src"))
    if stage == "collected":
        frame.collect()
        del frame
        gc.collect()
    if kind == "dropped-view":
        seen["user drop"] = answer(lambda: spark.catalog.dropTempView(name))
    seen["select"] = answer(lambda: spark.sql(f"SELECT * FROM {name}").collect())
    seen["table"] = answer(lambda: spark.table(name).collect())
    seen["listed"] = answer(lambda: tuple(table for table in listed(spark) if table == name))
    seen["exists"] = answer(lambda: spark.catalog.tableExists(name))
    seen["frame"] = answer(kept.collect)
    if held is not None:
        seen["held frame"] = answer(
            lambda: (held.select(functions.col(f"{name}.src")) if aliased else held).collect()
        )
    seen["insert"] = answer(lambda: ran(spark, f"INSERT INTO {name} VALUES (9, 'inserted')"))
    seen["after insert"] = answer(lambda: spark.sql(f"SELECT * FROM {name}").collect())
    seen["drop"] = answer(lambda: ran(spark, f"DROP VIEW {name}"))
    seen["after drop"] = answer(lambda: spark.sql(f"SELECT * FROM {name}").collect())
    return seen


def cleanup(spark: Any) -> None:
    for statement in (
        "DROP VIEW IF EXISTS y",
        "DROP VIEW IF EXISTS u",
        "DROP VIEW IF EXISTS w",
        "DROP TABLE IF EXISTS y",
        "USE spark_catalog.default",
        "DROP TABLE IF EXISTS hc.db.y",
        "DROP VIEW IF EXISTS y",
    ):
        answer(lambda statement=statement: spark.sql(statement).collect())
    answer(spark.catalog.clearCache)
    answer(lambda: spark.catalog.dropGlobalTempView("y"))
