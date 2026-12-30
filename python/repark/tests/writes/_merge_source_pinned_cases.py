from __future__ import annotations

import collections
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import Any

MOR = (
    "'write.delete.mode'='merge-on-read', 'write.update.mode'='merge-on-read', "
    "'write.merge.mode'='merge-on-read'"
)
COW = (
    "'write.delete.mode'='copy-on-write', 'write.update.mode'='copy-on-write', "
    "'write.merge.mode'='copy-on-write'"
)
MODES = {"mor": MOR, "cow": COW}
NAMESPACE = "hc.pin"
LIVE = f"{NAMESPACE}.live"
BASE = f"{NAMESPACE}.base"
REPARK_VIEW = f"{NAMESPACE}.pv"
SPARK_VIEW = "spark_catalog.default.pv"
FIRST = set(range(0, 30))
SECOND = set(range(30, 60))
TARGET = set(range(0, 30000, 3))
UPSERT = (
    "WHEN MATCHED THEN UPDATE SET s = concat('upd-', u.s) "
    "WHEN NOT MATCHED THEN INSERT (id, k, s) VALUES (u.id, u.k, concat('new-', u.s))"
)
ROWS: dict[str, dict[str, str]] = {
    "plain-load": {"source": "plain", "thread": "load"},
    "plain-write": {"source": "plain", "thread": "write"},
    "frame-view-load": {"source": "frame-view", "thread": "load"},
    "frame-view-write": {"source": "frame-view", "thread": "write"},
    "filtered-frame-view-load": {"source": "filtered-frame-view", "thread": "load"},
    "merge-into-load": {"source": "merge-into", "thread": "load"},
    "merge-into-write": {"source": "merge-into", "thread": "write"},
    "persistent-view-write": {"source": "persistent-view", "thread": "replace-view"},
}
LIST_TAIL = (
    "WHEN MATCHED THEN UPDATE SET s = concat('upd-', u.s) "
    "WHEN NOT MATCHED THEN INSERT (id, k, s) VALUES (u.id, u.k, concat('new-', u.s))"
)
FORMS: dict[str, str] = {
    "merge-source-table": "MERGE INTO {t} t USING {src} AS u(id, k, s) ON t.id = u.id " + LIST_TAIL,
    "merge-source-table-without-as": "MERGE INTO {t} t USING {src} u(id, k, s) ON t.id = u.id "
    + LIST_TAIL,
    "merge-source-subquery": "MERGE INTO {t} t USING (SELECT k, id, s FROM {src}) AS u(id, k, s) "
    "ON t.id = u.id " + LIST_TAIL,
    "merge-source-too-few": "MERGE INTO {t} t USING {src} AS u(id, k) ON t.id = u.id " + LIST_TAIL,
    "merge-source-too-many": "MERGE INTO {t} t USING {src} AS u(id, k, s, extra) ON t.id = u.id "
    + LIST_TAIL,
    "merge-target": "MERGE INTO {t} AS x(id, k, s) USING (SELECT k AS id, id AS k, s FROM {src}) "
    "AS u ON x.id = u.id WHEN MATCHED THEN UPDATE SET s = concat('upd-', u.s) "
    "WHEN NOT MATCHED THEN INSERT (id, k, s) VALUES (u.id, u.k, concat('new-', u.s))",
    "update-target": "UPDATE {t} AS x(id, k, s) SET s = 'upd-old' WHERE x.id < 30",
    "delete-target": "DELETE FROM {t} AS x(id, k, s) WHERE x.id < 30",
    "control-renamed-in-select": "MERGE INTO {t} t USING (SELECT k AS id, id AS k, s FROM {src}) "
    "AS u ON t.id = u.id " + LIST_TAIL,
}
LISTED = f"{NAMESPACE}.listed"


def content(low: int) -> str:
    tag, k = ("a", 1) if low == 0 else ("b", 2)
    return (
        f"SELECT CAST(id AS INT), {k}, concat('{tag}', CAST(id AS STRING)) "
        f"FROM range({low}, {low + 30})"
    )


def first_line(error: Exception) -> str:
    return next((line for line in str(error).splitlines() if line.strip()), "")


def view_text(flip: int) -> str:
    where = "id >= 30 AND id < 60" if flip % 2 == 0 else "id < 30"
    return f"SELECT * FROM {BASE} WHERE {where}"


def seed(spark: Any, view: str) -> None:
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}")
    spark.sql(
        f"CREATE TABLE {LIVE} (id INT, k INT, s STRING) USING iceberg "
        "TBLPROPERTIES ('format-version'='2')"
    )
    spark.sql(f"INSERT INTO {LIVE} {content(0)}")
    spark.sql(
        f"CREATE TABLE {BASE} (id INT, k INT, s STRING) USING iceberg "
        "TBLPROPERTIES ('format-version'='2')"
    )
    spark.sql(f"INSERT INTO {BASE} {content(0)} UNION ALL {content(30)}")
    spark.sql(f"CREATE OR REPLACE VIEW {view} AS {view_text(1)}")
    spark.sql(
        f"CREATE TABLE {LISTED} (k INT, id INT, s STRING) USING iceberg "
        "TBLPROPERTIES ('format-version'='2')"
    )
    spark.sql(
        f"INSERT INTO {LISTED} SELECT CAST(n AS INT), CAST(1000000 + n AS INT), "
        "concat('x', CAST(n AS STRING)) FROM range(0, 30) AS r(n)"
    )


def source_of(spark: Any, source: str, view: str) -> str:
    if source == "frame-view":
        spark.table(LIVE).createOrReplaceTempView("pinned_frame")
        return "pinned_frame"
    if source == "filtered-frame-view":
        spark.table(LIVE).filter("id >= 0").createOrReplaceTempView("pinned_filtered")
        return "pinned_filtered"
    if source == "persistent-view":
        return view
    return LIVE


def create_target(spark: Any, table: str, mode: str) -> None:
    spark.sql(
        f"CREATE TABLE {table} (id INT, k INT, s STRING) USING iceberg "
        f"TBLPROPERTIES ('format-version'='2', {MODES[mode]})"
    )
    spark.sql(f"INSERT INTO {table} SELECT CAST(id AS INT), 0, 'old' FROM range(0, 30000, 3)")


def merge(spark: Any, functions: Any, source: str, name: str, table: str) -> None:
    if source != "merge-into":
        spark.sql(f"MERGE INTO {table} t USING {name} u ON t.id = u.id {UPSERT}")
        return
    short = table.split(".")[-1]
    (
        spark.table(LIVE)
        .alias("u")
        .mergeInto(table, functions.col(f"{short}.id") == functions.col("u.id"))
        .whenMatched()
        .update({"s": functions.concat(functions.lit("upd-"), functions.col("u.s"))})
        .whenNotMatched()
        .insert(
            {
                "id": functions.col("u.id"),
                "k": functions.col("u.k"),
                "s": functions.concat(functions.lit("new-"), functions.col("u.s")),
            }
        )
        .merge()
    )


def judge(spark: Any, table: str) -> dict[str, Any]:
    got = [(row[0], row[1]) for row in spark.sql(f"SELECT id, s FROM {table}").collect()]
    counts = collections.Counter(pair[0] for pair in got)
    updated = {pair[0] for pair in got if pair[1] is not None and pair[1].startswith("upd-")}
    inserted = {pair[0] for pair in got if pair[1] is not None and pair[1].startswith("new-")}
    both = updated | inserted
    side = "first" if both == FIRST else "second" if both == SECOND else "mixed"
    twice = sum(1 for count in counts.values() if count > 1)
    right = (
        twice == 0 and side != "mixed" and updated == both & TARGET and inserted == both - TARGET
    )
    return {
        "right": right,
        "side": side,
        "ids_twice": twice,
        "updated": len(updated),
        "inserted": len(inserted),
    }


def keep_working(spark: Any, kind: str, view: str, state: dict[str, Any]) -> None:
    flip = 0
    while not state["stop"].is_set():
        try:
            if kind == "write":
                spark.sql(f"INSERT OVERWRITE {LIVE} {content(30 if flip % 2 == 0 else 0)}")
            elif kind == "replace-view":
                spark.sql(f"CREATE OR REPLACE VIEW {view} AS {view_text(flip)}")
            else:
                spark.sql(f"SELECT count(*) FROM {LIVE}").collect()
            flip += 1
            state["done"] += 1
        except Exception as error:
            state["errors"] += 1
            state["first_error"] = state["first_error"] or " ".join(str(error).split())[:300]
            time.sleep(0.01)


def start_thread(spark: Any, kind: str, view: str) -> dict[str, Any]:
    state: dict[str, Any] = {
        "stop": threading.Event(),
        "done": 0,
        "errors": 0,
        "first_error": None,
    }
    state["thread"] = threading.Thread(
        target=keep_working, args=(spark, kind, view, state), daemon=True
    )
    state["thread"].start()
    return state


def stop_thread(state: dict[str, Any]) -> dict[str, Any]:
    state["stop"].set()
    state["thread"].join(timeout=120)
    return {
        "done": state["done"],
        "errors": state["errors"],
        "first_error": state["first_error"],
        "alive": state["thread"].is_alive(),
    }


def start_writer(python: str, warehouse: Path, stop: Path) -> subprocess.Popen[bytes]:
    process = subprocess.Popen(
        [python, "-I", str(Path(__file__).resolve()), str(warehouse), str(stop)],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    deadline = time.monotonic() + 120
    while not stop.with_suffix(".started").exists():
        if process.poll() is not None or time.monotonic() > deadline:
            raise RuntimeError(f"the writer process did not start: {process.poll()}")
        time.sleep(0.05)
    return process


def stop_writer(process: subprocess.Popen[bytes], stop: Path) -> int:
    stop.write_text("stop")
    process.wait(timeout=120)
    return int(stop.with_suffix(".flips").read_text())


def write_from_another_process(warehouse: Path, stop: Path) -> int:
    from repark.spark import SparkSession

    spark = (
        SparkSession.builder.config("datafusion.execution.target_partitions", "4")
        .config("spark.sql.catalog.hc", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.hc.type", "hadoop")
        .config("spark.sql.catalog.hc.warehouse", str(warehouse))
        .getOrCreate()
    )
    flips = 0
    stop.with_suffix(".started").write_text("started")
    while not stop.exists():
        spark.sql(f"INSERT OVERWRITE {LIVE} {content(30 if flips % 2 == 0 else 0)}")
        flips += 1
    stop.with_suffix(".flips").write_text(str(flips))
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(write_from_another_process(Path(sys.argv[1]), Path(sys.argv[2])))
