from __future__ import annotations

import re
from collections.abc import Callable
from typing import Any

CONDITION = re.compile(r"\[([A-Z][A-Z0-9_]+(?:\.[A-Z0-9_]+)*)\]")
WRITERS = ["create", "cor", "rep", "app", "owp", "owf", "mrg"]
LOUD = [
    ("tbl", "use"),
    ("sql", "shadow"),
    ("sqlv", "vrep"),
    ("tbl", "reorder"),
    ("bident", "ins_branch"),
    ("bopt", "ins_branch"),
    ("tident", "tag_move"),
    ("tstext", "ins_main"),
    ("usql", "udf"),
    ("csqlU", "case"),
]
CONTROLS = [
    ("tbl", "none", WRITERS),
    ("sql", "ins", WRITERS),
    ("dfil", "shadow", ["create", "app", "mrg"]),
    ("dlcp", "shadow", ["create", "app"]),
    ("tbl", "shadow", ["sat"]),
    ("sql", "use_undo", ["create", "app", "mrg"]),
    ("usql", "udf_same", ["create", "app"]),
    ("sqlv", "vsame", ["create", "app"]),
    ("sqlv", "add", ["create", "mrg"]),
    ("tbl", "add", ["mrg"]),
    ("vtext", "ins_main", ["create", "app"]),
]
KEYS = [src + "|" + change + "|" + writer for src, change in LOUD for writer in WRITERS] + [
    src + "|" + change + "|" + writer for src, change, writers in CONTROLS for writer in writers
]


def condition(error: BaseException) -> str:
    text = " ".join(str(error).split())
    found = CONDITION.search(text)
    return "ERROR " + (found.group(1) if found else text[:120])


class Cells1b:
    def __init__(self, session: Any, functions: Any) -> None:
        self.s = session
        self.f = functions
        self.counter = 0
        self.views: list[str] = []
        self.sid = ""
        self.ansi = str(session.conf.get("spark.sql.ansi.enabled")).lower()

    def run_sql(self, statement: str) -> None:
        self.s.sql(statement).collect()

    def fresh(self, prefix: str) -> str:
        self.counter += 1
        return prefix + str(self.counter)

    def make(self) -> str:
        name = "lc.db." + self.fresh("b")
        self.run_sql("CREATE TABLE " + name + " (n INT, c STRING) USING iceberg")
        self.run_sql("INSERT INTO " + name + " VALUES (1, 'a'), (2, 'b')")
        return name

    def shape(self, name: str) -> list[Any]:
        frame = self.s.table(name)
        fields = [
            [f.name, f.dataType.simpleString(), bool(f.nullable)] for f in frame.schema.fields
        ]
        text = frame.selectExpr(
            *["CAST(`" + f[0] + "` AS STRING) AS `" + f[0] + "`" for f in fields]
        )
        return [fields, sorted(repr(tuple(row)) for row in text.collect())]

    def target(self, t: str, writer: str, columns: str) -> str:
        pre = t + "_p"
        wide = "," in columns
        if writer == "owp":
            part = "c" if wide else "n"
            self.run_sql(
                "CREATE TABLE "
                + pre
                + " ("
                + columns
                + ") USING iceberg PARTITIONED BY ("
                + part
                + ")"
            )
        else:
            self.run_sql("CREATE TABLE " + pre + " (" + columns + ") USING iceberg")
        self.run_sql("INSERT INTO " + pre + " VALUES " + ("(100, 'q')" if wide else "(100)"))
        return pre

    def write(self, writer: str, frame: Any, t: str, pre: str) -> list[Any]:
        first = frame.columns[0]
        if writer == "create":
            frame.writeTo(t + "_c").create()
            return self.shape(t + "_c")
        if writer == "sat":
            frame.write.saveAsTable(t + "_s")
            return self.shape(t + "_s")
        if writer == "cor":
            frame.writeTo(pre).createOrReplace()
        elif writer == "rep":
            frame.writeTo(pre).replace()
        elif writer == "app":
            frame.writeTo(pre).append()
        elif writer == "owp":
            frame.writeTo(pre).overwritePartitions()
        elif writer == "owf":
            frame.writeTo(pre).overwrite(self.f.col(first) > 50)
        else:
            frame.mergeInto(pre, self.f.lit(False)).whenNotMatched().insertAll().merge()
        return self.shape(pre)

    def hold(self, src: str, t: str, fname: str) -> Any:
        short = t.rsplit(".", 1)[1]
        sources: dict[str, Callable[[], Any]] = {
            "tbl": lambda: self.s.table(short),
            "sql": lambda: self.s.sql("SELECT * FROM " + short),
            "sqlv": lambda: self.s.sql("SELECT * FROM " + short + "_v"),
            "dfil": lambda: self.s.table(short).filter("n > 0"),
            "dlcp": lambda: self.s.table(short).localCheckpoint(),
            "bident": lambda: self.s.table(t + ".branch_b"),
            "bopt": lambda: self.s.read.option("branch", "b").table(t),
            "tident": lambda: self.s.table(t + ".tag_g"),
            "tstext": lambda: self.s.sql(
                "SELECT * FROM " + t + " TIMESTAMP AS OF '2999-01-01 00:00:00'"
            ),
            "vtext": lambda: self.s.sql("SELECT * FROM " + t + " VERSION AS OF " + self.sid),
            "usql": lambda: self.s.sql("SELECT " + fname + "(n) AS n FROM " + short),
            "csqlU": lambda: self.s.sql("SELECT N, C FROM " + short),
        }
        return sources[src]()

    def change(self, change: str, t: str, fname: str) -> None:
        short = t.rsplit(".", 1)[1]
        if change == "use":
            self.run_sql("CREATE TABLE lc.db2." + short + " (n INT, c STRING) USING iceberg")
            self.run_sql("INSERT INTO lc.db2." + short + " VALUES (7, 'o')")
            self.run_sql("USE lc.db2")
        elif change == "use_undo":
            self.change("use", t, fname)
            self.run_sql("USE lc.db")
        elif change == "shadow":
            self.views.append(short)
            self.s.createDataFrame([(4, "v")], "n INT, c STRING").createOrReplaceTempView(short)
        elif change == "vrep":
            self.s.createDataFrame([(4, "v")], "n INT, c STRING").createOrReplaceTempView(
                short + "_v"
            )
        elif change == "vsame":
            self.run_sql(
                "CREATE OR REPLACE TEMPORARY VIEW " + short + "_v AS SELECT * FROM " + short
            )
        elif change == "reorder":
            self.run_sql("ALTER TABLE " + t + " ALTER COLUMN c FIRST")
            self.run_sql("INSERT INTO " + t + " VALUES ('z', 9)")
        elif change == "add":
            self.run_sql("ALTER TABLE " + t + " ADD COLUMN d INT")
            self.run_sql("INSERT INTO " + t + " VALUES (9, 'z', 5)")
        elif change in ("ins", "ins_main"):
            self.run_sql("INSERT INTO " + t + " VALUES (9, 'z')")
        elif change == "ins_branch":
            self.run_sql("INSERT INTO " + t + ".branch_b VALUES (9, 'z')")
        elif change == "tag_move":
            self.run_sql("INSERT INTO " + t + " VALUES (9, 'z')")
            self.run_sql("ALTER TABLE " + t + " CREATE OR REPLACE TAG g")
        elif change == "udf":
            self.s.udf.register(fname, lambda x: None if x is None else x + 100, "int")
        elif change == "udf_same":
            self.s.udf.register(fname, lambda x: None if x is None else x + 1, "int")
        elif change == "case":
            self.s.conf.set("spark.sql.caseSensitive", "true")

    def cell(self, src: str, change: str, writer: str) -> list[Any]:
        t = self.make()
        short = t.rsplit(".", 1)[1]
        self.sid = str(self.s.sql("SELECT snapshot_id FROM " + t + ".snapshots").collect()[0][0])
        self.run_sql("ALTER TABLE " + t + " CREATE BRANCH b")
        self.run_sql("ALTER TABLE " + t + " CREATE TAG g")
        if src.startswith("sqlv"):
            self.views.append(short + "_v")
            self.run_sql("CREATE TEMPORARY VIEW " + short + "_v AS SELECT * FROM " + short)
        fname = self.fresh("f")
        self.s.udf.register(fname, lambda x: None if x is None else x + 1, "int")
        columns = "n INT" if src == "usql" else "n INT, c STRING"
        pre = self.target(t, writer, columns) if writer not in ("create", "sat") else ""
        frame = self.hold(src, t, fname)
        self.change(change, t, fname)
        try:
            return self.write(writer, frame, t, pre)
        finally:
            self.reset()

    def reset(self) -> None:
        self.s.conf.set("spark.sql.caseSensitive", "false")
        self.s.conf.set("spark.sql.ansi.enabled", self.ansi)
        self.run_sql("USE lc.db")
        for name in self.views:
            self.s.catalog.dropTempView(name)
        self.views.clear()

    def run(self) -> dict[str, Any]:
        self.run_sql("CREATE NAMESPACE IF NOT EXISTS lc.db")
        self.run_sql("CREATE NAMESPACE IF NOT EXISTS lc.db2")
        self.run_sql("USE lc.db")
        found: dict[str, Any] = {}
        for key in KEYS:
            src, change, writer = key.split("|")
            try:
                found[key] = self.cell(src, change, writer)
            except Exception as error:
                found[key] = condition(error)
        return found
