from __future__ import annotations

from typing import Any

from _ice_held_frame_snapshot_1b_cells import Cells1b, condition

LOUD_D1 = [
    "cache|tbl|use|create",
    "cache|tbl|use|app",
    "cache|tbl|use|mrg",
    "persist|sql|shadow|create",
    "lazy|tbl|shadow|create",
    "ctab|tbl|use|create",
    "cache|tbl|add|create",
    "cache|sql|reorder_only|create",
    "cache|bident|ins_branch|create",
    "none|usql|use|create",
    "none|usql|shadow|create",
    "none|usql|use|mrg",
    "none|lsql|use|create",
    "none|lsqlu|shadow|create",
    "none|wsql|use|create",
    "none|cdfv|vother|app",
]
CONTROLS_D1 = [
    "cache|tbl|none|app",
    "cache|tbl|ins|create",
    "cache|tbl|reorder_only|create",
    "cache|tbl|add_only|create",
    "cache|tident|tag_move|create",
    "cache|sql|widen_only|app",
    "ctab|sql|reorder_only|create",
    "none|usql|none|create",
    "none|lsql|none|create",
    "none|cdfv|vsame|app",
]
SPARK_SERVES_ITS_CACHE_D1 = [
    "cache|tbl|reorder_only|create",
    "cache|tbl|add_only|create",
    "cache|tident|tag_move|create",
    "cache|sql|widen_only|app",
    "ctab|sql|reorder_only|create",
]
ALTER = {
    "add_only": "ADD COLUMN d INT",
    "reorder_only": "ALTER COLUMN c FIRST",
    "widen_only": "ALTER COLUMN n TYPE BIGINT",
}


class CellsD1(Cells1b):
    def rows(self, data: list[tuple[int, str]], view: str) -> None:
        self.s.createDataFrame(data, "n INT, c STRING").createOrReplaceTempView(view)

    def text(self, src: str, short: str, fname: str) -> str | None:
        texts = {
            "usql": "SELECT n, " + fname + "(n) AS d FROM " + short,
            "lsql": "SELECT * FROM " + short + " WHERE c <> 'DELETE'",
            "lsqlu": "SELECT n, c, 'UPDATE' AS op FROM " + short,
            "wsql": "WITH x AS (SELECT * FROM " + short + ") SELECT * FROM x",
            "cdfv": "SELECT * FROM " + short + "_dv",
        }
        return texts.get(src)

    def hold_d1(self, mode: str, src: str, t: str, fname: str) -> Any:
        short = t.rsplit(".", 1)[1]
        if mode == "ctab":
            self.run_sql("CACHE TABLE " + t)
        text = self.text(src, short, fname)
        frame = self.hold(src, t, fname) if text is None else self.s.sql(text)
        if mode in ("cache", "lazy"):
            frame.cache()
        elif mode == "persist":
            frame.persist()
        if mode in ("cache", "persist"):
            frame.count()
        return frame

    def change_d1(self, change: str, t: str, fname: str) -> None:
        short = t.rsplit(".", 1)[1]
        if change in ALTER:
            self.run_sql("ALTER TABLE " + t + " " + ALTER[change])
        elif change in ("vsame", "vother"):
            self.rows([(1, "a"), (2, "b")] if change == "vsame" else [(5, "e")], short + "_dv")
        elif change != "none":
            self.change(change, t, fname)

    def cell_d1(self, mode: str, src: str, change: str, writer: str) -> list[Any]:
        t = self.make()
        short = t.rsplit(".", 1)[1]
        self.run_sql("ALTER TABLE " + t + " CREATE BRANCH b")
        self.run_sql("ALTER TABLE " + t + " CREATE TAG g")
        if src == "cdfv":
            self.views.append(short + "_dv")
            self.rows([(1, "a"), (2, "b")], short + "_dv")
        fname = self.fresh("f")
        self.s.udf.register(fname, lambda x: None if x is None else x * 2, "int")
        pre = ""
        if writer != "create":
            pre = t + "_p"
            columns, seed = (
                ("n INT, d INT", "(100, 200)")
                if src == "usql"
                else ("n INT, c STRING", "(100, 'q')")
            )
            self.run_sql("CREATE TABLE " + pre + " (" + columns + ") USING iceberg")
            self.run_sql("INSERT INTO " + pre + " VALUES " + seed)
        frame = self.hold_d1(mode, src, t, fname)
        try:
            self.change_d1(change, t, fname)
            return self.write(writer, frame, t, pre)
        finally:
            frame.unpersist()
            if mode == "ctab":
                self.run_sql("UNCACHE TABLE IF EXISTS " + t)
            self.reset()

    def run(self) -> dict[str, Any]:
        self.run_sql("CREATE NAMESPACE IF NOT EXISTS lc.db")
        self.run_sql("CREATE NAMESPACE IF NOT EXISTS lc.db2")
        self.run_sql("USE lc.db")
        found: dict[str, Any] = {}
        for key in LOUD_D1 + CONTROLS_D1:
            mode, src, change, writer = key.split("|")
            try:
                found[key] = self.cell_d1(mode, src, change, writer)
            except Exception as error:
                found[key] = condition(error)
        return found
