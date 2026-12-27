from __future__ import annotations

import collections
from typing import Any

MOR = (
    "'write.delete.mode'='merge-on-read', 'write.update.mode'='merge-on-read', "
    "'write.merge.mode'='merge-on-read'"
)
COW = (
    "'write.delete.mode'='copy-on-write', 'write.update.mode'='copy-on-write', "
    "'write.merge.mode'='copy-on-write'"
)
UPSERT = (
    "WHEN MATCHED THEN UPDATE SET s = concat('upd-', u.s) "
    "WHEN NOT MATCHED THEN INSERT (id, k, s) VALUES (u.id, u.k, concat('new-', u.s))"
)
CLOCK_ASSIGNMENTS = (
    "WHEN MATCHED THEN UPDATE SET s = concat('upd-', CAST(current_timestamp() AS STRING)) "
    "WHEN NOT MATCHED THEN INSERT (id, k, s) "
    "VALUES (u.id, u.k, concat('new-', CAST(current_timestamp() AS STRING)))"
)


def _nan_files() -> list[tuple[str, str]]:
    files: dict[int, list[str]] = {part: [] for part in range(16)}
    for group in range(1200):
        files[group % 16].append(f"({group}, 1.0)")
        if group < 100 or group >= 1100:
            files[(group + 5) % 16].append(f"({group}, CAST('NaN' AS DOUBLE))")
            files[(group + 11) % 16].append(f"({group}, 0.0)")
    return [("sql", "INSERT INTO hc.db.nan VALUES " + ", ".join(rows)) for rows in files.values()]


CASES: dict[str, dict[str, Any]] = {
    "limit-upsert": {
        "seed": "id % 3 = 0",
        "sql": "MERGE INTO {t} t USING (SELECT * FROM {src} LIMIT 15) u ON t.id = u.id " + UPSERT,
        "source_rows": 15,
    },
    "limit-update-only": {
        "seed": "true",
        "sql": "MERGE INTO {t} t USING (SELECT * FROM {src} LIMIT 15) u ON t.id = u.id "
        "WHEN MATCHED THEN UPDATE SET s = concat('upd-', u.s)",
        "updated": 15,
    },
    "limit-delete-only": {
        "seed": "true",
        "sql": "MERGE INTO {t} t USING (SELECT * FROM {src} LIMIT 15) u ON t.id = u.id "
        "WHEN MATCHED THEN DELETE",
        "deleted": 15,
    },
    "ties-limit-upsert": {
        "seed": "id % 3 = 0",
        "sql": "MERGE INTO {t} t USING (SELECT * FROM {src} ORDER BY k LIMIT 15) u "
        "ON t.id = u.id " + UPSERT,
        "source_rows": 15,
        "repeat": 10,
    },
    "order-dependent-aggregate": {
        "seed": "id % 3 = 0",
        "sql": "MERGE INTO {t} t USING (SELECT element_at(collect_list(id), 1) AS id, k, "
        "'x' AS s FROM {src} GROUP BY k) u ON t.id = u.id " + UPSERT,
        "source_rows": 7,
    },
    "clock-in-assignments": {
        "seed": "id % 3 = 0",
        "sql": "MERGE INTO {t} t USING (SELECT * FROM {src} WHERE id BETWEEN 2200 AND 2214) u "
        "ON t.id = u.id " + CLOCK_ASSIGNMENTS,
        "source_rows": 15,
        "one_clock": True,
    },
    "clock-in-source": {
        "seed": "id % 3 = 0",
        "sql": "MERGE INTO {t} t USING (SELECT id, k, CAST(current_timestamp() AS STRING) AS s "
        "FROM {src} WHERE id < 30) u ON t.id = u.id " + UPSERT,
        "source_rows": 30,
        "one_clock": True,
    },
    "control-key-range": {
        "seed": "id % 3 = 0",
        "sql": "MERGE INTO {t} t USING (SELECT * FROM {src} WHERE id BETWEEN 2200 AND 2214) u "
        "ON t.id = u.id " + UPSERT,
        "source_rows": 15,
    },
    "sql-view-over-a-replaced-sql-view": {
        "seed": "id % 3 = 0",
        "setup": [
            ("sql", "CREATE OR REPLACE TEMP VIEW r_in AS SELECT * FROM {src}"),
            ("sql", "CREATE OR REPLACE TEMP VIEW r_out AS SELECT * FROM r_in"),
            ("sql", "CREATE OR REPLACE TEMP VIEW r_in AS SELECT * FROM {src} LIMIT 15"),
        ],
        "sql": "MERGE INTO {t} t USING r_out u ON t.id = u.id " + UPSERT,
    },
    "sql-view-over-a-replaced-sql-view-aggregate": {
        "seed": "id % 3 = 0",
        "setup": [
            ("sql", "CREATE OR REPLACE TEMP VIEW ra_in AS SELECT * FROM {src}"),
            ("sql", "CREATE OR REPLACE TEMP VIEW ra_out AS SELECT * FROM ra_in"),
            (
                "sql",
                "CREATE OR REPLACE TEMP VIEW ra_in AS "
                "SELECT element_at(collect_list(id), 1) AS id, k, 'x' AS s FROM {src} GROUP BY k",
            ),
        ],
        "sql": "MERGE INTO {t} t USING ra_out u ON t.id = u.id " + UPSERT,
        "source_rows": 7,
    },
    "sql-view-over-a-replaced-frame-view": {
        "seed": "id % 3 = 0",
        "setup": [
            ("view", "rf_in", "SELECT * FROM {src}"),
            ("sql", "CREATE OR REPLACE TEMP VIEW rf_out AS SELECT * FROM rf_in"),
            ("view", "rf_in", "SELECT * FROM {src} LIMIT 15"),
        ],
        "sql": "MERGE INTO {t} t USING rf_out u ON t.id = u.id " + UPSERT,
    },
    "sql-view-over-a-replaced-frame-view-aggregate": {
        "seed": "id % 3 = 0",
        "setup": [
            ("view", "rfa_in", "SELECT * FROM {src}"),
            ("sql", "CREATE OR REPLACE TEMP VIEW rfa_out AS SELECT * FROM rfa_in"),
            (
                "view",
                "rfa_in",
                "SELECT element_at(collect_list(id), 1) AS id, k, 'x' AS s FROM {src} GROUP BY k",
            ),
        ],
        "sql": "MERGE INTO {t} t USING rfa_out u ON t.id = u.id " + UPSERT,
        "source_rows": 7,
    },
    "control-sql-view-over-a-kept-sql-view": {
        "seed": "id % 3 = 0",
        "setup": [
            (
                "sql",
                "CREATE OR REPLACE TEMP VIEW k_in AS SELECT * FROM {src} "
                "WHERE id BETWEEN 2200 AND 2214",
            ),
            ("sql", "CREATE OR REPLACE TEMP VIEW k_out AS SELECT * FROM k_in"),
        ],
        "sql": "MERGE INTO {t} t USING k_out u ON t.id = u.id " + UPSERT,
        "source_rows": 15,
    },
    "control-frame-view": {
        "seed": "id % 3 = 0",
        "setup": [("view", "kf", "SELECT * FROM {src} WHERE id BETWEEN 2200 AND 2214")],
        "sql": "MERGE INTO {t} t USING kf u ON t.id = u.id " + UPSERT,
        "source_rows": 15,
    },
    "nan-max-group": {
        "seed": "id % 3 = 0",
        "setup": [
            (
                "sql",
                "CREATE TABLE hc.db.nan (g INT, f DOUBLE) USING iceberg "
                "TBLPROPERTIES ('format-version'='2')",
            ),
            *_nan_files(),
        ],
        "sql": "MERGE INTO {t} t USING (SELECT g AS id, 0 AS k, 'x' AS s FROM hc.db.nan "
        "GROUP BY g HAVING max(f) > 0.5) u ON t.id = u.id " + UPSERT,
        "repeat": 3,
    },
}


def prepare(spark: Any, case: dict[str, Any], source: str) -> None:
    for step in case.get("setup", []):
        if step[0] == "view":
            spark.sql(step[2].format(src=source)).createOrReplaceTempView(step[1])
        else:
            spark.sql(step[1].format(src=source))


def judge(spark: Any, table: str, case: dict[str, Any], before: int) -> dict[str, Any]:
    frame = spark.sql(f"SELECT id, s FROM {table}")
    if hasattr(frame, "to_arrow"):
        arrow = frame.to_arrow()
        got = list(zip(arrow.column("id").to_pylist(), arrow.column("s").to_pylist(), strict=True))
    else:
        got = [(row[0], row[1]) for row in frame.collect()]
    counts = collections.Counter(pair[0] for pair in got)
    updated = [pair[0] for pair in got if pair[1].startswith("upd-")]
    inserted = [pair[0] for pair in got if pair[1].startswith("new-")]
    clocks = {pair[1].split("-", 1)[1] for pair in got if pair[1].startswith(("upd-", "new-"))}
    verdict = {
        "ids_twice": sum(1 for count in counts.values() if count > 1),
        "inserted_on_a_target_id": sum(
            1 for value in inserted if case["seed"] == "true" or value % 3 == 0
        ),
        "updated": len(updated),
        "inserted": len(inserted),
        "deleted": before - len(got) + len(inserted),
    }
    if case.get("one_clock"):
        verdict["distinct_clock_values"] = len(clocks)
    right = verdict["ids_twice"] == 0 and verdict["inserted_on_a_target_id"] == 0
    if "source_rows" in case:
        right = right and verdict["updated"] + verdict["inserted"] == case["source_rows"]
    if "updated" in case:
        right = right and verdict["updated"] == case["updated"]
    if "deleted" in case:
        right = right and verdict["deleted"] == case["deleted"]
    if case.get("one_clock"):
        right = right and verdict["distinct_clock_values"] == 1
    verdict["right"] = right
    return verdict
