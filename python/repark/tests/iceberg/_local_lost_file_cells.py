from __future__ import annotations

from pathlib import Path
from typing import Any

LOSE = "remove the data file of p = 1"
READ = "SELECT id, p FROM {T} WHERE p >= 2"
WRITES: dict[str, tuple[str, tuple[str, ...]]] = {
    "deleted": (
        "",
        (
            "INSERT INTO {T} VALUES (1, 1), (2, 2), (3, 3)",
            LOSE,
            "DELETE FROM {T} WHERE p = 3",
            READ,
            "INSERT INTO {T} VALUES (4, 2)",
            READ,
            "DELETE FROM {T} WHERE p = 1",
            "SELECT id, p FROM {T}",
        ),
    ),
    "merged": (
        "'commit.manifest.min-count-to-merge'='2'",
        (
            "INSERT INTO {T} VALUES (1, 1)",
            LOSE,
            "INSERT INTO {T} VALUES (2, 2)",
            "INSERT INTO {T} VALUES (3, 3)",
            "SELECT count(*) FROM {T}.manifests",
            READ,
        ),
    ),
    "manifests": (
        "",
        (
            "INSERT INTO {T} VALUES (1, 1), (2, 2)",
            "INSERT INTO {T} VALUES (3, 3)",
            LOSE,
            "CALL {C}.system.rewrite_manifests('{N}')",
            "SELECT count(*) FROM {T}.manifests",
            READ,
        ),
    ),
    "updated": (
        "",
        (
            "INSERT INTO {T} VALUES (1, 1), (2, 2), (3, 3)",
            LOSE,
            "UPDATE {T} SET id = id + 10 WHERE p = 2",
            READ,
        ),
    ),
    "row_deleted": (
        "",
        (
            "INSERT INTO {T} VALUES (1, 1), (2, 2), (4, 2), (3, 3)",
            LOSE,
            "DELETE FROM {T} WHERE p = 2 AND id = 2",
            READ,
        ),
    ),
    "merged_into": (
        "",
        (
            "INSERT INTO {T} VALUES (1, 1), (2, 2), (3, 3)",
            LOSE,
            "MERGE INTO {T} t USING (SELECT CAST(2 AS BIGINT) AS id, 2 AS p) s "
            "ON t.p = 2 AND t.id = s.id WHEN MATCHED THEN UPDATE SET t.id = 20",
            READ,
        ),
    ),
    "compacted": (
        "",
        (
            "INSERT INTO {T} VALUES (1, 1), (2, 2)",
            "INSERT INTO {T} VALUES (4, 2), (3, 3)",
            LOSE,
            "CALL {C}.system.rewrite_data_files(table => '{N}', where => 'p = 2', "
            "options => map('min-input-files', '2'))",
            "SELECT count(*) FROM {T}.files WHERE partition.p = 2",
            READ,
        ),
    ),
    "expired": (
        "",
        (
            "INSERT INTO {T} VALUES (1, 1), (2, 2)",
            "INSERT INTO {T} VALUES (3, 3)",
            LOSE,
            "CALL {C}.system.expire_snapshots(table => '{N}', "
            "older_than => TIMESTAMP '2999-01-01 00:00:00', retain_last => 1)",
            "SELECT count(*) FROM {T}.snapshots",
            READ,
        ),
    ),
    "overwritten": (
        "",
        (
            "INSERT INTO {T} VALUES (1, 1), (2, 2)",
            LOSE,
            "INSERT OVERWRITE {T} SELECT id, p FROM {T} WHERE p = 2",
            "SELECT id, p FROM {T}",
        ),
    ),
}


ROW_LEVEL_GAP = ("updated", "row_deleted")


def cell_names() -> list[str]:
    return [
        f"{table} {index}: {step}"
        for table, (_, steps) in WRITES.items()
        for index, step in enumerate(steps)
    ]


def _lose(session: Any, table: str) -> str:
    rows = session.sql(f"SELECT file_path FROM {table}.files WHERE partition.p = 1").collect()
    for row in rows:
        Path(row[0].removeprefix("file://").removeprefix("file:")).unlink()
    return f"removed {len(rows)}"


def run(session: Any, catalog: str, space: str) -> dict[str, str]:
    session.sql(f"CREATE NAMESPACE {catalog}.{space}")
    answers: dict[str, str] = {}
    for table, (properties, steps) in WRITES.items():
        name = f"{space}.{table}"
        full = f"{catalog}.{name}"
        tail = f" TBLPROPERTIES ({properties})" if properties else ""
        session.sql(
            f"CREATE TABLE {full} (id BIGINT, p INT) USING iceberg PARTITIONED BY (p){tail}"
        )
        for index, step in enumerate(steps):
            key = f"{table} {index}: {step}"
            if step == LOSE:
                answers[key] = _lose(session, full)
                continue
            text = step.replace("{T}", full).replace("{C}", catalog).replace("{N}", name)
            try:
                rows = session.sql(text).collect()
            except Exception as error:
                answers[key] = "error: " + " ".join(str(error).split())[:240]
                continue
            if text.startswith("SELECT"):
                answers[key] = repr(sorted(tuple(str(value) for value in row) for row in rows))
            else:
                answers[key] = "ok"
    return answers
