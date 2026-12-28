from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from repark.spark import SparkSession as ReparkSession

SOURCE = "dq.db.src"
TARGET = "dq.db.et"
SEED = [
    "(1, 1, 40, 'kiwi', 2.5, DATE'2024-03-01', TIMESTAMP'2024-01-01 10:00:00'), "
    "(2, 1, 10, 'date', CAST(NULL AS DOUBLE), DATE'2024-01-15', TIMESTAMP'2024-01-02 10:00:00'), "
    "(3, 1, 70, 'lime', -1.0, DATE'2024-02-10', TIMESTAMP'2024-01-03 10:00:00')",
    "(4, 1, 20, 'fig', 0.5, DATE'2023-12-31', TIMESTAMP'2024-01-04 10:00:00'), "
    "(5, 2, NULL, NULL, 9.0, DATE'2024-05-05', TIMESTAMP'2024-01-05 10:00:00'), "
    "(6, 2, 60, 'pear', CAST('NaN' AS DOUBLE), DATE'2024-04-01', CAST(NULL AS TIMESTAMP))",
    "(7, 2, 30, 'apple', -3.5, CAST(NULL AS DATE), TIMESTAMP'2024-01-07 10:00:00'), "
    "(8, 2, 50, NULL, 4.0, DATE'2024-02-29', TIMESTAMP'2024-01-06 10:00:00')",
]
QUOTED: dict[str, tuple[str, str]] = {
    "merge-cond-in-agg": (
        f"MERGE INTO {TARGET} t USING {SOURCE} s ON t.id = s.id WHEN MATCHED AND t.id IN "
        f"(SELECT max(x.id) FROM {SOURCE} x WHERE x.id = t.id ORDER BY max(x.a) LIMIT 1) THEN "
        "DELETE",
        f"t.id IN (SELECT max(x.id) FROM {SOURCE} x WHERE x.id = t.id ORDER BY max(x.a) LIMIT 1)",
    ),
    "merge-cond-exists-agg-desc": (
        f"MERGE INTO {TARGET} t USING {SOURCE} s ON t.id = s.id WHEN MATCHED AND EXISTS "
        f"(SELECT count(*) FROM {SOURCE} x WHERE x.id = t.id ORDER BY count(*) DESC LIMIT 1) THEN "
        "DELETE",
        f"EXISTS (SELECT count(*) FROM {SOURCE} x WHERE x.id = t.id ORDER BY count(*) DESC LIMIT "
        "1)",
    ),
    "merge-nmbs-cond-in-agg": (
        f"MERGE INTO {TARGET} t USING {SOURCE} s ON t.id = s.id WHEN NOT MATCHED BY SOURCE AND "
        "t.id IN "
        f"(SELECT max(x.id) FROM {SOURCE} x WHERE x.id = t.id ORDER BY max(x.b) DESC LIMIT 1) "
        "THEN DELETE",
        f"t.id IN (SELECT max(x.id) FROM {SOURCE} x WHERE x.id = t.id ORDER BY max(x.b) DESC "
        "LIMIT 1)",
    ),
    "merge-on-in-agg": (
        f"MERGE INTO {TARGET} t USING {SOURCE} s ON t.id = s.id AND t.id IN "
        f"(SELECT max(x.id) FROM {SOURCE} x WHERE x.id = t.id ORDER BY max(x.c) LIMIT 1) WHEN "
        "MATCHED THEN DELETE",
        f"t.id = s.id AND t.id IN (SELECT max(x.id) FROM {SOURCE} x WHERE x.id = t.id ORDER BY "
        "max(x.c) LIMIT 1)",
    ),
    "call-rollback-subq": (
        f"CALL dq.system.rollback_to_snapshot(table => 'db.src', snapshot_id => "
        f"(SELECT 1 FROM {SOURCE} ORDER BY a LIMIT 1))",
        f"(SELECT 1 FROM {SOURCE} ORDER BY a LIMIT 1)",
    ),
    "call-set-current-subq": (
        f"CALL dq.system.set_current_snapshot(table => 'db.src', snapshot_id => "
        f"(SELECT 1 FROM {SOURCE} ORDER BY a DESC LIMIT 1))",
        f"(SELECT 1 FROM {SOURCE} ORDER BY a DESC LIMIT 1)",
    ),
    "call-expire-subq": (
        f"CALL dq.system.expire_snapshots(table => 'db.src', older_than => "
        f"(SELECT ts FROM {SOURCE} ORDER BY ts DESC LIMIT 1))",
        f"(SELECT ts FROM {SOURCE} ORDER BY ts DESC LIMIT 1)",
    ),
    "call-rewrite-where-subq": (
        f"CALL dq.system.rewrite_data_files(table => 'db.src', where => "
        f"(SELECT 'id > 1' FROM {SOURCE} ORDER BY b LIMIT 1))",
        f"(SELECT 'id > 1' FROM {SOURCE} ORDER BY b LIMIT 1)",
    ),
    "call-positional-subq": (
        f"CALL dq.system.rollback_to_snapshot('db.src', (SELECT 1 FROM {SOURCE} ORDER BY d LIMIT "
        "1))",
        f"(SELECT 1 FROM {SOURCE} ORDER BY d LIMIT 1)",
    ),
    "explain-merge": (
        f"EXPLAIN MERGE INTO {TARGET} t USING (SELECT id FROM {SOURCE} ORDER BY a LIMIT 2) s "
        "ON t.id = s.id WHEN MATCHED THEN DELETE",
        f"MERGE INTO {TARGET} t USING (SELECT id FROM {SOURCE} ORDER BY a LIMIT 2) s "
        "ON t.id = s.id WHEN MATCHED THEN DELETE",
    ),
    "explain-cache": (
        f"EXPLAIN CACHE TABLE ec AS SELECT id FROM {SOURCE} ORDER BY a",
        f"CACHE TABLE ec AS SELECT id FROM {SOURCE} ORDER BY a",
    ),
    "alter-add-default-subq": (
        f"ALTER TABLE {TARGET} ADD COLUMN z INT DEFAULT (SELECT 1 FROM {SOURCE} ORDER BY a LIMIT "
        "1)",
        f"DEFAULT (SELECT 1 FROM {SOURCE} ORDER BY a LIMIT 1)",
    ),
}
ANSWERED_BY_SPARK = {"explain-merge", "explain-cache"}
DISPLAYED: dict[str, tuple[str, str]] = {
    "merge-set-unknown-src-col-window": (
        f"MERGE INTO {TARGET} t USING (SELECT id, row_number() OVER (ORDER BY a) FROM {SOURCE}) s "
        "ON t.id = s.id WHEN MATCHED THEN UPDATE SET t.v = s.nope",
        "ASC NULLS FIRST",
    ),
    "merge-set-star-window": (
        f"MERGE INTO {TARGET} t USING (SELECT id, row_number() OVER (ORDER BY a DESC) FROM "
        f"{SOURCE}) s "
        "ON t.id = s.id WHEN MATCHED THEN UPDATE SET *",
        "DESC NULLS LAST",
    ),
    "merge-insert-star-window": (
        f"MERGE INTO {TARGET} t USING (SELECT id + 100 AS id, rank() OVER (ORDER BY b) FROM "
        f"{SOURCE}) s "
        "ON t.id = s.id WHEN NOT MATCHED THEN INSERT *",
        "ASC NULLS FIRST",
    ),
}


@pytest.fixture
def session(tmp_path: Path) -> Iterator[Any]:
    spark = (
        ReparkSession.builder.appName("spark-door-error-text-1")
        .config("spark.sql.catalog.dq", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.dq.type", "hadoop")
        .config("spark.sql.catalog.dq.warehouse", str(tmp_path / "wh"))
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sql("CREATE NAMESPACE IF NOT EXISTS dq.db").collect()
    spark.sql(
        f"CREATE TABLE {SOURCE} (id INT, g INT, a INT, b STRING, c DOUBLE, d DATE, ts TIMESTAMP) "
        "USING iceberg"
    ).collect()
    for values in SEED:
        spark.sql(f"INSERT INTO {SOURCE} VALUES {values}").collect()
    yield spark
    spark.stop()


def refusal(session: Any, statement: str) -> str | None:
    session.sql(f"DROP TABLE IF EXISTS {TARGET}").collect()
    session.sql(f"CREATE TABLE {TARGET} (id INT, v BIGINT) USING iceberg").collect()
    session.sql(f"INSERT INTO {TARGET} SELECT id, -1 FROM {SOURCE}").collect()
    try:
        session.sql(statement).collect()
    except Exception as error:
        return " ".join(str(error).split())
    return None


@pytest.mark.parametrize("name", sorted(QUOTED))
def test_a_refusal_quotes_the_users_own_words(session: Any, name: str) -> None:
    statement, quoted = QUOTED[name]
    message = refusal(session, statement)
    if message is None:
        assert name in ANSWERED_BY_SPARK
        return
    assert quoted in message, message
    assert "NULLS FIRST" not in message and "NULLS LAST" not in message, message


@pytest.mark.parametrize("name", sorted(DISPLAYED))
def test_a_planned_column_name_shows_sparks_placement(session: Any, name: str) -> None:
    statement, placement = DISPLAYED[name]
    message = refusal(session, statement)
    assert message is not None and placement in message, message
