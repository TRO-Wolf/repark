from __future__ import annotations

import itertools
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from repark import ReparkSession
from repark.spark.session import _reset_active_session_for_tests

COUNTER = itertools.count()
MODES = {"cow": "copy-on-write", "mor": "merge-on-read"}
TABLES = {
    "X": (
        "i INT, s STRING, ts TIMESTAMP, d DOUBLE, r STRING, k INT",
        "i",
        [
            "(1, 'a', TIMESTAMP '2020-06-01 10:00:00', 2.5D, 'a', 1)",
            "(2, 'b', TIMESTAMP '2021-06-01 10:00:00', -3.5D, 'a', 3)",
            "(3, 'C', TIMESTAMP '2019-06-01 10:00:00', 0.5D, 'C', 2)",
            "(4, CAST(NULL AS STRING), TIMESTAMP '2020-12-31 23:00:00', 20.0D, 'x', "
            "CAST(NULL AS INT))",
            "(5, 'b', TIMESTAMP '2020-01-01 00:00:00', CAST(NULL AS DOUBLE), "
            "CAST(NULL AS STRING), 5)",
            "(6, 'd', CAST(NULL AS TIMESTAMP), -1.0D, 'd', 7)",
        ],
    ),
    "ZF": (
        "id INT, v FLOAT, w INT, s STRING",
        "id",
        [
            "(1, CAST(-0.0 AS FLOAT), 0, 'a')",
            "(2, CAST(0.0 AS FLOAT), 1, 'b')",
            "(3, CAST(1.5 AS FLOAT), 2, 'c')",
            "(4, CAST(NULL AS FLOAT), CAST(NULL AS INT), 'd')",
        ],
    ),
    "ZD": (
        "id INT, v DOUBLE, w DOUBLE, x DOUBLE, s STRING",
        "id",
        [
            "(1, -0.0D, 0.0D, 0.0D, 'a')",
            "(2, 0.0D, -0.0D, 1.0D, 'b')",
            "(3, CAST('NaN' AS DOUBLE), -CAST('NaN' AS DOUBLE), CAST('NaN' AS DOUBLE), 'c')",
            "(4, 1.5D, 2.5D, 1.5D, 'd')",
            "(5, -1.0D, 0.0D, -2.0D, 'e')",
            "(6, CAST(NULL AS DOUBLE), 0.0D, 0.0D, 'f')",
        ],
    ),
}
PREDICATES = {
    "cb_noelse": ("X", "CASE WHEN i = 1 THEN true END"),
    "cb_multi": ("X", "CASE WHEN i = 1 THEN true WHEN s = 'b' THEN true ELSE false END"),
    "cb_not_noelse": ("X", "NOT (CASE WHEN i = 1 THEN true END)"),
    "if_null": ("X", "IF(k > 2, true, NULL)"),
    "coalesce_bool": ("X", "coalesce(k > 2, false)"),
    "nvl_bool": ("X", "nvl(k > 2, false)"),
    "bt_lower": ("X", "lower(s) BETWEEN 'a' AND 'b'"),
    "nbt_year": ("X", "year(ts) NOT BETWEEN 2020 AND 2020"),
    "bt_arith": ("X", "i + 1 BETWEEN 2 AND 3"),
    "bt_date_trunc": (
        "X",
        "date_trunc('DAY', ts) BETWEEN TIMESTAMP '2020-01-01 00:00:00' "
        "AND TIMESTAMP '2020-12-31 00:00:00'",
    ),
    "nb_int": ("X", "i NOT BETWEEN k - 1 AND k - 1"),
    "zf_in_pos": ("ZF", "v IN (0.0D)"),
    "zf_in_neg": ("ZF", "v IN (-0.0D)"),
    "zw_in_pos": ("ZF", "w IN (0.0D)"),
    "zw_in_neg": ("ZF", "w IN (-0.0D)"),
    "zd_in_cols": ("ZD", "v IN (w, x)"),
    "zd_between_cols": ("ZD", "v BETWEEN w AND x"),
    "year_or": ("X", "year(ts) = 2020 OR year(ts) = 2021"),
    "lower_or": ("X", "lower(s) = 'a' OR lower(s) = 'b'"),
    "coalesce_or": ("X", "coalesce(s, 'a') = 'a' OR coalesce(s, 'a') = 'b'"),
    "arith_range": ("X", "i + 1 > 1 AND i + 1 < 4"),
    "cb_or": ("X", "CASE WHEN i = 1 THEN true END OR k = 5"),
    "cb_eq_true": ("X", "(CASE WHEN i = 1 THEN true END) = true"),
}
STATEMENTS = {
    "select": "SELECT {key} FROM {t} WHERE {p}",
    "delete": "DELETE FROM {t} WHERE {p}",
    "update": "UPDATE {t} SET s = 'z' WHERE {p}",
    "update_set": "UPDATE {t} SET s = CASE WHEN {p} THEN 'z' ELSE s END",
    "merge_update": "MERGE INTO {t} AS t USING (SELECT {key} AS si FROM {t}) src "
    "ON t.{key} = src.si WHEN MATCHED AND ({p}) THEN UPDATE SET s = 'z'",
    "merge_delete": "MERGE INTO {t} AS t USING (SELECT {key} AS si FROM {t}) src "
    "ON t.{key} = src.si WHEN MATCHED AND ({p}) THEN DELETE",
}
READ = {
    "boolret": {
        "cb_noelse": [1],
        "cb_multi": [1, 2, 5],
        "cb_not_noelse": [],
        "if_null": [2, 5, 6],
        "coalesce_bool": [2, 5, 6],
        "nvl_bool": [2, 5, 6],
    },
    "betweenfn": {
        "bt_lower": [1, 2, 5],
        "nbt_year": [2, 3],
        "bt_arith": [1, 2],
        "bt_date_trunc": [1, 4, 5],
        "nb_int": [1, 3, 5],
    },
    "signedzero": {
        "zf_in_pos": [1, 2],
        "zw_in_pos": [1],
        "zw_in_neg": [1],
        "zd_in_cols": [1, 2, 3, 4],
        "zd_between_cols": [1, 2, 3],
    },
    "repeated": {
        "year_or": [1, 2, 4, 5],
        "lower_or": [1, 2, 5],
        "coalesce_or": [1, 2, 4, 5],
        "arith_range": [1, 2],
        "cb_or": [1, 5],
        "cb_eq_true": [1],
    },
}
MATCHED = {
    name: ids
    for family in ("boolret", "betweenfn", "signedzero", "repeated")
    for name, ids in READ[family].items()
}
UNIT = sorted({**READ["boolret"], **READ["betweenfn"], **READ["signedzero"]})
SPARK_REFUSED_COW_DELETE = sorted(set(READ["betweenfn"]) - {"nb_int"})
KEYS = {"X": [1, 2, 3, 4, 5, 6], "ZF": [1, 2, 3, 4], "ZD": [1, 2, 3, 4, 5, 6]}


@pytest.fixture(params=["true", "false"])
def spark(request: pytest.FixtureRequest, tmp_path: Path) -> Iterator[Any]:
    _reset_active_session_for_tests()
    session = (
        ReparkSession.builder.appName("test-dml-common-expr-1")
        .config("spark.sql.ansi.enabled", request.param)
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    session.register_memory_catalog("ice", str(tmp_path / "wh"))
    session.sql("CREATE NAMESPACE ice.ns").collect()
    yield session
    session.stop()
    _reset_active_session_for_tests()


def seeded(spark: Any, table: str, mode: str) -> tuple[str, str]:
    columns, key, rows = TABLES[table]
    name = f"ice.ns.t{next(COUNTER)}"
    write = MODES[mode]
    spark.sql(
        f"CREATE TABLE {name} ({columns}) USING iceberg TBLPROPERTIES ('format-version' = '2', "
        f"'write.delete.mode' = '{write}', 'write.update.mode' = '{write}', "
        f"'write.merge.mode' = '{write}')"
    ).collect()
    for chunk in [rows] if table == "X" else [[row] for row in rows]:
        spark.sql(f"INSERT INTO {name} VALUES {', '.join(chunk)}").collect()
    return name, key


def answer(spark: Any, statement: str, mode: str, predicate: str) -> list[int]:
    table, text = PREDICATES[predicate]
    name, key = seeded(spark, table, mode)
    rows = spark.sql(STATEMENTS[statement].format(t=name, p=text, key=key)).collect()
    if statement == "select":
        return sorted(int(row[0]) for row in rows)
    if statement in ("delete", "merge_delete"):
        return sorted(int(row[0]) for row in spark.sql(f"SELECT {key} FROM {name}").collect())
    where = f"SELECT {key} FROM {name} WHERE s = 'z'"
    return sorted(int(row[0]) for row in spark.sql(where).collect())


def expected(statement: str, predicate: str) -> list[int]:
    matched = MATCHED[predicate]
    if statement in ("delete", "merge_delete"):
        return [key for key in KEYS[PREDICATES[predicate][0]] if key not in matched]
    return matched


def wrong(spark: Any, statement: str, mode: str, predicates: list[str]) -> dict[str, Any]:
    return {
        name: got
        for name in predicates
        if (got := answer(spark, statement, mode, name)) != expected(statement, name)
    }


@pytest.mark.parametrize("mode", sorted(MODES))
@pytest.mark.parametrize("statement", ["delete", "update", "update_set"])
def test_the_refused_families_write_the_predicate_meaning_as_spark(
    spark: Any, statement: str, mode: str
) -> None:
    skipped = SPARK_REFUSED_COW_DELETE if (statement, mode) == ("delete", "cow") else []
    assert wrong(spark, statement, mode, [name for name in UNIT if name not in skipped]) == {}


@pytest.mark.parametrize("mode", sorted(MODES))
def test_update_set_answers_the_repeated_or_shapes_and_the_unpruned_zero(
    spark: Any, mode: str
) -> None:
    assert wrong(spark, "update_set", mode, sorted(READ["repeated"])) == {}
    assert answer(spark, "update_set", mode, "zf_in_neg") == [1, 2]


@pytest.mark.parametrize("mode", sorted(MODES))
@pytest.mark.parametrize("statement", ["delete", "update"])
def test_the_repeated_expression_controls_still_write_as_spark(
    spark: Any, statement: str, mode: str
) -> None:
    assert wrong(spark, statement, mode, sorted(READ["repeated"])) == {}


@pytest.mark.parametrize("statement", ["select", "merge_update", "merge_delete"])
def test_select_and_merge_controls_do_not_move(spark: Any, statement: str) -> None:
    assert wrong(spark, statement, "cow", sorted(MATCHED)) == {}
    assert wrong(spark, statement, "mor", ["cb_noelse", "bt_lower", "zd_in_cols"]) == {}
