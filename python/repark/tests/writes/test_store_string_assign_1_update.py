from __future__ import annotations

import itertools
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from repark import ReparkSession
from repark.spark.session import _reset_active_session_for_tests

COUNTER = itertools.count()
TYPES = {
    "dec": ("DECIMAL(10,2)", "1.555", "CAST(0 AS DECIMAL(10,2))", "0.00", "1.56"),
    "int": ("INT", "42", "0", "0", "42"),
    "bigint": ("BIGINT", "9000000000", "CAST(0 AS BIGINT)", "0", "9000000000"),
    "double": ("DOUBLE", "1.5", "CAST(0 AS DOUBLE)", "0.0", "1.5"),
    "float": ("FLOAT", "1.5", "CAST(0 AS FLOAT)", "0.0", "1.5"),
    "date": ("DATE", "2024-06-15", "DATE '2020-01-01'", "2020-01-01", "2024-06-15"),
    "ts": (
        "TIMESTAMP",
        "2024-06-15 10:00:00",
        "TIMESTAMP '2020-01-01 00:00:00'",
        "2020-01-01 00:00:00",
        "2024-06-15 10:00:00",
    ),
    "ntz": (
        "TIMESTAMP_NTZ",
        "2024-06-15 10:00:00",
        "TIMESTAMP_NTZ '2020-01-01 00:00:00'",
        "2020-01-01 00:00:00",
        "2024-06-15 10:00:00",
    ),
    "bool": ("BOOLEAN", "true", "false", "false", "true"),
}
NONTEXT = {
    "int_date": ("DATE", "INT", "7", "DATE '2020-01-01'", "2020-01-01"),
    "date_int": ("INT", "DATE", "DATE '2024-01-02'", "0", "0"),
    "ts_bigint": (
        "BIGINT",
        "TIMESTAMP",
        "TIMESTAMP '2024-01-02 03:04:05'",
        "CAST(0 AS BIGINT)",
        "0",
    ),
    "text_binary": ("BINARY", "STRING", "'true'", "X'41'", "A"),
}
NONTEXT_FORMS = {
    "alias_value": "UPDATE {t} AS x SET v = x.s WHERE x.id = 1",
    "alias_target": "UPDATE {t} AS x SET x.v = s WHERE x.id = 1",
    "table_target": "UPDATE {t} SET {short}.v = s WHERE id = 1",
}
TEXT = {
    "literal": "UPDATE {t} SET v = '{text}' WHERE id = 1",
    "column": "UPDATE {t} SET v = s WHERE id = 1",
    "expression": "UPDATE {t} SET v = upper(s) WHERE id = 1",
    "cast_string": "UPDATE {t} SET v = CAST(NULL AS STRING) WHERE id = 1",
}
ALIAS = {
    "alias_value": "UPDATE {t} AS x SET v = x.s WHERE x.id = 1",
    "alias_target": "UPDATE {t} AS x SET x.v = '{text}' WHERE x.id = 1",
    "alias_target_col": "UPDATE {t} AS x SET x.v = x.s WHERE x.id = 1",
}
STORED = {
    "untyped_null": ("UPDATE {t} SET v = NULL WHERE id = 1", False),
    "cast": ("UPDATE {t} SET v = CAST(s AS {type}) WHERE id = 1", True),
    "alias_cast": ("UPDATE {t} AS x SET x.v = CAST(x.s AS {type}) WHERE x.id = 1", True),
}
MIXED = {
    "case": "UPDATE {t} SET v = CASE WHEN id = 1 THEN '1.555' ELSE 2.50 END WHERE id = 1",
    "coalesce": "UPDATE {t} SET v = coalesce(s, 2.50) WHERE id = 1",
    "if": "UPDATE {t} SET v = if(id = 1, '1.555', 2.50) WHERE id = 1",
    "nvl": "UPDATE {t} SET v = nvl(s, 2.50) WHERE id = 1",
}
MERGE = (
    "MERGE INTO {t} AS t USING (SELECT 1 AS k) AS src ON t.id = src.k "
    "WHEN MATCHED THEN UPDATE SET v = {e}"
)
MERGE_SOURCES = {"text": ("'{text}'", "refused"), "cast": ("CAST(s AS {type})", "stored")}
COMBOS = [
    combo
    for combo in itertools.product(
        ("2", "3"), ("file", "part"), ("copy-on-write", "merge-on-read"), ("true", "false")
    )
    if sum(value in ("3", "part", "merge-on-read", "false") for value in combo) % 2 == 0
]
FLIP = {
    "2": "3",
    "3": "2",
    "file": "part",
    "part": "file",
    "copy-on-write": "merge-on-read",
    "merge-on-read": "copy-on-write",
    "true": "false",
    "false": "true",
}
BASE = ("2", "file", "copy-on-write", "true")
ALL_COMBOS = list(
    itertools.product(
        ("2", "3"), ("file", "part"), ("copy-on-write", "merge-on-read"), ("true", "false")
    )
)


ANSI_ON = [combo for combo in ALL_COMBOS if combo[3] == "true"]
MODES = [BASE, ("2", "file", "merge-on-read", "true")]


def spec(key: str) -> tuple[str, ...]:
    if key in NONTEXT:
        return NONTEXT[key]
    sql_type, text, start, start_text = TYPES[key][:4]
    return (sql_type, "STRING", f"'{text}'", start, start_text)


def pair(index: int) -> list[tuple[str, ...]]:
    combo = COMBOS[index % len(COMBOS)]
    return [combo, tuple(FLIP[value] for value in combo)]


def statement(group: str, source: str) -> str:
    if group in ("text", "dec16"):
        return TEXT[source]
    if group == "alias":
        return ALIAS[source]
    if group == "stored":
        return STORED[source][0]
    if group == "mixed":
        return MIXED[source]
    if group == "nontext":
        return NONTEXT_FORMS[source]
    return MERGE.format(t="{t}", e=MERGE_SOURCES[source][0])


def cells() -> list[tuple[str, str, str, tuple[str, ...]]]:
    out = [("dec16", "dec", "literal", combo) for combo in ALL_COMBOS]
    out += [("mixed", "dec", form, combo) for form in sorted(MIXED) for combo in ANSI_ON]
    out += [
        ("nontext", key, form, combo)
        for key in sorted(NONTEXT)
        for form in sorted(NONTEXT_FORMS)
        for combo in MODES
    ]
    for group, keys, sources, base in (
        ("text", sorted(TYPES), sorted(TEXT), []),
        ("alias", sorted(TYPES), sorted(ALIAS), [BASE]),
        ("stored", sorted(TYPES), sorted(STORED), []),
        ("merge", ["bool", "dec", "int"], sorted(MERGE_SOURCES), []),
    ):
        for index, (key, source) in enumerate(itertools.product(keys, sources)):
            out.extend((group, key, source, combo) for combo in [*base, *pair(index)])
    return list(dict.fromkeys(out))


@pytest.fixture
def spark(tmp_path: Path) -> Iterator[Any]:
    _reset_active_session_for_tests()
    session = (
        ReparkSession.builder.appName("test-store-string-assign-1-update")
        .config("repark.sql.allowCreateFormatVersion3", "true")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    session.register_memory_catalog("ice", str(tmp_path / "wh"))
    session.sql("CREATE NAMESPACE ice.ns").collect()
    yield session
    session.stop()
    _reset_active_session_for_tests()


def seeded(spark: Any, key: str, combo: tuple[str, ...]) -> str:
    fmt, layout, mode, ansi = combo
    sql_type, source_type, source, start = spec(key)[:4]
    other = "'abc'" if key in TYPES else source
    spark.conf.set("spark.sql.ansi.enabled", ansi)
    name = f"ice.ns.t{next(COUNTER)}"
    spark.sql(
        f"CREATE TABLE {name} (id INT, p INT, s {source_type}, v {sql_type}) USING iceberg"
        f"{' PARTITIONED BY (p)' if layout == 'part' else ''} TBLPROPERTIES ("
        f"'format-version' = '{fmt}', 'write.update.mode' = '{mode}', "
        f"'write.merge.mode' = '{mode}', 'write.delete.mode' = '{mode}')"
    ).collect()
    spark.sql(
        f"INSERT INTO {name} VALUES (1, 1, {source}, {start}), (2, 1, {other}, {start})"
    ).collect()
    spark.sql(f"INSERT INTO {name} VALUES (3, 2, NULL, {start})").collect()
    return name


def rows(spark: Any, name: str) -> list[tuple[int, str | None]]:
    found = spark.sql(f"SELECT id, CAST(v AS STRING) FROM {name} ORDER BY id").collect()
    return [(int(row[0]), None if row[1] is None else str(row[1])) for row in found]


def answer(spark: Any, key: str, statement: str, combo: tuple[str, ...]) -> Any:
    name = seeded(spark, key, combo)
    sql_type, source_type = spec(key)[:2]
    text = TYPES[key][1] if key in TYPES else ""
    short = name.rsplit(".", 1)[1]
    try:
        spark.sql(statement.format(t=name, text=text, type=sql_type, short=short)).collect()
    except Exception as error:
        message = str(error)
        named = f'Cannot safely cast `v` "{source_type}" to "{sql_type}"'
        return ("refused", "CANNOT_SAFELY_CAST" in message and named in message, rows(spark, name))
    return ("stored", rows(spark, name))


def unchanged(key: str) -> list[tuple[int, str | None]]:
    start = spec(key)[4]
    return [(1, start), (2, start), (3, start)]


def first_row(key: str, value: str | None) -> list[tuple[int, str | None]]:
    start = TYPES[key][3]
    return [(1, value), (2, start), (3, start)]


def expected(cell: tuple[str, str, str, tuple[str, ...]]) -> tuple[Any, ...]:
    group, key, source, _ = cell
    if group in ("text", "dec16", "alias", "nontext"):
        return ("refused", True, unchanged(key))
    if group == "stored":
        return ("stored", first_row(key, TYPES[key][4] if STORED[source][1] else None))
    if group == "mixed":
        return ("stored", first_row(key, "1.56"))
    if MERGE_SOURCES[source][1] == "refused":
        return ("refused", unchanged(key))
    return ("stored", first_row(key, TYPES[key][4]))


def measured(spark: Any, cell: tuple[str, str, str, tuple[str, ...]]) -> Any:
    group, key, source, combo = cell
    found = answer(spark, key, statement(group, source), combo)
    if group == "merge" and found[0] == "refused":
        return ("refused", found[2])
    return found


def wrong_cells(spark: Any, group: str, key: str | None = None) -> dict[str, Any]:
    return {
        "/".join((cell[1], cell[2], *cell[3])): got
        for cell in cells()
        if cell[0] == group and key in (None, cell[1])
        if (got := measured(spark, cell)) != expected(cell)
    }


@pytest.mark.parametrize("key", sorted(TYPES))
def test_text_into_a_typed_column_refuses_as_spark_and_leaves_the_table(
    spark: Any, key: str
) -> None:
    assert wrong_cells(spark, "text", key) == {}


def test_decimal_text_1_555_refuses_in_every_layout_and_mode(spark: Any) -> None:
    assert wrong_cells(spark, "dec16") == {}


@pytest.mark.parametrize("key", sorted(TYPES))
def test_the_alias_forms_refuse_text_as_spark(spark: Any, key: str) -> None:
    assert wrong_cells(spark, "alias", key) == {}


@pytest.mark.parametrize("key", sorted(TYPES))
def test_untyped_null_and_a_cast_store_as_spark(spark: Any, key: str) -> None:
    assert wrong_cells(spark, "stored", key) == {}


def test_text_mixed_with_a_typed_branch_into_decimal_stores_with_ansi_on_as_spark(
    spark: Any,
) -> None:
    assert wrong_cells(spark, "mixed") == {}


def test_the_merge_update_set_control_refuses_text_and_stores_a_cast(spark: Any) -> None:
    assert wrong_cells(spark, "merge") == {}


@pytest.mark.parametrize("key", sorted(NONTEXT))
def test_a_typed_source_under_an_alias_or_the_table_name_refuses_as_spark(
    spark: Any, key: str
) -> None:
    assert wrong_cells(spark, "nontext", key) == {}
