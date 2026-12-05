from __future__ import annotations

import itertools
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pyarrow as pa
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


DELTA1_TABLES: dict[str, tuple[str, str, str, list[tuple[Any, ...]]]] = {
    "mc": (
        "id INT, Iv INT, Dt DATE, Sv STRING, Dc DECIMAL(10,2), Bn BINARY",
        "(1, 7, DATE '2024-01-02', '5', CAST(1.25 AS DECIMAL(10,2)), X'41'), "
        "(2, 8, DATE '2024-02-03', 'abc', CAST(2.50 AS DECIMAL(10,2)), X'42')",
        "SELECT id, Iv, CAST(Dt AS STRING), CAST(Dc AS STRING), CAST(Bn AS STRING) "
        "FROM {t} ORDER BY id",
        [(1, 7, "2024-01-02", "1.25", "A"), (2, 8, "2024-02-03", "2.50", "B")],
    ),
    "al": (
        "id INT, p INT, i INT, d DATE, s STRING, dc DECIMAL(10,2)",
        "(1, 1, 7, DATE '2024-01-02', '5', CAST(1.25 AS DECIMAL(10,2))), "
        "(2, 2, 8, DATE '2024-02-03', 'abc', CAST(2.50 AS DECIMAL(10,2)))",
        "SELECT id, p, CAST(d AS STRING), CAST(dc AS STRING) FROM {t} ORDER BY id",
        [(1, 1, "2024-01-02", "1.25"), (2, 2, "2024-02-03", "2.50")],
    ),
    "st": (
        "id INT, {short} STRUCT<p: INT, d: DATE>, i INT",
        "(1, named_struct('p', 1, 'd', DATE '2024-01-02'), 7), "
        "(2, named_struct('p', 2, 'd', DATE '2024-02-03'), 8)",
        "SELECT id, {short}.p, CAST({short}.d AS STRING) FROM {t} ORDER BY id",
        [(1, 1, "2024-01-02"), (2, 2, "2024-02-03")],
    ),
}
CAST_ERR = "INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST"
UNRES_ERR = "UNRESOLVED_COLUMN.WITH_SUGGESTION"
MC_UPDATED = [(1, 8, "2024-01-02", "1.25", "A"), (2, 8, "2024-02-03", "2.50", "B")]
AL_UPDATED = [(1, 9, "2024-01-02", "1.25"), (2, 2, "2024-02-03", "2.50")]
ST_UPDATED = [(1, 9, "2024-01-02"), (2, 2, "2024-02-03")]
DELTA1_MODES = list(itertools.product(("copy-on-write", "merge-on-read"), ("true", "false")))
DELTA1_SHAPES: dict[str, list[tuple[str, str, str, str, str, list[tuple[Any, ...]] | None]]] = {
    "mixed_case": [
        ("mc_int_date", "mc", "false", "UPDATE {t} SET dt = Iv WHERE id = 1", CAST_ERR, None),
        (
            "mc_int_date_lower",
            "mc",
            "false",
            "UPDATE {t} SET dt = iv WHERE id = 1",
            CAST_ERR,
            None,
        ),
        (
            "mc_int_date_alias",
            "mc",
            "false",
            "UPDATE {t} AS a SET a.dt = a.iv WHERE id = 1",
            CAST_ERR,
            None,
        ),
        ("mc_text_dec", "mc", "false", "UPDATE {t} SET dc = Sv WHERE id = 1", CAST_ERR, None),
        (
            "mc_text_dec_upper",
            "mc",
            "false",
            "UPDATE {t} AS a SET a.dc = upper(a.sv) WHERE id = 1",
            CAST_ERR,
            None,
        ),
        ("mc_text_bin", "mc", "false", "UPDATE {t} SET bn = Sv WHERE id = 1", CAST_ERR, None),
        ("mc_ctl_ok", "mc", "false", "UPDATE {t} SET iv = iv + 1 WHERE id = 1", "OK", MC_UPDATED),
    ],
    "case_sensitive": [
        (
            "cs_exact_int_date",
            "mc",
            "true",
            "UPDATE {t} SET Dt = Iv WHERE id = 1",
            CAST_ERR,
            None,
        ),
        (
            "cs_exact_text_dec",
            "mc",
            "true",
            "UPDATE {t} SET Dc = Sv WHERE id = 1",
            CAST_ERR,
            None,
        ),
        (
            "cs_wrong_val_case",
            "mc",
            "true",
            "UPDATE {t} SET Dt = iv WHERE id = 1",
            UNRES_ERR,
            None,
        ),
        (
            "cs_wrong_tgt_case",
            "mc",
            "true",
            "UPDATE {t} SET dt = Iv WHERE id = 1",
            UNRES_ERR,
            None,
        ),
        ("cs_exact_ok", "mc", "true", "UPDATE {t} SET Iv = Iv + 1 WHERE id = 1", "OK", MC_UPDATED),
    ],
    "hidden_qualifier": [
        (
            "tbl_under_alias_bad",
            "al",
            "false",
            "UPDATE {t} AS a SET {short}.d = a.i WHERE id = 1",
            UNRES_ERR,
            None,
        ),
        (
            "tbl_under_alias_dec",
            "al",
            "false",
            "UPDATE {t} AS a SET {short}.dc = a.s WHERE id = 1",
            UNRES_ERR,
            None,
        ),
        (
            "tbl_under_alias_ok_val",
            "al",
            "false",
            "UPDATE {t} AS a SET {short}.p = 9 WHERE id = 1",
            UNRES_ERR,
            None,
        ),
        (
            "db_tbl_under_alias_dec",
            "al",
            "false",
            "UPDATE {t} AS a SET ns.{short}.dc = a.s WHERE id = 1",
            UNRES_ERR,
            None,
        ),
        (
            "full_tbl_under_alias_dec",
            "al",
            "false",
            "UPDATE {t} AS a SET {t}.dc = a.s WHERE id = 1",
            UNRES_ERR,
            None,
        ),
        (
            "full_val_under_alias_bad",
            "al",
            "false",
            "UPDATE {t} AS a SET d = {t}.i WHERE id = 1",
            UNRES_ERR,
            None,
        ),
    ],
    "qualifier_controls": [
        (
            "alias_upper_eq_tbl_ok",
            "al",
            "false",
            "UPDATE {t} AS {upper} SET {short}.p = 9 WHERE id = 1",
            "OK",
            AL_UPDATED,
        ),
        (
            "alias_upper_eq_tbl_bad",
            "al",
            "false",
            "UPDATE {t} AS {upper} SET {short}.d = {upper}.i WHERE id = 1",
            CAST_ERR,
            None,
        ),
        (
            "alias_upper_eq_tbl_cs",
            "al",
            "true",
            "UPDATE {t} AS {upper} SET {short}.p = 9 WHERE id = 1",
            UNRES_ERR,
            None,
        ),
        (
            "struct_named_tbl_ok",
            "st",
            "false",
            "UPDATE {t} AS a SET {short}.p = 9 WHERE id = 1",
            "OK",
            ST_UPDATED,
        ),
        (
            "struct_named_tbl_bad",
            "st",
            "false",
            "UPDATE {t} AS a SET {short}.d = a.i WHERE id = 1",
            CAST_ERR,
            None,
        ),
        (
            "alias_same_db_tbl_refused",
            "al",
            "false",
            "UPDATE {t} AS {short} SET ns.{short}.p = 9 WHERE id = 1",
            UNRES_ERR,
            None,
        ),
    ],
}


def run_delta1_group(spark: Any, group: str) -> dict[str, Any]:
    bad: dict[str, Any] = {}
    for label, kind, case_sensitive, template, want_tag, want_rows in DELTA1_SHAPES[group]:
        cols, seed, read, before = DELTA1_TABLES[kind]
        expected_rows = before if want_rows is None else want_rows
        for mode, ansi in DELTA1_MODES:
            short = f"d{next(COUNTER)}"
            full = f"ice.ns.{short}"
            spark.conf.set("spark.sql.caseSensitive", "false")
            spark.conf.set("spark.sql.ansi.enabled", ansi)
            spark.sql(
                f"CREATE TABLE {full} ({cols.format(short=short)}) USING iceberg "
                f"TBLPROPERTIES ('format-version' = '2', 'write.update.mode' = '{mode}')"
            ).collect()
            spark.sql(f"INSERT INTO {full} VALUES {seed}").collect()
            spark.conf.set("spark.sql.caseSensitive", case_sensitive)
            try:
                spark.sql(template.format(t=full, short=short, upper=short.upper())).collect()
                outcome: tuple[Any, ...] = ("stored", True)
            except Exception as error:
                message = str(error)
                outcome = ("refused", want_tag in message, message.splitlines()[0][:120])
            finally:
                spark.conf.set("spark.sql.caseSensitive", "false")
            after = [
                tuple(int(v) if idx < 2 else str(v) for idx, v in enumerate(row))
                for row in spark.sql(read.format(t=full, short=short)).collect()
            ]
            want = ("stored", True) if want_tag == "OK" else ("refused", True)
            if outcome[:2] != want or after != expected_rows:
                bad[f"{label}/{mode}/{ansi}"] = (outcome, after)
    return bad


@pytest.mark.parametrize("group", sorted(DELTA1_SHAPES))
def test_mixed_case_and_aliased_qualifier_updates_match_spark(spark: Any, group: str) -> None:
    assert run_delta1_group(spark, group) == {}


ROUND3_COLS = (
    "id INT, s STRING, i INT, big BIGINT, x DOUBLE, d DATE, ts TIMESTAMP, dc DECIMAL(10,2)"
)
ROUND3_SEED = (
    "(1, 'true', 7, CAST(70 AS BIGINT), 1.5D, DATE '2024-01-02', "
    "TIMESTAMP '2024-01-02 03:04:05', 1.25BD), "
    "(2, 'abc', 8, CAST(80 AS BIGINT), 2.5D, DATE '2024-02-03', "
    "TIMESTAMP '2024-02-03 04:05:06', 2.50BD)"
)
ROUND3_BEFORE = [
    (1, "true", 7, 70, 1.5, "1.25"),
    (2, "abc", 8, 80, 2.5, "2.50"),
]
ROUND3_SHAPES: dict[str, list[tuple[str, str, str | None, str | None]]] = {
    "interval_into_numeric": [
        (
            "tsdiff_big",
            "UPDATE {t} SET big = ts - TIMESTAMP '2024-01-01 00:00:00' WHERE id = 1",
            '"INTERVAL DAY TO SECOND" to "BIGINT"',
            None,
        ),
        (
            "tsdiff_x",
            "UPDATE {t} SET x = ts - TIMESTAMP '2024-01-01 00:00:00' WHERE id = 1",
            '"INTERVAL DAY TO SECOND" to "DOUBLE"',
            None,
        ),
        (
            "tsdiff_i",
            "UPDATE {t} SET i = ts - TIMESTAMP '2024-01-01 00:00:00' WHERE id = 1",
            '"INTERVAL DAY TO SECOND" to "INT"',
            None,
        ),
        (
            "tsdiff_dc",
            "UPDATE {t} SET dc = ts - TIMESTAMP '2024-01-01 00:00:00' WHERE id = 1",
            '"INTERVAL DAY TO SECOND" to "DECIMAL(10,2)"',
            None,
        ),
        (
            "tsdiff1s_i",
            "UPDATE {t} SET i = ts - TIMESTAMP '2024-01-02 03:04:04' WHERE id = 1",
            '"INTERVAL DAY TO SECOND" to "INT"',
            None,
        ),
        (
            "tsdiff1s_big",
            "UPDATE {t} SET big = ts - TIMESTAMP '2024-01-02 03:04:04' WHERE id = 1",
            '"INTERVAL DAY TO SECOND" to "BIGINT"',
            None,
        ),
        (
            "tsdiff1s_x",
            "UPDATE {t} SET x = ts - TIMESTAMP '2024-01-02 03:04:04' WHERE id = 1",
            '"INTERVAL DAY TO SECOND" to "DOUBLE"',
            None,
        ),
        (
            "tsdiff1s_dc",
            "UPDATE {t} SET dc = ts - TIMESTAMP '2024-01-02 03:04:04' WHERE id = 1",
            '"INTERVAL DAY TO SECOND" to "DECIMAL(10,2)"',
            None,
        ),
        (
            "alias_big",
            "UPDATE {t} AS a SET a.big = a.ts - TIMESTAMP '2024-01-01 00:00:00' WHERE a.id = 1",
            '"INTERVAL DAY TO SECOND" to "BIGINT"',
            None,
        ),
        (
            "case_big",
            "UPDATE {t} SET big = CASE WHEN id = 1 THEN ts - TIMESTAMP '2024-01-01 00:00:00' END "
            "WHERE id = 1",
            '"INTERVAL DAY TO SECOND" to "BIGINT"',
            None,
        ),
        (
            "case_dc",
            "UPDATE {t} SET dc = CASE WHEN id = 1 THEN ts - TIMESTAMP '2024-01-02 03:04:04' END "
            "WHERE id = 1",
            '"INTERVAL DAY TO SECOND" to "DECIMAL(10,2)"',
            None,
        ),
        (
            "coalesce_big",
            "UPDATE {t} SET big = coalesce(ts - TIMESTAMP '2024-01-01 00:00:00', ts - ts) "
            "WHERE id = 1",
            '"INTERVAL DAY TO SECOND" to "BIGINT"',
            None,
        ),
        ("ivday_big", "UPDATE {t} SET big = INTERVAL '1' DAY WHERE id = 1", 'to "BIGINT"', None),
        ("ivday_x", "UPDATE {t} SET x = INTERVAL '1' DAY WHERE id = 1", 'to "DOUBLE"', None),
        ("ivday_i", "UPDATE {t} SET i = INTERVAL '1' DAY WHERE id = 1", 'to "INT"', None),
        (
            "ivday_dc",
            "UPDATE {t} SET dc = INTERVAL '1' DAY WHERE id = 1",
            'to "DECIMAL(10,2)"',
            None,
        ),
        (
            "mkdt_big",
            "UPDATE {t} SET big = make_dt_interval(0, 0, 0, 5) WHERE id = 1",
            '"INTERVAL DAY TO SECOND" to "BIGINT"',
            None,
        ),
        (
            "mkdt_x",
            "UPDATE {t} SET x = make_dt_interval(0, 0, 0, 5) WHERE id = 1",
            '"INTERVAL DAY TO SECOND" to "DOUBLE"',
            None,
        ),
        (
            "mkdt_i",
            "UPDATE {t} SET i = make_dt_interval(0, 0, 0, 5) WHERE id = 1",
            '"INTERVAL DAY TO SECOND" to "INT"',
            None,
        ),
        (
            "mkdt_dc",
            "UPDATE {t} SET dc = make_dt_interval(0, 0, 0, 5) WHERE id = 1",
            '"INTERVAL DAY TO SECOND" to "DECIMAL(10,2)"',
            None,
        ),
        (
            "mkym_big",
            "UPDATE {t} SET big = make_ym_interval(1, 2) WHERE id = 1",
            '"INTERVAL YEAR TO MONTH" to "BIGINT"',
            None,
        ),
        (
            "mkiv_s",
            "UPDATE {t} SET s = make_interval(0, 0, 0, 0, 0, 0, 5) WHERE id = 1",
            '"INTERVAL" to "STRING"',
            None,
        ),
    ],
    "array_and_time": [
        (
            "arrint_s",
            "UPDATE {t} SET s = array(1, 2) WHERE id = 1",
            'to "STRING"',
            None,
        ),
        (
            "arrstr_s",
            "UPDATE {t} SET s = array('a', 'b') WHERE id = 1",
            '"ARRAY<STRING>" to "STRING"',
            None,
        ),
        (
            "arrts_s",
            "UPDATE {t} SET s = array(ts) WHERE id = 1",
            '"ARRAY<TIMESTAMP>" to "STRING"',
            None,
        ),
        (
            "slice_s",
            "UPDATE {t} SET s = slice(array(1, 2), 1, 1) WHERE id = 1",
            'to "STRING"',
            None,
        ),
        (
            "split_s",
            "UPDATE {t} SET s = split(s, 'r') WHERE id = 1",
            '"ARRAY<STRING>" to "STRING"',
            None,
        ),
        (
            "time_big",
            "UPDATE {t} SET big = TIME '00:00:05' WHERE id = 1",
            '"TIME(6)" to "BIGINT"',
            None,
        ),
        ("time_s", "UPDATE {t} SET s = TIME '00:00:05' WHERE id = 1", None, "00:00:05"),
        (
            "time_frac_s",
            "UPDATE {t} SET s = TIME '00:00:05.123456' WHERE id = 1",
            None,
            "00:00:05.123456",
        ),
    ],
}


def run_round3_group(spark: Any, group: str) -> dict[str, Any]:
    bad: dict[str, Any] = {}
    for label, template, want_needle, want_string in ROUND3_SHAPES[group]:
        for ansi in ("true", "false"):
            full = f"ice.ns.r3_{next(COUNTER)}"
            spark.conf.set("spark.sql.caseSensitive", "false")
            spark.conf.set("spark.sql.ansi.enabled", ansi)
            spark.sql(
                f"CREATE TABLE {full} ({ROUND3_COLS}) USING iceberg "
                "TBLPROPERTIES ('format-version' = '2', 'write.update.mode' = 'copy-on-write')"
            ).collect()
            spark.sql(f"INSERT INTO {full} VALUES {ROUND3_SEED}").collect()
            try:
                spark.sql(template.format(t=full)).collect()
                outcome: tuple[Any, ...] = ("stored", want_needle is None)
            except Exception as error:
                message = str(error)
                matched = (
                    want_needle is not None
                    and CAST_ERR in message
                    and "SQLSTATE: KD000" in message
                    and want_needle in message
                )
                outcome = ("refused", matched, message.splitlines()[0][:140])
            table = spark.sql(f"SELECT id, s, i, big, x, dc FROM {full} ORDER BY id").toArrow()
            s_type = table.schema.field("s").type
            is_text = (
                pa.types.is_string(s_type)
                or pa.types.is_large_string(s_type)
                or pa.types.is_string_view(s_type)
            )
            after = [
                (
                    table.column("id")[row].as_py(),
                    table.column("s")[row].as_py(),
                    table.column("i")[row].as_py(),
                    table.column("big")[row].as_py(),
                    table.column("x")[row].as_py(),
                    str(table.column("dc")[row].as_py()),
                )
                for row in range(table.num_rows)
            ]
            expected = (
                ROUND3_BEFORE
                if want_string is None
                else [(1, want_string, 7, 70, 1.5, "1.25"), ROUND3_BEFORE[1]]
            )
            want = ("stored", True) if want_needle is None else ("refused", True)
            if outcome[:2] != want or after != expected or not is_text:
                bad[f"{label}/{ansi}"] = (outcome, after, str(s_type))
    return bad


@pytest.mark.parametrize("group", sorted(ROUND3_SHAPES))
def test_unnamed_source_types_and_time_updates_match_spark(spark: Any, group: str) -> None:
    assert run_round3_group(spark, group) == {}
