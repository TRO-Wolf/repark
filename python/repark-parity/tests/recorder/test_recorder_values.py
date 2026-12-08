from __future__ import annotations

import decimal
import math
from types import SimpleNamespace

import pytest

from repark_parity.recorder.jvm import is_sorted, unscaled
from repark_parity.recorder.provenance import PLACE, effective_settings
from repark_parity.recorder.values import (
    UnheldValueError,
    canonical_rows,
    float_text,
    quote,
    type_text,
    value_text,
)

INT = {"t": "int"}
DOUBLE = {"t": "double"}
DEFAULTS = {
    "spark.sql.ansi.enabled": "true",
    "spark.sql.shuffle.partitions": "200",
    "spark.sql.session.timeZone": "UTC",
}


def plan(name: str, *children: SimpleNamespace, ordered: bool = False) -> SimpleNamespace:
    kind = SimpleNamespace(getSimpleName=lambda: name)
    found = SimpleNamespace(size=lambda: len(children), apply=lambda at: children[at])
    node = SimpleNamespace(getClass=lambda: kind, children=lambda: found)
    node.child = lambda: children[0]
    setattr(node, "global", lambda: ordered)
    return node


def refuse_class(name: str) -> None:
    raise LookupError(name)


def no_classes() -> SimpleNamespace:
    lang = SimpleNamespace(Class=SimpleNamespace(forName=refuse_class))
    return SimpleNamespace(java=SimpleNamespace(lang=lang))


def test_signed_zero_keeps_its_sign() -> None:
    assert value_text(DOUBLE, -0.0) == "(double -0.0)"
    assert value_text(DOUBLE, 0.0) == "(double 0.0)"
    assert value_text({"t": "float"}, -0.0) == "(float -0.0)"


def test_floats_keep_their_shortest_text_and_nan_bits() -> None:
    assert float_text(1e-7, single=False) == "1e-7"
    assert float_text(1.1000000238418579, single=True) == "1.1"
    assert float_text(3.4028234663852886e38, single=True) == "3.4028235e38"
    assert float_text(math.inf, single=False) == "inf"
    assert float_text(math.nan, single=False) == "nan:7ff8000000000000"
    assert float_text(math.nan, single=True) == "nan:7fc00000"


def test_rows_keep_spark_order_when_the_query_sorts() -> None:
    rows = [["(int 3)"], ["(int 1)"], ["(int 2)"]]
    assert canonical_rows(rows, kept=True) == rows
    assert canonical_rows(rows, kept=False) == [["(int 1)"], ["(int 2)"], ["(int 3)"]]


def test_the_sort_rule_is_spark_golden_rule() -> None:
    table = plan("LocalRelation")
    jvm = no_classes()
    assert is_sorted(plan("Project", plan("Sort", table, ordered=True)), jvm)
    assert not is_sorted(plan("Project", plan("Sort", table, ordered=False)), jvm)
    assert not is_sorted(plan("Aggregate", plan("Sort", table, ordered=True)), jvm)
    assert is_sorted(plan("Union", plan("Filter", plan("Sort", table, ordered=True))), jvm)
    assert not is_sorted(plan("Project", table), jvm)


def test_a_setting_at_its_default_is_not_recorded() -> None:
    asked = [
        ("spark.sql.ansi.enabled", "true"),
        ("spark.sql.shuffle.partitions", "1"),
        ("spark.sql.session.timeZone", "UTC"),
        ("spark.sql.catalog.ice", "org.apache.iceberg.spark.SparkCatalog"),
        ("spark.sql.warehouse.dir", "/somewhere/warehouse"),
    ]
    kept = effective_settings(asked, DEFAULTS.get)
    assert kept == [
        ("spark.sql.catalog.ice", "org.apache.iceberg.spark.SparkCatalog"),
        ("spark.sql.session.timeZone", "UTC"),
        ("spark.sql.shuffle.partitions", "1"),
        ("spark.sql.warehouse.dir", PLACE),
    ]
    assert effective_settings([("spark.sql.ansi.enabled", "false")], DEFAULTS.get) == [
        ("spark.sql.ansi.enabled", "false")
    ]


def test_types_take_the_repark_types_stored_form() -> None:
    struct = {
        "t": "struct",
        "fields": [
            {"name": "a", "type": INT, "nullable": False, "metadata": {}},
            {
                "name": "b",
                "type": {"t": "string", "collation": "UTF8_LCASE"},
                "nullable": True,
                "metadata": {"comment": "x", "n": 1},
            },
        ],
    }
    assert type_text(struct) == (
        '(struct (field "a" int false) (field "b" (string "UTF8_LCASE") true '
        ':metadata [(entry "comment" "x") (entry "n" (long 1))]))'
    )
    assert type_text({"t": "day_time", "start": "day", "end": "second"}) == "(day_time day second)"
    assert type_text({"t": "geometry", "srid": 4326}) == "(geometry 4326)"
    array = {"t": "array", "element": INT, "contains_null": True}
    assert value_text(array, [1, None]) == "(array (array int true) [(int 1) (null int)])"
    pairs = {"t": "map", "key": {"t": "string"}, "value": DOUBLE, "value_contains_null": False}
    assert value_text(pairs, [("k", 1.5)]) == (
        '(map (map string double false) [(entry "k" (double 1.5))])'
    )


def test_values_quote_like_the_stored_text_form() -> None:
    assert quote('a"b\\c\n\x01') == '"a\\"b\\\\c\\n\\u{1}"'
    assert value_text({"t": "binary"}, b"\x00\xff") == '(binary "00ff")'
    assert value_text({"t": "decimal", "precision": 5, "scale": 2}, -150) == "(decimal 5 2 -150)"
    assert value_text({"t": "calendar_interval"}, (1, 2, 3)) == "(calendar_interval 1 2 3)"
    with pytest.raises(UnheldValueError):
        value_text({"t": "variant"}, object())
    assert value_text({"t": "variant"}, None) == "(null variant)"


def test_a_decimal_becomes_its_exact_unscaled_integer() -> None:
    assert unscaled(decimal.Decimal("1.50"), 2) == 150
    assert unscaled(decimal.Decimal("-0.000001"), 6) == -1
    assert unscaled(decimal.Decimal("1E+2"), 0) == 100
    big = "12345678901234567890123456789012345678"
    assert unscaled(decimal.Decimal(big), 0) == int(big)
    with pytest.raises(UnheldValueError):
        unscaled(decimal.Decimal("0.125"), 2)
