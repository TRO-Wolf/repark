from __future__ import annotations

import json
from pathlib import Path

import _type_label_cases as cases
import pyarrow as pa
import pytest

from repark.spark.dataframe.plan_collapse import _display_type_labels_from_arrow
from repark.spark.dataframe.polars_cells import _DUCKDB_KEYWORDS, _arrow_pa_type_label

_RECORDED = json.loads(
    Path(__file__).with_name("type_labels_reference.json").read_text(encoding="utf-8")
)
_ENTRIES = _RECORDED["entries"]


def test_the_record_names_both_libraries_and_every_case() -> None:
    assert (_RECORDED["polars"], _RECORDED["duckdb"]) == (
        cases.POLARS_VERSION,
        cases.DUCKDB_VERSION,
    )
    assert list(_ENTRIES) == list(cases.TYPES)
    assert [entry["arrow"] for entry in _ENTRIES.values()] == [
        str(dtype) for dtype in cases.TYPES.values()
    ]


@pytest.mark.parametrize("style", ["polars", "duckdb"])
@pytest.mark.parametrize("name", list(cases.TYPES))
def test_the_label_is_the_label_the_library_prints(name: str, style: str) -> None:
    assert _arrow_pa_type_label(cases.TYPES[name], style=style) == _ENTRIES[name][style]["label"]


@pytest.mark.parametrize("style", ["polars", "duckdb"])
def test_the_show_labels_of_a_table_are_the_recorded_labels(style: str) -> None:
    table = pa.schema([pa.field(name, dtype) for name, dtype in cases.TYPES.items()]).empty_table()
    labels = _display_type_labels_from_arrow(table, style=style)
    assert labels == [entry[style]["label"] for entry in _ENTRIES.values()]


def test_duckdb_quotes_the_names_of_its_own_keywords() -> None:
    assert frozenset(_RECORDED["duckdb_keywords"]) == _DUCKDB_KEYWORDS


def test_a_label_the_library_cannot_print_comes_from_the_other_library_or_spark() -> None:
    fallbacks = {
        (name, style, hole["arrow"], hole["from"])
        for name, entry in _ENTRIES.items()
        for style in ("polars", "duckdb")
        for hole in entry[style].get("holes", [])
    }
    sources = {(style, source) for _, style, _, source in fallbacks}
    assert sources == {
        ("polars", "duckdb"),
        ("polars", "spark"),
        ("duckdb", "polars"),
        ("duckdb", "spark"),
    }
    assert all(
        arrow.startswith("decimal256(") for _, _, arrow, source in fallbacks if source == "spark"
    )
