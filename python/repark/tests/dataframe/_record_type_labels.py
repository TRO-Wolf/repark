from __future__ import annotations

import io
import json
import sys
from collections.abc import Callable
from contextlib import redirect_stdout
from pathlib import Path
from typing import Any

import _type_label_cases as cases
import duckdb
import polars as pl
import pyarrow as pa
import pyarrow.types as pat

_STAND_IN_PRECISION = 37
_STAND_IN_SCALE = 20


def _column(dtype: pa.DataType) -> pa.Table:
    return pa.table({"c": pa.array([None], type=dtype)})


def polars_print(dtype: pa.DataType) -> str:
    frame = pl.from_arrow(_column(dtype))
    with pl.Config(tbl_width_chars=65000, fmt_str_lengths=1000):
        lines = str(frame).split("\n")
    marker = next(index for index, line in enumerate(lines) if line.strip("│ ") == "---")
    printed = lines[marker + 1].strip("│ ")
    if printed != frame.dtypes[0]._string_repr():
        raise SystemExit(f"polars header {printed!r} is not its dtype text for {dtype}")
    return printed


def duckdb_print(dtype: pa.DataType) -> str:
    relation = duckdb.from_arrow(_column(dtype))
    buffer = io.StringIO()
    with redirect_stdout(buffer):
        relation.show(max_width=100000, max_col_width=100000)
    return buffer.getvalue().split("\n")[2].strip("│ ")


_PRINTERS: dict[str, Callable[[pa.DataType], str]] = {
    "polars": polars_print,
    "duckdb": duckdb_print,
}
_OTHER = {"polars": "duckdb", "duckdb": "polars"}


def attempt(library: str, dtype: pa.DataType) -> tuple[str | None, str | None]:
    try:
        return _PRINTERS[library](dtype), None
    except (KeyboardInterrupt, SystemExit):
        raise
    except BaseException as error:
        return None, f"{type(error).__name__}: {str(error).splitlines()[0][:160]}"


def _nested(dtype: pa.DataType) -> bool:
    return (
        pat.is_list(dtype)
        or pat.is_large_list(dtype)
        or pat.is_list_view(dtype)
        or pat.is_large_list_view(dtype)
        or pat.is_fixed_size_list(dtype)
        or pat.is_struct(dtype)
        or pat.is_map(dtype)
    )


def equivalent(library: str, dtype: pa.DataType, in_struct: bool) -> pa.DataType:
    if pat.is_decimal(dtype) and dtype.precision <= 38:
        return pa.decimal128(dtype.precision, dtype.scale)
    if library == "polars" and in_struct and pat.is_dictionary(dtype):
        return dtype.value_type
    return dtype


def spark_name(dtype: pa.DataType) -> str:
    if pat.is_decimal(dtype):
        return f"decimal({dtype.precision},{dtype.scale})"
    raise SystemExit(f"no library and no Spark name for {dtype}")


class Preparation:
    def __init__(self, library: str) -> None:
        self.library = library
        self.holes: list[dict[str, str]] = []

    def leaf(self, dtype: pa.DataType, in_struct: bool) -> pa.DataType:
        loadable = equivalent(self.library, dtype, in_struct)
        if attempt(self.library, loadable)[1] is None:
            return loadable
        other = _OTHER[self.library]
        label, _ = attempt(other, equivalent(other, dtype, False))
        source = other
        if label is None:
            label, source = spark_name(dtype), "spark"
        scale = _STAND_IN_SCALE + len(self.holes)
        self.holes.append(
            {
                "arrow": str(dtype),
                "error": str(attempt(self.library, loadable)[1]),
                "label": label,
                "from": source,
                "stand_in": str(pa.decimal128(_STAND_IN_PRECISION, scale)),
            }
        )
        return pa.decimal128(_STAND_IN_PRECISION, scale)

    def prepare(self, dtype: pa.DataType, in_struct: bool = False) -> pa.DataType:
        if not _nested(dtype):
            return self.leaf(dtype, in_struct)
        if pat.is_struct(dtype):
            return pa.struct([field.with_type(self.prepare(field.type, True)) for field in dtype])
        if pat.is_map(dtype):
            return pa.map_(
                self.prepare(dtype.key_type),
                dtype.item_field.with_type(self.prepare(dtype.item_type)),
            )
        value = dtype.value_field.with_type(self.prepare(dtype.value_type))
        if pat.is_fixed_size_list(dtype):
            return pa.list_(value, dtype.list_size)
        if pat.is_large_list(dtype) or pat.is_large_list_view(dtype):
            if self.library == "polars" or pat.is_large_list(dtype):
                return pa.large_list(value)
            return pa.large_list_view(value)
        if self.library == "polars" or pat.is_list(dtype):
            return pa.list_(value)
        return pa.list_view(value)

    def label(self, printed: str) -> str:
        for hole in self.holes:
            scale = hole["stand_in"].split(", ")[1].rstrip(")")
            token = (
                f"decimal[{_STAND_IN_PRECISION},{scale}]"
                if self.library == "polars"
                else f"decimal({_STAND_IN_PRECISION},{scale})"
            )
            printed = printed.replace(token, hole["label"])
        return printed


def record_entry(dtype: pa.DataType) -> dict[str, Any]:
    entry: dict[str, Any] = {"arrow": str(dtype)}
    for library in ("polars", "duckdb"):
        printed, error = attempt(library, dtype)
        if printed is not None:
            entry[library] = {"label": printed}
            continue
        preparation = Preparation(library)
        loaded_as = preparation.prepare(dtype)
        shown, failure = attempt(library, loaded_as)
        if shown is None:
            raise SystemExit(f"{library} cannot load {loaded_as} for {dtype}: {failure}")
        entry[library] = {
            "label": preparation.label(shown),
            "error": error,
            "loaded_as": str(loaded_as),
            "printed": shown,
            "holes": preparation.holes,
        }
    return entry


def record() -> dict[str, Any]:
    if (pl.__version__, duckdb.__version__) != (cases.POLARS_VERSION, cases.DUCKDB_VERSION):
        raise SystemExit(
            f"run with polars {cases.POLARS_VERSION} and duckdb {cases.DUCKDB_VERSION}"
        )
    keywords = duckdb.sql("SELECT DISTINCT keyword_name FROM duckdb_keywords() ORDER BY 1")
    return {
        "polars": pl.__version__,
        "duckdb": duckdb.__version__,
        "pyarrow": pa.__version__,
        "duckdb_keywords": [row[0] for row in keywords.fetchall()],
        "entries": {name: record_entry(dtype) for name, dtype in cases.TYPES.items()},
    }


def main(target: Path) -> None:
    recorded = record()
    target.write_text(json.dumps(recorded, indent=1, ensure_ascii=False) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main(Path(sys.argv[1]))
