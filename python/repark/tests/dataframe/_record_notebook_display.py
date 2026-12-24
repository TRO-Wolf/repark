from __future__ import annotations
import __future__

import ast
import json
import subprocess
import sys
import textwrap
import types
from collections.abc import Callable, Iterator
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, cast

import _notebook_display_cases as cases
import pyarrow as pa

_EAGER = "spark.sql.repl.eagerEval."


class QueryError(Exception):
    pass


class _Conf:
    def __init__(self, settings: dict[str, str]) -> None:
        self._settings = settings

    def get(self, key: str, default: str | None = None) -> str | None:
        return self._settings.get(key, default)


class _Session:
    def __init__(self, closed: bool, settings: dict[str, str]) -> None:
        self._closed = closed
        self._session = self
        self.conf = _Conf(settings)


class _Batches:
    def __init__(self, table: pa.Table) -> None:
        self.schema = table.schema
        self._table = table

    def __enter__(self) -> _Batches:
        return self

    def __exit__(self, *exc: object) -> None:
        return None

    def __iter__(self) -> Iterator[pa.RecordBatch]:
        return iter(self._table.to_batches())


class _Frame:
    def __init__(self, table: pa.Table | None, session: _Session, error: str | None) -> None:
        self._table = table
        self._error = error
        self._session = session
        self.sparkSession = session

    def limit(self, count: int) -> _Frame:
        table = self._table
        if table is not None:
            if table.num_columns:
                table = table.slice(0, count)
            else:
                table = cases.no_columns(min(count, table.num_rows))
        return type(self)(table, self._session, self._error)

    def _result(self) -> pa.Table:
        if self._error is not None:
            raise QueryError(self._error)
        assert self._table is not None
        return self._table

    def iter_batches(self) -> _Batches:
        return _Batches(self._result())

    def toArrow(self) -> pa.Table:  # noqa: N802
        return self._result()


class _SparkFrame(_Frame):
    pass


class _NativeFrame(_Frame):
    pass


class _Named:
    def __init__(self, name: str, text: str) -> None:
        self.name = name
        self.dataType = self
        self._text = text

    def simpleString(self) -> str:  # noqa: N802
        return self._text


class _Naming:
    def __init__(self, reference: types.ModuleType, fallback: list[str], named: list[str]) -> None:
        self._reference = reference
        self._fallback = fallback
        self._named = named

    def __call__(self, schema: pa.Schema, *, read_schema: bool = False) -> list[Any]:
        fields = []
        for index, item in enumerate(schema):
            try:
                field = self._reference._from_arrow_field(item, read_schema=read_schema)
                fields.append(_Named(field.name, field.dataType.simpleString()))
            except TypeError:
                self._named.append(f"{item.name}: {self._fallback[index]}")
                fields.append(_Named(item.name, self._fallback[index]))
        return fields


def _source(checkout: Path, commit: str, path: str) -> str:
    done = subprocess.run(
        ["git", "-C", str(checkout), "show", f"{commit}:{path}"],
        check=True,
        capture_output=True,
        text=True,
    )
    return done.stdout


def _module(name: str, text: str) -> types.ModuleType:
    module = types.ModuleType(name)
    sys.modules[name] = module
    exec(compile(text, name, "exec"), module.__dict__)
    return module


def _functions(text: str, owner: str | None, names: tuple[str, ...]) -> dict[str, str]:
    tree = ast.parse(text)
    body = tree.body
    if owner is not None:
        body = next(
            node.body for node in tree.body if isinstance(node, ast.ClassDef) and node.name == owner
        )
    found = {}
    for node in body:
        if isinstance(node, ast.FunctionDef) and node.name in names:
            segment = ast.get_source_segment(text, node, padded=True)
            assert segment is not None
            found[node.name] = textwrap.dedent(segment)
    assert set(found) == set(names), (owner, names, sorted(found))
    return found


def _define(sources: dict[str, str], namespace: dict[str, Any]) -> dict[str, Any]:
    flags = __future__.annotations.compiler_flag
    for name, text in sources.items():
        exec(compile(text, name, "exec", flags=flags, dont_inherit=True), namespace)
    return namespace


def load(checkout: Path, commit: str) -> dict[str, Any]:
    texts = {path: _source(checkout, commit, path) for path in cases.REFERENCE_FILES}
    display = _module("reference_display", texts["python/qengine/_display.py"])
    spark_types = _module("reference_types", texts["python/qengine/spark/sql/types.py"])
    row = _module("reference_row", texts["python/qengine/spark/sql/row.py"])
    spark_text = texts["python/qengine/spark/sql/dataframe.py"]
    native_text = texts["python/qengine/dataframe.py"]
    spark = _define(
        {
            **_functions(spark_text, None, ("_row_converter",)),
            **_functions(spark_text, "DataFrame", ("_preview", "_repr_html_")),
        },
        {
            "pa": pa,
            "cast": cast,
            "datetime": datetime,
            "timezone": timezone,
            "Callable": Callable,
            "Row": row.Row,
            "_display": display,
            "_transport": types.SimpleNamespace(QueryError=QueryError),
            "translate_query_error": lambda error: error,
        },
    )
    native = _define(
        _functions(native_text, "DataFrame", ("_repr_html_",)),
        {"_display": display, "QueryError": QueryError},
    )
    _SparkFrame._preview = spark["_preview"]
    _SparkFrame._repr_html_ = spark["_repr_html_"]
    _NativeFrame._repr_html_ = native["_repr_html_"]
    return {"display": display, "types": spark_types, "spark": spark, "native": native}


def _reference_conf(case: cases.Case) -> dict[str, str]:
    settings = {}
    for key, value in case.builder:
        if key.startswith(_EAGER):
            settings[key] = value.strip().lower() if key.endswith("enabled") else value
    return settings


def record_case(reference: dict[str, Any], case: cases.Case) -> dict[str, Any]:
    session = _Session(case.closed, _reference_conf(case))
    table = None if case.error is not None else cases.table(case)
    named: list[str] = []
    if case.door == "spark":
        reference["spark"]["_from_arrow"] = _Naming(reference["types"], case.types or [], named)
        frame: Any = _SparkFrame(table, session, case.error)
    else:
        frame = _NativeFrame(table, session, case.error)
    entry: dict[str, Any] = {"door": case.door}
    try:
        entry["html"] = frame._repr_html_()
    except ValueError as error:
        entry["raises"] = f"{type(error).__name__}: {error}"
    if named:
        entry["types_the_reference_cannot_name"] = named
    return entry


def record(checkout: Path, commit: str) -> dict[str, Any]:
    reference = load(checkout, commit)
    resolved = subprocess.run(
        ["git", "-C", str(checkout), "rev-parse", f"{commit}^{{commit}}"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()
    return {
        "reference": cases.REFERENCE_REPOSITORY,
        "commit": resolved,
        "files": list(cases.REFERENCE_FILES),
        "pyarrow": pa.__version__,
        "cases": {case.name: record_case(reference, case) for case in cases.CASES},
    }


def main(checkout: Path, commit: str, target: Path) -> None:
    recorded = record(checkout, commit)
    target.write_text(json.dumps(recorded, indent=1, sort_keys=True, ensure_ascii=False) + "\n")


if __name__ == "__main__":
    main(Path(sys.argv[1]), sys.argv[2], Path(sys.argv[3]))
