from __future__ import annotations

import functools
import html
import io
import json
import re
from collections.abc import Iterator
from contextlib import redirect_stdout
from pathlib import Path
from typing import Any

import _notebook_display_cases as cases
import pyarrow as pa
import pytest

import repark
from repark import ReparkSession
from repark import functions as F  # noqa: N812
from repark.spark.dataframe import display
from repark.spark.session import _DISPLAY_STYLE_KEY

_RECORDED = json.loads(
    Path(__file__).with_name("notebook_display_reference.json").read_text(encoding="utf-8")
)
_TABLE = '<div style="overflow-x:auto;"><table style="border-collapse:collapse;'
_NOTICE = '<pre style="font-family:var(--jp-code-font-family,monospace);font-size:0.9em;">'
_TOP_20 = 'margin-top:4px;">only showing top 20 rows</div></div>'
_TYPE_LINE = re.compile(
    r'(<div style="font-weight:normal;font-size:0\.85em;opacity:0\.7;">)(.*?)(</div>)'
)
_WIDE = (("repark.display.max_cols", "100"),)


def _session(
    monkeypatch: pytest.MonkeyPatch, builder: tuple[tuple[str, str], ...] = ()
) -> ReparkSession:
    monkeypatch.delenv("REPARK_DISPLAY_STYLE", raising=False)
    making = ReparkSession.builder
    for key, value in builder:
        making = making.config(key, value)
    return making.getOrCreate()


def _frame(case: cases.Case, session: ReparkSession) -> Any:
    frame = session.sql(case.query) if case.door == "spark" else repark.sql(case.query)
    return frame.drop(*case.drop) if case.drop else frame


def _recorded(name: str, labels: list[str]) -> Any:
    return _with_type_line(_RECORDED["cases"][name]["html"], labels)


def _first_round_types(spark_types: list[str] | None, table: pa.Table, *, style: str) -> list[str]:
    if spark_types is not None:
        return list(spark_types)
    return [str(field.type) for field in table.schema]


def _type_texts(monkeypatch: pytest.MonkeyPatch, spark_types: list[str] | None) -> None:
    monkeypatch.setattr(
        display,
        "_display_type_labels_from_arrow",
        functools.partial(_first_round_types, spark_types),
    )


def _type_line(page: str) -> list[str]:
    return [html.unescape(match.group(2)) for match in _TYPE_LINE.finditer(page)]


def _with_type_line(page: str, labels: list[str]) -> str:
    texts = iter(labels)
    return _TYPE_LINE.sub(
        lambda match: match.group(1) + html.escape(next(texts)) + match.group(3), page
    )


def _show_type_row(rendered: str, style: str) -> list[str]:
    lines = rendered.split("\n")
    if style == "polars":
        rows = [lines[at + 1] for at, line in enumerate(lines) if line.startswith("│ ---")]
        separator = "┆"
    else:
        rows = lines[2:3] if lines[0].startswith("┌─") else []
        separator = "│"
    return [cell.strip() for row in rows for cell in row.strip("│").split(separator)]


def _wide_session_ints(frame: Any) -> tuple[int, int, int]:
    return (20, 100, 20)


def _spied(calls: list[int], value: int | None) -> int | None:
    calls.append(1)
    return None if value is None else value * 2


def _spied_frame(session: ReparkSession, calls: list[int]) -> Any:
    base = session.sql("SELECT id FROM range(25)")
    return base.withColumn("twice", F.udf(functools.partial(_spied, calls), "long")(base["id"]))


class _Bridge:
    def __init__(self, fail: bool = False) -> None:
        self.rows = 0
        self._fail = fail

    def __call__(self, batches: Iterator[pa.RecordBatch]) -> Iterator[pa.RecordBatch]:
        for batch in batches:
            for value in batch.column(0).to_pylist():
                if self._fail:
                    raise ValueError("bridge boom")
                self.rows += 1
                yield pa.record_batch([pa.array([value * 2], type=pa.int32())], names=["x"])


def _texts(frame: Any) -> tuple[str, ...]:
    printed = []
    for action in (frame.show, frame.printSchema, frame.explain):
        buffer = io.StringIO()
        with redirect_stdout(buffer):
            action()
        printed.append(buffer.getvalue())
    return (*printed, repr(frame))


def _files(root: Path) -> list[tuple[str, bytes]]:
    return sorted(
        (path.relative_to(root).as_posix(), path.read_bytes())
        for path in root.rglob("*")
        if path.is_file()
    )


def test_the_record_covers_every_case_at_the_named_commit() -> None:
    assert _RECORDED["reference"] == cases.REFERENCE_REPOSITORY
    assert _RECORDED["commit"] == cases.REFERENCE_COMMIT
    assert _RECORDED["files"] == list(cases.REFERENCE_FILES)
    assert sorted(_RECORDED["cases"]) == sorted(case.name for case in cases.CASES)
    assert set(cases.PROOF_CASES) <= set(_RECORDED["cases"])


@pytest.mark.parametrize("case", cases.CASES, ids=lambda case: case.name)
def test_the_notebook_table_is_the_reference_table(
    case: cases.Case, monkeypatch: pytest.MonkeyPatch
) -> None:
    session = _session(monkeypatch, case.builder)
    try:
        frame = _frame(case, session)
        if case.error is None:
            actual = frame.to_arrow()
            expected = cases.table(case)
            assert actual.schema.equals(expected.schema)
            assert repr(actual.to_pylist()) == repr(expected.to_pylist())
        if case.types is not None:
            assert [text for _, text in frame.dtypes] == case.types
        if case.closed:
            session.stop()
        recorded = _RECORDED["cases"][case.name]
        if "raises" in recorded:
            with pytest.raises(ValueError) as caught:
                frame._repr_html_()
            assert f"ValueError: {caught.value}" == recorded["raises"]
        else:
            with monkeypatch.context() as patch:
                _type_texts(patch, case.types if case.door == "spark" else None)
                assert frame._repr_html_() == recorded["html"]
            if recorded["html"] is not None and case.error is None and not case.closed:
                style = "duckdb" if ("repark.display.style", "duckdb") in case.builder else "polars"
                labels = display._display_type_labels_from_arrow(cases.table(case), style=style)
                assert frame._repr_html_() == _with_type_line(recorded["html"], labels)
    finally:
        session.stop()


_TYPE_LINE_RUNS = [
    (case, style)
    for case in cases.CASES
    if case.error is None
    and not case.closed
    and _RECORDED["cases"][case.name].get("html") is not None
    for style in (("polars", "duckdb") if case.door == "spark" else ("native",))
]


@pytest.mark.parametrize(
    ("case", "style"),
    _TYPE_LINE_RUNS,
    ids=[f"{case.name}-{style}" for case, style in _TYPE_LINE_RUNS],
)
def test_the_type_line_is_the_type_row_of_show(
    case: cases.Case, style: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    chosen = () if style == "native" else (("repark.display.style", style),)
    session = _session(monkeypatch, (*case.builder, *_WIDE, *chosen))
    try:
        frame = _frame(case, session)
        if style == "native":
            monkeypatch.setattr(display, "_display_session_ints", _wide_session_ints)
            rendered, _ = display._render_styled_show(frame, "polars", n=20, truncate_at=20)
        else:
            buffer = io.StringIO()
            with redirect_stdout(buffer):
                frame.show()
            rendered = buffer.getvalue()
        line = _type_line(frame._repr_html_())
        assert line == _show_type_row(rendered, "polars" if style == "native" else style)
        assert len(line) == len(case.schema)
    finally:
        session.stop()


def test_a_fresh_session_shows_the_table_on_both_doors(monkeypatch: pytest.MonkeyPatch) -> None:
    session = _session(monkeypatch)
    try:
        assert session.display_style == "polars"
        assert session.sql("SELECT id FROM range(25)")._repr_html_() == _recorded(
            "spark_rows_25", ["i64"]
        )
        assert repark.sql("SELECT * FROM range(25)")._repr_html_() == _recorded(
            "native_rows_25", ["i64"]
        )
    finally:
        session.stop()


def test_runtime_settings_switch_the_table_as_builder_settings_do(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    session = _session(monkeypatch)
    try:
        frame = session.sql("SELECT id FROM range(21)")
        session.conf.set("spark.sql.repl.eagerEval.maxNumRows", 5)
        assert frame._repr_html_() == _recorded("spark_max_rows_5", ["i64"])
        session.conf.set("spark.sql.repl.eagerEval.enabled", False)
        assert frame._repr_html_() is None
        session.conf.set("spark.sql.repl.eagerEval.enabled", "auto")
        assert frame._repr_html_() == _recorded("spark_max_rows_5", ["i64"])
        session.conf.unset("spark.sql.repl.eagerEval.maxNumRows")
        assert frame._repr_html_() == _recorded("spark_rows_21", ["i64"])
        session.conf.set("spark.sql.repl.eagerEval.truncate", 5)
        assert session.sql(cases.SPARK_CASES[0].query)._repr_html_() == _recorded(
            "spark_truncate_5", ["str"] * 9
        )
    finally:
        session.stop()


@pytest.mark.parametrize("style", ["polars", "duckdb"])
def test_styled_repr_html_follows_eager_eval_enabled(
    style: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    session = _session(monkeypatch, (("repark.display.style", style),))
    try:
        frame = session.sql("SELECT id FROM range(25)")
        session.conf.set("spark.sql.repl.eagerEval.enabled", "false")
        assert frame._repr_html_() is None
        session.conf.set("spark.sql.repl.eagerEval.enabled", "true")
        assert frame._repr_html_() == _recorded(
            "spark_rows_25", ["i64" if style == "polars" else "int64"]
        )
    finally:
        session.stop()


def test_spark_style_keeps_pyspark_table() -> None:
    session = ReparkSession.builder.config(_DISPLAY_STYLE_KEY, "spark").getOrCreate()
    try:
        frame = session.sql("SELECT 1 AS a, 'x' AS b")
        session.conf.set("spark.sql.repl.eagerEval.enabled", "true")
        html = frame._repr_html_()
        assert html is not None
        assert html.startswith("<table border='1'>")
    finally:
        session.stop()


def test_spark_style_keeps_pyspark_answers(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("REPARK_DISPLAY_STYLE", "spark")
    session = ReparkSession.builder.getOrCreate()
    try:
        frame = session.sql("SELECT 1 AS a, 'x' AS b")
        assert frame._repr_html_() is None
        session.conf.set("spark.sql.repl.eagerEval.enabled", "true")
        html = frame._repr_html_()
        assert html is not None
        assert html.startswith("<table border='1'>")
    finally:
        session.stop()
    with pytest.raises(RuntimeError, match="stopped ReparkSession"):
        frame._repr_html_()


def test_the_native_door_shows_the_table_under_every_style_setting(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("REPARK_DISPLAY_STYLE", "spark")
    assert repark.sql("SELECT * FROM range(25)")._repr_html_() == _recorded(
        "native_rows_25", ["i64"]
    )


def test_displaying_a_frame_writes_nothing(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    session = _session(monkeypatch)
    try:
        session.register_memory_catalog("mem", tmp_path)
        session.sql("CREATE NAMESPACE mem.ns")
        session.sql("CREATE TABLE mem.ns.t (id INT) USING iceberg")
        inserted = session.sql("INSERT INTO mem.ns.t VALUES (1), (2)")
        table = session.table("mem.ns.t")
        files = _files(tmp_path)
        snapshots = session.sql("SELECT snapshot_id FROM mem.ns.t.snapshots").to_arrow()
        for frame in (inserted, table, table.filter("id > 1"), table.groupBy("id").count()):
            assert frame._repr_html_().startswith(_TABLE)
        assert _files(tmp_path) == files
        assert session.sql("SELECT snapshot_id FROM mem.ns.t.snapshots").to_arrow() == snapshots
        assert table.orderBy("id").to_arrow().column("id").to_pylist() == [1, 2]
    finally:
        session.stop()


def test_displaying_a_lazy_frame_leaves_it_lazy(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[int] = []
    session = _session(monkeypatch)
    try:
        frame = _spied_frame(session, calls)
        assert calls == []
        html = frame._repr_html_()
        assert html.endswith(_TOP_20)
        assert calls
        assert frame._eager_shape is None
        assert repr(frame).startswith("lazy: 2 columns, not yet materialized")
        displayed = len(calls)
        assert len(frame.collect()) == 25
        assert len(calls) >= displayed + 25
        collected = len(calls)
        assert frame._repr_html_() == html
        assert len(calls) > collected
    finally:
        session.stop()


def test_a_cached_frame_is_shown_from_its_cache(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[int] = []
    session = _session(monkeypatch)
    try:
        expected = _spied_frame(session, []).to_arrow()
        frame = _spied_frame(session, calls).cache()
        assert frame.count() == 25
        filled = len(calls)
        html = frame._repr_html_()
        assert len(calls) == filled
        assert html.endswith(_TOP_20)
        assert frame.to_arrow() == expected
    finally:
        session.stop()


def test_displaying_a_requested_cache_fills_it_once(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[int] = []
    session = _session(monkeypatch)
    try:
        frame = _spied_frame(session, calls).cache()
        html = frame._repr_html_()
        assert html.endswith(_TOP_20)
        filled = len(calls)
        assert filled == 25
        assert frame.count() == 25
        assert frame._repr_html_() == html
        assert len(calls) == filled
    finally:
        session.stop()


def test_a_bridged_frame_is_shown_through_the_bounded_peek(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    session = _session(monkeypatch)
    try:
        bridge = _Bridge()
        frame = session.createDataFrame([(index,) for index in range(100)], "x INT").mapInArrow(
            bridge, "x INT"
        )
        html = frame._repr_html_()
        assert html.endswith(_TOP_20)
        assert "<div>x</div>" in html
        assert bridge.rows <= 21
    finally:
        session.stop()


def test_a_failing_bridge_shows_the_error_notice(monkeypatch: pytest.MonkeyPatch) -> None:
    session = _session(monkeypatch)
    try:
        frame = session.createDataFrame([(1,), (2,)], "x INT").mapInArrow(
            _Bridge(fail=True), "x INT"
        )
        html = frame._repr_html_()
        assert html.startswith(_NOTICE + "DataFrame[&lt;error&gt;: ")
        assert "bridge boom" in html
        assert html.endswith("]</pre>")
    finally:
        session.stop()


@pytest.mark.parametrize("style", ["polars", "duckdb", "spark"])
def test_show_repr_print_schema_and_explain_do_not_move(
    style: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    session = _session(monkeypatch, (("repark.display.style", style),))
    try:
        frames = (
            session.sql("SELECT id, CAST(id AS STRING) AS s FROM range(25)"),
            repark.sql("SELECT * FROM range(25)"),
        )
        for frame in frames:
            before = _texts(frame)
            frame._repr_html_()
            assert _texts(frame) == before
    finally:
        session.stop()
