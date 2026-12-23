from __future__ import annotations

import functools
import html
import json
import os
import sys
from importlib.metadata import version
from pathlib import Path

import _notebook_display_cases as cases

import repark
from repark import ReparkSession
from repark.spark.dataframe import display
from repark.spark.session import _reset_active_session_for_tests

_RECORD = Path(__file__).with_name("notebook_display_reference.json")
_CELL = "vertical-align:top;padding:8px 16px;border-top:1px solid #ccc;width:50%;"
_SCROLL = '<div style="overflow-x:auto;">'
_TYPE_LINE = '<div style="font-weight:normal;font-size:0.85em;opacity:0.7;">'
_SHOW_LABELS = display._display_type_labels_from_arrow


def first_round_types(spark_types: list[str] | None, table: object, *, style: str) -> list[str]:
    if spark_types is not None:
        return list(spark_types)
    return [str(field.type) for field in table.schema]


def type_line(page: str | None) -> list[str]:
    parts = (page or "").split(_TYPE_LINE)[1:]
    return [html.unescape(part.split("</div>", 1)[0]) for part in parts]


def render(case: cases.Case, first_round: bool = False) -> str | None:
    os.environ.pop("REPARK_DISPLAY_STYLE", None)
    _reset_active_session_for_tests()
    making = ReparkSession.builder
    for key, value in case.builder:
        making = making.config(key, value)
    session = making.getOrCreate()
    try:
        frame = session.sql(case.query) if case.door == "spark" else repark.sql(case.query)
        if case.drop:
            frame = frame.drop(*case.drop)
        if first_round:
            spark_types = case.types if case.door == "spark" else None
            display._display_type_labels_from_arrow = functools.partial(
                first_round_types, spark_types
            )
        return frame._repr_html_()
    finally:
        display._display_type_labels_from_arrow = _SHOW_LABELS
        session.stop()


def page() -> str:
    recorded = json.loads(_RECORD.read_text(encoding="utf-8"))
    chosen = {case.name: case for case in cases.CASES}
    sections = []
    for name in cases.PROOF_CASES:
        case = chosen[name]
        ours = render(case)
        theirs = recorded["cases"][name]["html"]
        if ours == theirs:
            verdict = "identical bytes"
        elif render(case, first_round=True) == theirs:
            labels = html.escape(" · ".join(type_line(ours)))
            verdict = f"identical bytes but the type line, now {labels}"
        else:
            verdict = "DIFFERENT BYTES"
        sections.append(
            f'<tr><th colspan="2" style="text-align:left;padding:16px 16px 4px;">'
            f"{html.escape(name)} ({html.escape(case.door)} door): {verdict}</th></tr>"
            f'<tr><td style="{_CELL}">{_SCROLL}{ours}</div></td>'
            f'<td style="{_CELL}">{_SCROLL}{theirs}</div></td></tr>'
        )
    title = f"RePark notebook display beside {cases.REFERENCE_REPOSITORY}"
    return (
        '<!DOCTYPE html><html><head><meta charset="utf-8">'
        f"<title>{html.escape(title)}</title></head>"
        '<body style="font-family:sans-serif;margin:24px;">'
        f"<h1>{html.escape(title)}</h1>"
        f"<p>Left: <code>DataFrame._repr_html_()</code> from RePark {version('repark')}. "
        f"Right: the reference's <code>_repr_html_</code>, recorded from "
        f"{html.escape(cases.REFERENCE_REPOSITORY)} at <code>{recorded['commit']}</code> "
        f"with pyarrow {recorded['pyarrow']}.</p>"
        '<table style="border-collapse:collapse;table-layout:fixed;width:100%;">'
        '<tr><th style="text-align:left;padding:8px 16px;">RePark</th>'
        '<th style="text-align:left;padding:8px 16px;">Reference</th></tr>'
        f"{''.join(sections)}</table></body></html>\n"
    )


if __name__ == "__main__":
    Path(sys.argv[1]).write_text(page(), encoding="utf-8")
