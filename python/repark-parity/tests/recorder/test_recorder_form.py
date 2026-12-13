from __future__ import annotations

import pytest

from repark_parity.recorder.cli import check_binding, merge
from repark_parity.recorder.form import (
    FormError,
    blocks,
    check_answer,
    digest,
    escape,
    line,
    parse_requests,
    request_lines,
    seal,
    stable_lines,
    unescape,
)
from repark_parity.recorder.provenance import provenance_lines

REQUEST = (
    "cell\tr1\nkind\trows\nsetting\tspark.sql.ansi.enabled\tfalse\nquestion\tSELECT 1 AS a\nend\n"
)


def answer_for(text: str, recorded: str, body: list[str]) -> list[str]:
    request = parse_requests(text)[0]
    head = provenance_lines(
        request, "4.1.2", None, [("spark.sql.session.timeZone", "UTC")], recorded
    )
    return seal(head + request_lines(request), body)


def test_escape_round_trips_and_matches_the_rust_rules() -> None:
    value = "a\\b\tc\nd\re é"
    assert escape(value) == "a\\\\b\\tc\\nd\\re é"
    assert unescape(escape(value)) == value
    with pytest.raises(FormError):
        unescape("bad\\x")
    with pytest.raises(FormError):
        unescape("raw\ttab")


def test_a_request_keeps_its_fields_and_digest() -> None:
    request = parse_requests(REQUEST)[0]
    assert request["kind"] == "rows"
    assert request["settings"] == [("spark.sql.ansi.enabled", "false")]
    assert request["digest"] == digest(REQUEST.split("\n")[:-1])
    assert line("question", "a\tb") == "question\ta\\tb"


@pytest.mark.parametrize(
    "text",
    [
        "cell\tx\nkind\tnope\nquestion\tq\nend\n",
        "cell\tx\nkind\tverdict\nquestion\tq\nend\n",
        "cell\tx\nkind\trows\nentry\ttype\nquestion\tq\nend\n",
        "cell\tx\nkind\ttable\nquestion\tq\nend\n",
        "cell\tx\nkind\trows\nquestion\tq\nread\tt\nend\n",
        "cell\tx\nquestion\tq\nkind\trows\nend\n",
        "cell\tx\nkind\trows\nquestion\tq\nquestion\tq\nend\n",
        "cell\tx\nkind\trows\nquestion\tq\n",
        "cell\tx\nkind\trows\nquestion\tq\nend",
        "cell\tx\nkind\trows\nquestion\tq\nend\ncell\tx\nkind\trows\nquestion\tq\nend\n",
    ],
)
def test_a_malformed_request_is_refused(text: str) -> None:
    with pytest.raises(FormError):
        parse_requests(text)


def test_a_sealed_answer_checks_and_any_edit_fails() -> None:
    block = answer_for(REQUEST, "2026-12-07T00:00:00Z", [line("outcome", "answered")])
    assert check_answer(block) == "r1"
    edited = [raw.replace("4.1.2", "4.1.3") for raw in block]
    with pytest.raises(FormError, match="r1"):
        check_answer(edited)
    with pytest.raises(FormError, match="no digest"):
        check_answer([raw for raw in block if not raw.startswith("digest")])


def test_binding_finds_a_stale_a_missing_and_an_orphan_answer() -> None:
    requests = parse_requests(REQUEST)
    block = answer_for(REQUEST, "2026-12-07T00:00:00Z", [line("outcome", "answered")])
    assert check_binding(requests, {"r1": block}) == []
    changed = parse_requests(REQUEST.replace("SELECT 1", "SELECT 2"))
    assert "another request" in check_binding(changed, {"r1": block})[0]
    assert "no answer" in check_binding(requests, {})[0]
    assert "no request" in check_binding([], {"r1": block})[0]


def test_an_unchanged_answer_keeps_its_stored_bytes_and_a_change_is_loud(
    capsys: pytest.CaptureFixture[str],
) -> None:
    requests = parse_requests(REQUEST)
    old = answer_for(REQUEST, "2026-12-07T00:00:00Z", [line("outcome", "answered")])
    same = answer_for(REQUEST, "2026-12-08T00:00:00Z", [line("outcome", "answered")])
    kept, renewed, changed = merge(requests, {"r1": old}, {"r1": same}, replace=False)
    assert (kept, renewed, changed) == ([old], [old], 0)
    assert stable_lines(old) == stable_lines(same)
    moved = answer_for(REQUEST, "2026-12-08T00:00:00Z", [line("outcome", "refused")])
    kept, renewed, changed = merge(requests, {"r1": old}, {"r1": moved}, replace=False)
    assert (kept, renewed, changed) == ([old], [moved], 1)
    shown = capsys.readouterr().err
    assert "-outcome\tanswered" in shown and "+outcome\trefused" in shown
    kept, _, _ = merge(requests, {"r1": old}, {"r1": moved}, replace=True)
    assert kept == [moved]


def test_blocks_split_on_line_feeds_only() -> None:
    text = "cell\ta" + chr(0x2028) + "b\nkind\trows\nquestion\tq\x0cr\nend\n"
    assert [len(block) for block in blocks(text)] == [4]
