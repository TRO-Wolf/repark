from __future__ import annotations

import math
from pathlib import Path
from typing import Any

import pytest

from repark_parity.icematrix.runner import encode_answer, norm
from repark_parity.icematrix.verdict import build_matrix, check_bound, classify, matrix_row

REGISTRY = {
    "ROW-OPEN-1": ("OPEN", "an open row"),
    "ROW-FIXED-1": ("FIXED", "a fixed row"),
    "ROW-DECL-1": ("DECLARED", "a declared row"),
}
JAVA_UUID = "24d1256f-c15f-4fa3-a7c8-4a279fd91158"
OTHER_UUID = "20e0738c-146f-41d8-ba78-6052bcfaa2a5"


def ok(**obs: Any) -> dict[str, Any]:
    return {"status": "ok", "obs": obs}


def refused(message: str) -> dict[str, Any]:
    return {"status": "error", "error": {"type": "AnalysisException", "msg": message}, "obs": {}}


def cell(cid: str = "C", reg: tuple[str, ...] = ()) -> dict[str, Any]:
    return {"id": cid, "family": "read", "group": "READ", "title": "t", "v": 2, "reg": list(reg)}


@pytest.mark.parametrize(
    ("spark", "repark", "hints", "expected"),
    [
        (ok(rows=[1]), ok(rows=[1]), (), ("EQUAL", "")),
        (
            ok(rows=[1], **{"layout.snapshots": [1]}),
            ok(rows=[1], **{"layout.snapshots": [2]}),
            (),
            ("EQUAL", "layout-only: layout.snapshots"),
        ),
        (ok(rows=[1]), ok(rows=[2]), (), ("DIFFERENT", "obs differ: rows")),
        (refused("no"), ok(rows=[1]), (), ("DIFFERENT", "repark accepts what Spark refuses")),
        (refused("no"), refused("no"), (), ("SPARK-CANNOT", "both refuse")),
        (None, ok(rows=[1]), (), ("NOT-MEASURED", "spark missing")),
        (ok(rows=[1]), None, (), ("NOT-MEASURED", "repark missing")),
        (ok(), refused("blocked: ROW-OPEN-1"), (), ("REFUSED-REGISTERED", "ROW-OPEN-1")),
        (ok(), refused("refused"), ("ROW-DECL-1",), ("REFUSED-REGISTERED", "ROW-DECL-1")),
        (
            ok(),
            refused("refused"),
            ("ROW-FIXED-1",),
            ("REFUSED-UNREGISTERED", "hint ROW-FIXED-1 (FIXED)"),
        ),
        (ok(), refused("refused"), ("NOT-A-ROW-9",), ("REFUSED-UNREGISTERED", "")),
        (ok(), refused("[PARSE_SYNTAX_ERROR] Syntax error at 'x'"), (), ("NOT-PARSED", "")),
        (
            ok(),
            refused("[PARSE_SYNTAX_ERROR] at 'x' ROW-OPEN-1"),
            (),
            ("NOT-PARSED", "ROW-OPEN-1"),
        ),
        (ok(), refused("ParseException: this is not supported"), (), ("REFUSED-UNREGISTERED", "")),
    ],
)
def test_each_verdict_on_made_up_answers(spark, repark, hints, expected) -> None:
    assert classify("C", spark, repark, hints, {}, REGISTRY) == expected


def test_a_verdict_override_wins_over_the_answers() -> None:
    overrides = {"C": {"verdict": "SPARK-CANNOT", "why": "Spark cannot declare it"}}
    assert classify("C", ok(rows=[1]), ok(rows=[2]), (), overrides, REGISTRY) == (
        "SPARK-CANNOT",
        "Spark cannot declare it",
    )
    assert classify("D", ok(rows=[1]), ok(rows=[2]), (), overrides, REGISTRY)[0] == "DIFFERENT"


@pytest.mark.parametrize(
    ("rules", "spark_obs", "repark_obs", "unlike_obs"),
    [
        (
            {"out.rows": ["snapshot_ref"], "staged": ["snapshot_ref"]},
            {
                "out.rows": [[8904112443147844626, 8904112443147844626]],
                "staged": [[8904112443147844626]],
            },
            {"out.rows": [["S3", "S3"]], "staged": [["S3"]]},
            {"out.rows": [["S3", "S3"]], "staged": [["S4"]]},
        ),
        (
            {"out.rows": ["stats_file"]},
            {"out.rows": [[f"<wh>/ns/t/metadata/2596545206281803208-{JAVA_UUID}.stats"]]},
            {"out.rows": [[f"<wh>/ns/t/metadata/6435108292144488418-{OTHER_UUID}.stats"]]},
            {"out.rows": [[f"<wh>/ns/u/metadata/6435108292144488418-{OTHER_UUID}.stats"]]},
        ),
        (
            {"out.rows": ["staging_id"]},
            {
                "out.rows": [
                    ["v4", f"<wh>/ns/t/metadata/copy-table-staging-{JAVA_UUID}/file-list", 3]
                ]
            },
            {
                "out.rows": [
                    [
                        "v4",
                        "<wh>/ns/t/metadata/copy-table-staging-18efbe745247acc2-15b76e/file-list",
                        3,
                    ]
                ]
            },
            {
                "out.rows": [
                    [
                        "v4",
                        "<wh>/ns/t/metadata/copy-table-staging-18efbe745247acc2-15b76e/file-list",
                        4,
                    ]
                ]
            },
        ),
        (
            {"out.rows": ["epoch_ms_rank:1"]},
            {"out.rows": [["S0", 1796864278809], ["S1", 1796864278906]]},
            {"out.rows": [["S0", 1789783816782], ["S1", 1789783816889]]},
            {"out.rows": [["S0", 1789783816889], ["S1", 1789783816782]]},
        ),
        (
            {"md.snapshots": ["commit_order"]},
            {"md.snapshots": [{"added-records": "2"}, {"added-records": "1"}]},
            {"md.snapshots": [{"added-records": "1"}, {"added-records": "2"}]},
            {"md.snapshots": [{"added-records": "1"}, {"added-records": "3"}]},
        ),
        (
            {"lineage": ["row_id_unordered"]},
            {"lineage": [[101, "a", 4, 3], [102, "b", 5, 3]]},
            {"lineage": [[101, "a", 5, 3], [102, "b", 4, 3]]},
            {"lineage": [[101, "a", 5, 3], [102, "b", 6, 3]]},
        ),
    ],
)
def test_each_normalise_rule_absorbs_only_its_difference(
    rules, spark_obs, repark_obs, unlike_obs
) -> None:
    overrides = {"C": {"normalise": rules, "why": "ruled"}}
    assert classify("C", ok(**spark_obs), ok(**repark_obs), (), {}, REGISTRY)[0] == "DIFFERENT"
    assert classify("C", ok(**spark_obs), ok(**repark_obs), (), overrides, REGISTRY) == (
        "EQUAL",
        "",
    )
    assert (
        classify("C", ok(**spark_obs), ok(**unlike_obs), (), overrides, REGISTRY)[0] == "DIFFERENT"
    )


def test_an_unknown_normalise_rule_fails() -> None:
    overrides = {"C": {"normalise": {"rows": ["sideways"]}, "why": "x"}}
    with pytest.raises(ValueError, match="unknown normalise rule"):
        classify("C", ok(rows=[1]), ok(rows=[2]), (), overrides, REGISTRY)


def test_a_matrix_row_carries_the_difference_and_the_override_note() -> None:
    row = matrix_row(cell(), ok(rows=[1], same=[0]), ok(rows=[2], same=[0]), {}, REGISTRY)
    assert row["verdict"] == "DIFFERENT"
    assert row["diff"] == {"rows": {"spark": [1], "repark": [2]}}
    noted = matrix_row(
        cell(), ok(rows=[1]), ok(rows=[1]), {"C": {"normalise": {}, "why": "w"}}, REGISTRY
    )
    assert noted["note"] == "w"
    refusal = matrix_row(cell(), ok(), refused("x"), {}, REGISTRY)
    assert refusal["repark"] == "ERR AnalysisException:  x"


def test_build_matrix_counts_by_verdict_and_family() -> None:
    cells = [cell("A"), cell("B"), {**cell("C"), "family": "proc"}]
    spark = {"A": ok(r=1), "B": refused("n"), "C": ok(r=1)}
    repark = {"A": ok(r=1), "B": refused("n"), "C": ok(r=2)}
    matrix = build_matrix(cells, spark, repark, {}, REGISTRY, {"date": "d"})
    assert matrix["counts"] == {"EQUAL": 1, "DIFFERENT": 1, "SPARK-CANNOT": 1}
    assert matrix["by_family"] == {
        "proc": {"DIFFERENT": 1},
        "read": {"EQUAL": 1, "SPARK-CANNOT": 1},
    }


def test_answers_from_another_engine_or_source_are_refused() -> None:
    cells = [cell("A")]
    good = {"A": {**ok(), "engine": "spark", "source_sha256": "abc"}}
    check_bound(cells, good, {"read": "abc"}, "spark")
    with pytest.raises(ValueError, match="another read source"):
        check_bound(cells, good, {"read": "def"}, "spark")
    with pytest.raises(ValueError, match="expected 'repark'"):
        check_bound(cells, good, {"read": "abc"}, "repark")
    with pytest.raises(ValueError, match="names no cell"):
        check_bound(cells, {"Z": good["A"]}, {"read": "abc"}, "spark")


def test_norm_and_encoding_hide_the_warehouse_root(tmp_path: Path) -> None:
    assert norm(math.nan) == "NaN"
    assert norm(b"\x01\xff") == "0x01ff"
    assert norm({"b": 2, "a": 1}) == [["a", 1], ["b", 2]]
    line = encode_answer({"msg": f"missing {tmp_path}/hc/ns/t", "id": "A"}, tmp_path)
    assert line == '{"id": "A", "msg": "missing <wh>/hc/ns/t"}'
