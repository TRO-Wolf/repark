from __future__ import annotations

from pathlib import Path

import pytest

from repark_parity.recorder import (
    aggregating,
    correlating,
    generating,
    generator,
    joining,
    sorting,
    statements,
    subquerying,
    windowing,
)
from repark_parity.recorder.cli import main
from repark_parity.recorder.form import parse_requests

DECLARED = generator.read_declared(generator.FIXTURES / "declared.tsv")


def draw_text(seed: int, count: int) -> str:
    calls = generator.draw_calls(seed, count, DECLARED)
    return generator.requests_text([(f"t.s{seed}.d{at}", call) for at, call in enumerate(calls)])


def questions(text: str) -> list[str]:
    return [request["question"] for request in parse_requests(text)]


def test_one_seed_and_count_write_the_same_bytes_twice(tmp_path: Path) -> None:
    first, second = tmp_path / "first.txt", tmp_path / "second.txt"
    assert main(["generate", "t", "7", "400", str(first)]) == 0
    assert main(["generate", "t", "7", "400", str(second)]) == 0
    assert first.read_bytes() == second.read_bytes()
    assert first.read_text(encoding="utf-8") == draw_text(7, 400)


def test_two_seeds_draw_different_calls() -> None:
    one, two = questions(draw_text(1, 400)), questions(draw_text(2, 400))
    assert sorted(one) != sorted(two)
    assert sum(1 for left, right in zip(one, two, strict=True) if left != right) > 300


def test_every_declared_name_and_count_is_drawn_in_4000_calls() -> None:
    calls = generator.draw_calls(1, 4000, DECLARED)
    drawn = {(call["name"], len(call["arguments"])) for call in calls}
    wanted = {(row["name"], count) for row in DECLARED for count in row["counts"]}
    assert wanted <= drawn
    assert len(wanted) < 4000


def test_a_request_names_its_seed_and_draw_and_parses_in_the_stored_form() -> None:
    requests = parse_requests(draw_text(3, 50))
    assert [request["id"] for request in requests] == [f"t.s3.d{at}" for at in range(50)]
    assert all(request["kind"] == "typing" and request["entry"] == "unary" for request in requests)
    assert all(request["question"].endswith(" FROM p") for request in requests)


def test_every_kind_and_every_type_is_drawn() -> None:
    calls = generator.draw_calls(1, 4000, DECLARED)
    counts = generator.tally(calls)
    assert all(counts.get(kind, 0) > 100 for kind in generator.KINDS)
    assert counts["all-literal calls"] > 100
    drawn = {argument["type"] for call in calls for argument in call["arguments"]}
    assert set(generator.TYPES) <= drawn


def test_every_type_name_builds_a_value_and_a_null() -> None:
    for name in generator.TYPES:
        shape = generator.shape_of(name)
        assert shape["value"]
        assert generator.kinds_of(name)[:1] == ["column?"]
    assert generator.shape_of("array<int?>")["value"] == "array(CAST(NULL AS INT))"
    assert generator.shape_of("struct<int,string>")["sql"] == "STRUCT<a: INT, b: STRING>"
    assert generator.shape_of("decimal(38,38)")["literal"] == "0." + "1234567890" * 3 + "12345678BD"
    assert generator.shape_of("dt:day-second")["literal"] == "INTERVAL '1 01:01:01' DAY TO SECOND"


def test_a_nullable_column_keeps_its_type_through_a_second_branch() -> None:
    call = generator.Call(
        name="array_contains",
        kind="scalar",
        arguments=[
            generator.Argument(type="array<int>", kind="column?", text=""),
            generator.Argument(type="int", kind="column", text=""),
        ],
    )
    lines = generator.request_for("t.0", call)
    assert lines[3] == (
        "setup\tCREATE TEMPORARY VIEW p AS SELECT array(1) AS c0, 1 AS c1 UNION ALL SELECT NULL, 1"
    )
    assert lines[4] == "question\tSELECT array_contains(c0, c1) FROM p"


def test_every_corpus_form_builds_one_request(tmp_path: Path) -> None:
    out = tmp_path / "forms.txt"
    assert main(["forms", "c", str(out)]) == 0
    requests = parse_requests(out.read_text(encoding="utf-8"))
    forms = (generator.FIXTURES / "corpus-forms.tsv").read_text(encoding="utf-8").splitlines()
    assert len(requests) == len(forms) - 1 == 1337
    assert requests[0]["question"] == (
        "SELECT convert_timezone('1', '1', TIMESTAMP_NTZ '2024-01-31 10:00:00') FROM p"
    )


def test_an_unknown_type_name_is_refused() -> None:
    with pytest.raises(generator.GeneratorError):
        generator.shape_of("array<nothing>")


def test_a_call_with_a_time_argument_enables_the_time_type() -> None:
    call = generator.Call(
        name="hour",
        kind="scalar",
        arguments=[generator.Argument(type="time", kind="literal", text="TIME '10:00:00'")],
    )
    lines = generator.request_for("t.1", call)
    assert lines[3] == "setting\tspark.sql.timeType.enabled\ttrue"
    assert lines[5] == "question\tSELECT hour(TIME '10:00:00') FROM p"


def test_one_seed_draws_the_same_statements_and_every_shape(tmp_path: Path) -> None:
    first, second = tmp_path / "first.txt", tmp_path / "second.txt"
    assert main(["statements", "t", "5", "300", str(first), "--world"]) == 0
    assert main(["statements", "t", "5", "300", str(second), "--world"]) == 0
    assert first.read_bytes() == second.read_bytes()
    requests = parse_requests(first.read_text(encoding="utf-8"))
    assert all(request["kind"] == "binding" for request in requests)
    drawn = statements.draw_statements(5, 300)
    assert set(statements.tally(drawn)) == set(statements.SHAPES)
    assert len(requests) == 300 + 2 * len(statements.TYPING_VALUES)


def test_two_seeds_draw_different_statements() -> None:
    one = [s["question"] for s in statements.draw_statements(2, 300)]
    two = [s["question"] for s in statements.draw_statements(3, 300)]
    assert sum(1 for left, right in zip(one, two, strict=True) if left != right) > 150


def test_every_set_operator_and_typing_value_is_drawn() -> None:
    drawn = statements.draw_statements(1, 1200)
    text = " ".join(s["question"] + " " + " ".join(s["setup"]) for s in drawn)
    assert all(f" {operator} SELECT" in text for operator in statements.SET_OPERATORS)
    assert all(value in text for value in statements.TYPING_VALUES)
    assert len(statements.TYPING_VALUES) == 47


def test_a_common_table_expression_is_read_through_an_alias() -> None:
    drawn = [s["question"] for s in statements.draw_statements(1, 1200) if s["shape"] == "cte"]
    assert any(" SELECT x.k FROM c " in text for text in drawn)
    assert any(" SELECT c.k FROM c " in text for text in drawn)
    assert any(text.endswith(" FROM c AS x") for text in drawn)


def test_a_grid_statement_reads_iceberg_and_a_pair_view_does_not() -> None:
    drawn = statements.draw_statements(1, 200)
    for statement in drawn:
        grid = statement["shape"] in ("derived", "cte")
        assert statement["iceberg"] == grid
        if statement["shape"] in ("set", "limit"):
            assert statement["setup"][1] == statements.NULLABLE_VIEW


def test_corpus_lines_are_read_once_each(tmp_path: Path) -> None:
    source = tmp_path / "corpus.txt"
    source.write_text("SELECT 1 UNION SELECT 2\nSELECT 1 UNION SELECT 2\nVALUES 1\\t2\n")
    read = statements.corpus_statements(source)
    assert [s["question"] for s in read] == ["SELECT 1 UNION SELECT 2", "VALUES 1\t2"]
    assert all(s["shape"] == "corpus" and not s["setup"] for s in read)


def test_the_sorted_family_draws_every_shape_once_per_statement_and_its_world(
    tmp_path: Path,
) -> None:
    first, second = tmp_path / "first.txt", tmp_path / "second.txt"
    for path in (first, second):
        assert (
            main(["statements", "t", "1", "400", str(path), "--world", "--family", "sorted"]) == 0
        )
    assert first.read_bytes() == second.read_bytes()
    drawn = sorting.draw_sorted(1, 400)
    assert set(statements.tally(drawn)) == set(sorting.SORT_SHAPES)
    keys = {repr((s["settings"], s["setup"], s["question"])) for s in drawn}
    assert len(keys) == 400
    requests = parse_requests(first.read_text(encoding="utf-8"))
    assert len(requests) == 400 + 2 * len(sorting.SORT_VALUES)
    text = " ".join(s["question"] for s in drawn)
    for written in ("ORDER BY ALL", "SELECT DISTINCT", "SORT BY", "UNION", "ORDER BY 0"):
        assert written in text
    assert any(s["settings"] == [(sorting.ORDINAL_KEY, "false")] for s in drawn)


def test_the_aggregated_family_draws_every_shape_and_each_function_once_a_type(
    tmp_path: Path,
) -> None:
    first, second = tmp_path / "first.txt", tmp_path / "second.txt"
    for path in (first, second):
        command = ["statements", "t", "1", "400", str(path), "--world", "--family", "aggregated"]
        assert main(command) == 0
    assert first.read_bytes() == second.read_bytes()
    drawn = aggregating.draw_aggregated(1, 400)
    assert set(statements.tally(drawn)) == set(aggregating.AGG_SHAPES)
    assert len({repr((s["settings"], s["setup"], s["question"])) for s in drawn}) == 400
    each = aggregating.each_function()
    assert len(each) == 2 * (len(aggregating.ONE_ARGUMENT) + len(aggregating.TWO_ARGUMENTS))
    requests = parse_requests(first.read_text(encoding="utf-8"))
    world = 2 * (len(sorting.SORT_VALUES) + len(aggregating.EXTRA_VALUES))
    assert len(requests) == len(each) + 400 + world
    text = " ".join(s["question"] for s in drawn)
    for written in ("GROUP BY ALL", "HAVING", "ORDER BY", "count(DISTINCT", "GROUP BY 0"):
        assert written in text
    keys = {key for s in drawn for key, _ in s["settings"]}
    assert {aggregating.ALIASES_KEY, aggregating.ORDINAL_KEY} <= keys


def test_the_joined_family_draws_every_shape_and_each_typing_value_on_both_sides(
    tmp_path: Path,
) -> None:
    first, second = tmp_path / "first.txt", tmp_path / "second.txt"
    for path in (first, second):
        command = ["statements", "t", "1", "400", str(path), "--world", "--family", "joined"]
        assert main(command) == 0
    assert first.read_bytes() == second.read_bytes()
    drawn = joining.draw_joined(1, 400)
    assert set(statements.tally(drawn)) == set(joining.JOIN_SHAPES)
    assert len({repr((s["settings"], s["setup"], s["question"])) for s in drawn}) == 400
    pairs = joining.every_type()
    assert len(pairs) == 3 * len(statements.TYPING_VALUES)
    requests = parse_requests(first.read_text(encoding="utf-8"))
    kinds = joining.every_kind()
    assert len(kinds) == 2 * (len(joining.KINDS) + 1)
    assert len(requests) == len(pairs) + 400 + len(kinds) + 2 * len(statements.TYPING_VALUES)
    text = " ".join(s["question"] for s in drawn)
    for written in ("LEFT SEMI JOIN", "FULL JOIN", "USING (", "NATURAL", "FROM p, q", "ice.ns.t"):
        assert written in text
    assert all(joining.R_VIEW in s["setup"] for s in drawn)


def test_the_windowed_family_draws_every_shape_and_each_function_twice(tmp_path: Path) -> None:
    first, second = tmp_path / "first.txt", tmp_path / "second.txt"
    for path in (first, second):
        command = ["statements", "t", "1", "300", str(path), "--world", "--family", "windowed"]
        assert main(command) == 0
    assert first.read_bytes() == second.read_bytes()
    drawn = windowing.draw_windowed(1, 300)
    assert set(statements.tally(drawn)) == set(windowing.WINDOW_SHAPES)
    assert len({repr((s["settings"], s["setup"], s["question"])) for s in drawn}) == 300
    each = windowing.each_function()
    assert len(each) == 2 * len(windowing.FUNCTIONS)
    frames = windowing.every_frame()
    assert len(frames) == 2 * len(windowing.BOUNDS) ** 2
    ranges = windowing.every_range_type()
    assert len(ranges) == len(statements.TYPING_VALUES) + 4
    checked = windowing.every_checked()
    assert len(checked) == 2 * (len(windowing.TWICE) + len(windowing.CHECKED))
    assert statements.tally(checked) == {
        "twice": 2 * len(windowing.TWICE),
        "checked": 2 * len(windowing.CHECKED),
    }
    clauses = windowing.every_clause()
    forms = len(windowing.CLAUSE_FORMS) * len(windowing.CLAUSE_CALLS)
    unwindowed = len(windowing.UNWINDOWED_FORMS) * windowing.WINDOW_ONLY
    assert len(clauses) == forms + unwindowed + len(windowing.CLAUSED)
    assert statements.tally(clauses) == {"clauses": len(clauses)}
    assert "SELECT row_number(DISTINCT a) OVER (ORDER BY a) FROM p" in {
        s["question"] for s in clauses
    }
    requests = parse_requests(first.read_text(encoding="utf-8"))
    world = 2 * len(statements.TYPING_VALUES)
    drawn_all = len(each) + 300 + len(frames) + len(ranges) + len(checked) + len(clauses)
    assert len(requests) == drawn_all + world
    text = " ".join(s["question"] for s in drawn)
    for written in ("WINDOW w AS", "QUALIFY", "RANGE BETWEEN", "PARTITION BY", "GROUP BY"):
        assert written in text


def test_the_subqueried_family_draws_every_shape_each_type_and_each_pair(tmp_path: Path) -> None:
    first, second = tmp_path / "first.txt", tmp_path / "second.txt"
    for path in (first, second):
        command = ["statements", "t", "1", "200", str(path), "--world", "--family", "subqueried"]
        assert main(command) == 0
    assert first.read_bytes() == second.read_bytes()
    drawn = subquerying.draw_subqueried(1, 200)
    assert set(statements.tally(drawn)) == set(subquerying.SUBQUERY_SHAPES)
    assert len({repr((s["settings"], s["setup"], s["question"])) for s in drawn}) == 200
    count = len(statements.TYPING_VALUES)
    assert len(subquerying.every_type()) == count
    assert len(subquerying.every_pair()) == count * count
    placed = subquerying.every_place()
    forms = len(subquerying.PLACES) + len(subquerying.SEES) + len(subquerying.SHAPES_FORMS)
    assert len(placed) == 2 * forms
    requests = parse_requests(first.read_text(encoding="utf-8"))
    assert len(requests) == 200 + len(placed) + count + count * count + 2 * count
    text = " ".join(s["question"] for s in drawn)
    for written in ("NOT IN (", "EXISTS (", "IN (SELECT", "(SELECT max(a) FROM q)"):
        assert written in text


def test_a_corpus_statement_longer_than_the_limit_is_left_out_and_keeps_its_number(
    tmp_path: Path,
) -> None:
    corpus = tmp_path / "corpus.txt"
    long_line = "SELECT " + "1 + " * 50 + "1"
    corpus.write_text(f"SELECT (SELECT 1)\n{long_line}\nSELECT 2\n", encoding="utf-8")
    out = tmp_path / "out.txt"
    command = ["statements", "t", "1", "1", str(out), "--corpus", str(corpus), "--longest", "40"]
    assert main([*command, "--family", "subqueried"]) == 0
    cells = [r["id"] for r in parse_requests(out.read_text(encoding="utf-8"))]
    assert [cell for cell in cells if ".k" in cell] == ["t.k0", "t.k2"]


def test_the_correlated_family_draws_every_shape_each_form_and_each_pair(tmp_path: Path) -> None:
    first, second = tmp_path / "first.txt", tmp_path / "second.txt"
    for path in (first, second):
        command = ["statements", "t", "1", "100", str(path), "--world", "--family", "correlated"]
        assert main(command) == 0
    assert first.read_bytes() == second.read_bytes()
    drawn = correlating.draw_correlated(1, 100)
    assert set(statements.tally(drawn)) == set(correlating.CORRELATED_SHAPES)
    assert len({repr((s["settings"], s["setup"], s["question"])) for s in drawn}) == 100
    fixed = correlating.every_form()
    pairs = correlating.every_pair()
    assert len(pairs) == 2 * len(correlating.PAIRS) * len(correlating.TYPED)
    outside = correlating.every_outside()
    assert len(outside) == 4 * len(correlating.OUTSIDE)
    assert len({repr((s["settings"], s["question"])) for s in outside}) == len(outside)
    requests = parse_requests(first.read_text(encoding="utf-8"))
    count = len(statements.TYPING_VALUES)
    assert len(requests) == 100 + len(fixed) + len(pairs) + len(outside) + 2 * count
    first_outside = next(r["id"] for r in requests if ".outside" in r["id"])
    assert first_outside == f"t.s1.outside{100 + len(fixed) + len(pairs)}"
    text = " ".join(s["question"] for s in fixed)
    for written in ("NOT EXISTS (", "NOT IN (", "LATERAL", "HAVING", "p.a['']"):
        assert written in text


def test_the_generated_family_draws_every_shape_each_function_and_each_form(tmp_path: Path) -> None:
    first, second = tmp_path / "first.txt", tmp_path / "second.txt"
    for path in (first, second):
        command = ["statements", "t", "1", "100", str(path), "--world", "--family", "generated"]
        assert main(command) == 0
    assert first.read_bytes() == second.read_bytes()
    drawn = generating.draw_generated(1, 100)
    assert set(statements.tally(drawn)) == set(generating.GENERATED_SHAPES)
    assert len({repr((s["settings"], s["setup"], s["question"])) for s in drawn}) == 100
    functions = generating.every_function()
    assert len(functions) == len(generating.FUNCTIONS) * len(generating.VALUES) * 5
    fixed = generating.every_form()
    requests = parse_requests(first.read_text(encoding="utf-8"))
    world = 2 * len(generating.VALUES)
    assert len(requests) == 100 + len(functions) + len(fixed) + world
    text = " ".join(s["question"] for s in fixed)
    for written in ("LATERAL VIEW OUTER", "FROM range(", "AS (x, y)", "LATERAL (", "->"):
        assert written in text


def test_the_structs_family_writes_each_struct_set_in_four_settings(tmp_path: Path) -> None:
    path = tmp_path / "structs.txt"
    assert main(["statements", "t", "1", "0", str(path), "--family", "structs"]) == 0
    requests = parse_requests(path.read_text(encoding="utf-8"))
    assert len(requests) == 4 * len(statements.STRUCT_SETS) == 164
    assert requests[0]["id"] == "t.s1.structs0"
    settings = {tuple(map(tuple, request["settings"])) for request in requests}
    assert len(settings) == 4
    text = " ".join(request["question"] for request in requests)
    for operator in ("UNION ALL", "UNION DISTINCT", "INTERSECT ALL", "EXCEPT ALL", " IN (SELECT"):
        assert operator in text


def test_the_widened_and_orderall_families_write_each_statement_in_four_settings(
    tmp_path: Path,
) -> None:
    families = (
        ("widened", statements.WIDENED_STRUCT_SETS, " UNION ALL "),
        ("orderall", statements.GROUPED_ORDERS_ALL, " ORDER BY ALL"),
    )
    for family, questions, written in families:
        path = tmp_path / f"{family}.txt"
        assert main(["statements", "t", "1", "0", str(path), "--family", family]) == 0
        requests = parse_requests(path.read_text(encoding="utf-8"))
        assert len(requests) == 4 * len(questions)
        assert requests[0]["id"] == f"t.s1.{family}0"
        settings = {tuple(map(tuple, request["settings"])) for request in requests}
        assert len(settings) == 4
        assert all(written in request["question"] for request in requests)


def test_the_unitforms_family_writes_each_unit_form_in_four_settings(tmp_path: Path) -> None:
    path = tmp_path / "unitforms.txt"
    assert main(["statements", "t", "1", "0", str(path), "--family", "unitforms"]) == 0
    requests = parse_requests(path.read_text(encoding="utf-8"))
    assert len(requests) == 4 * len(statements.UNIT_FORM_STATEMENTS) == 124
    assert requests[0]["id"] == "t.s1.unitforms0"
    text = " ".join(request["question"] for request in requests)
    for unit in statements.DATETIME_UNITS:
        assert f"TIMESTAMPADD({unit}, 1," in text
        assert f"TIMESTAMPDIFF({unit}, " in text
    for written in ("DATEADD(", "DATE_ADD(", "DATEDIFF(", "DATE_DIFF(", "TIMEDIFF(", "interval ("):
        assert written in text


def test_the_havingorder_family_writes_each_form_in_both_ansi_settings(tmp_path: Path) -> None:
    path = tmp_path / "havingorder.txt"
    assert main(["statements", "t", "1", "0", str(path), "--family", "havingorder"]) == 0
    requests = parse_requests(path.read_text(encoding="utf-8"))
    assert len(requests) == 2 * len(aggregating.HAVING_ORDERS) == 158
    assert requests[0]["id"] == "t.s1.havingorder0"
    settings = {tuple(map(tuple, request["settings"])) for request in requests}
    assert settings == {
        (("spark.sql.ansi.enabled", "true"),),
        (("spark.sql.ansi.enabled", "false"),),
    }
    assert all(" HAVING " in request["question"] for request in requests)


def test_the_groupingsets_family_writes_each_form_over_both_views_in_both_ansi_settings(
    tmp_path: Path,
) -> None:
    path = tmp_path / "groupingsets.txt"
    assert main(["statements", "t", "1", "0", str(path), "--family", "groupingsets"]) == 0
    requests = parse_requests(path.read_text(encoding="utf-8"))
    assert len(requests) == 4 * len(aggregating.GROUPING_SETS) == 168
    assert requests[0]["id"] == "t.s1.groupingsets0"
    assert requests[0]["question"] == "SELECT a, b, count(*) FROM p GROUP BY ROLLUP(a, b)"
    assert requests[2]["question"] == "SELECT a, b, count(*) FROM q GROUP BY ROLLUP(a, b)"
