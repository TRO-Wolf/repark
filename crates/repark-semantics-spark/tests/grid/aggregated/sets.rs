use std::collections::BTreeMap;

use repark_error::Condition;
use repark_plan_logical::{Grouping, Plan, Statement};
use repark_testkit::function_lookup::MemoryFunctions;

use crate::aggregated::{aggregated, engine_sets, left_out, set_row};
use crate::composed::{Engine, world_cells};
use crate::corpus::{World, analyzed, standin_world};
use crate::support::{GRID_TABLE, bind, every_function, parse, world};

mod grouping;
pub(crate) mod rows;

const SPARK_EXPANDS: &[(&str, &[u64])] = &[
    ("gs1.s1.groupingsets0", &[0, 1, 3]),
    ("gs1.s1.groupingsets4", &[0, 1, 2, 3]),
    ("gs1.s1.groupingsets8", &[0, 0]),
    ("gs1.s1.groupingsets12", &[0, 1]),
    ("gs1.s1.groupingsets16", &[0]),
    ("gs1.s1.groupingsets20", &[0]),
    ("gs1.s1.groupingsets24", &[0, 1]),
    ("gs1.s1.groupingsets28", &[1, 2, 3]),
    ("gs1.s1.groupingsets34", &[0, 1]),
    ("gs1.s1.groupingsets40", &[0, 1]),
    ("gs1.s1.groupingsets44", &[0, 1]),
    ("gs1.s1.groupingsets48", &[0, 1, 2, 3]),
    ("gs1.s1.groupingsets52", &[0, 0, 1, 3]),
    ("gs1.s1.groupingsets56", &[0, 1]),
    ("gs1.s1.groupingsets60", &[0, 1]),
    ("gs1.s1.groupingsets64", &[0, 1, 3]),
    ("gs1.s1.groupingsets72", &[0, 1]),
    ("gs1.s1.groupingsets98", &[0, 1]),
    ("gs1.s1.groupingsets104", &[1, 2]),
    ("gs1.s1.groupingsets108", &[0, 1, 2, 3]),
    ("gs1.s1.groupingsets112", &[0, 1, 3]),
    ("gs1.s1.groupingsets116", &[0, 3]),
    ("gs1.s1.groupingsets120", &[0, 1, 2, 3, 4, 5, 6, 7]),
    ("gs1.s1.groupingsets124", &[0, 1, 3, 7, 15]),
    ("gs1.s1.groupingsets136", &[1, 3, 2, 3, 0]),
    ("gs1.s1.groupingsets140", &[0]),
    ("gs1.s1.groupingsets144", &[0, 2]),
    ("gs1.s1.groupingsets148", &[1, 2, 3]),
    ("gs1.s1.groupingsets154", &[0, 1, 2, 3]),
    ("gs1.s1.groupingsets156", &[0, 1, 3]),
    ("gs1.s1.groupingsets160", &[0, 1]),
    ("gs1.s1.groupingsets164", &[0, 1]),
];

fn grouping_ids(statement: &Statement) -> Vec<Vec<u64>> {
    let Statement::Query(query) = statement else {
        return Vec::new();
    };
    let mut found = Vec::new();
    let mut pending: Vec<&Plan> = vec![&query.input];
    while let Some(plan) = pending.pop() {
        if let Plan::Aggregate(node) = plan
            && let Grouping::Sets { sets, .. } = &node.grouping
        {
            let width = node.keys.len();
            found.push(sets.iter().map(|set| left_out(set, width)).collect());
        }
        pending.extend(plan.inputs());
    }
    found
}

#[test]
fn a_grouping_set_expands_as_spark_expands_it_keeps_repeats_and_nulls_a_key_a_set_leaves_out() {
    let set = aggregated();
    let engine = Engine::new(&world_cells(&set));
    for (cell, wanted) in SPARK_EXPANDS {
        let answer = set.answers().iter().find(|a| a.id() == *cell).unwrap();
        let Ok(Ok(statement)) = engine.bind(answer) else {
            panic!("{cell} did not bind");
        };
        assert_eq!(grouping_ids(&statement), vec![wanted.to_vec()], "{cell}");
        let mine: Vec<bool> = statement
            .output()
            .iter()
            .map(|shown| shown.column.nullable)
            .collect();
        let spark: Vec<bool> = answer
            .columns()
            .unwrap()
            .iter()
            .map(repark_testkit::stored::Column::nullable)
            .collect();
        assert_eq!(mine, spark, "{cell}");
    }
}

fn sums(from: usize, to: usize) -> String {
    (from..to)
        .map(|at| format!("k + {at}"))
        .collect::<Vec<_>>()
        .join(", ")
}

#[test]
fn a_grouping_set_past_a_size_limit_is_refused_by_name_and_one_at_the_limit_binds() {
    let lookup = every_function();
    let world = world(&[format!("{GRID_TABLE}k INT)")]);
    let six = "k, k, k, k, k, k";
    let cases = [
        (
            format!("GROUPING SETS (({}))", sums(0, 65)),
            "more than 64 grouping keys",
        ),
        (
            format!("GROUPING SETS (({}))", sums(0, 64)),
            "an expression key",
        ),
        (
            format!("CUBE({six}), CUBE({six}), ROLLUP(k)"),
            "more than 4096 grouping sets",
        ),
        (format!("CUBE({six}), CUBE({six})"), "1:"),
    ];
    for (form, what) in &cases {
        let text = format!("SELECT 1 FROM ice.ns.t GROUP BY {form}");
        match bind(&world, &text, false, &lookup) {
            Ok(statement) => assert!(engine_sets(&statement).starts_with(what), "{text}"),
            Err(error) => {
                assert_eq!(
                    error.condition(),
                    Condition::ReparkNotSupportedYet,
                    "{text}"
                );
                let construct = format!("GROUPING SETS, ROLLUP or CUBE with {what}");
                assert_eq!(
                    error.parameter("construct"),
                    Some(construct.as_str()),
                    "{text}"
                );
            }
        }
    }
}

#[test]
fn a_grouping_set_repeated_as_the_empty_set_is_kept_as_spark_keeps_it() {
    let lookup = every_function();
    let world = world(&[format!("{GRID_TABLE}k INT)")]);
    for (text, wanted) in [
        (
            "SELECT count(*) FROM ice.ns.t GROUP BY GROUPING SETS ((), ())",
            vec![0, 0],
        ),
        (
            "SELECT k, count(*) FROM ice.ns.t GROUP BY GROUPING SETS ((k), (), ())",
            vec![0, 1, 1],
        ),
    ] {
        let statement = bind(&world, text, false, &lookup).unwrap();
        assert_eq!(grouping_ids(&statement), vec![wanted], "{text}");
    }
}

const CERTAIN_OR_FALLBACK: &[(&str, &str)] = &[
    ("GROUPING SETS ((k), (K))", "one key written in two ways"),
    (
        "GROUPING SETS ((k, v), (v, ice.ns.d.k))",
        "one key written in two ways",
    ),
    ("K WITH CUBE", "a column written in another case"),
    ("CUBE(k, V)", "a column written in another case"),
    ("ROLLUP(k), ROLLUP(v)", "2:0,1,2,3"),
    ("k, v GROUPING SETS ((v), (k))", "2:2,1"),
    ("GROUPING SETS ((k), (k))", "1:0,0"),
    ("ROLLUP(d.k, `v`)", "2:0,1,3"),
];

const EXPRESSION_KEYS: &[&str] = &[
    "SELECT count(*) FROM ice.ns.d GROUP BY GROUPING SETS ((k + v), (v))",
    "SELECT count(*) FROM ice.ns.d GROUP BY GROUPING SETS ((k + v), (k + v))",
    "SELECT count(*) FROM ice.ns.d GROUP BY ROLLUP(k, k * 2)",
    "SELECT count(*) FROM ice.ns.d GROUP BY CUBE(k * v, v * k)",
    "SELECT count(*) FROM ice.ns.d GROUP BY GROUPING SETS ((CAST(k AS BIGINT)), (v))",
    "SELECT count(*) FROM ice.ns.d GROUP BY ROLLUP(abs(k), v)",
    "SELECT count(*) FROM ice.ns.d GROUP BY ROLLUP(greatest(k, v))",
    "SELECT count(*) FROM ice.ns.d GROUP BY CUBE(k, 'x')",
    "SELECT count(*) FROM ice.ns.d GROUP BY ROLLUP(k, (SELECT 1))",
    "SELECT count(*) FROM ice.ns.d GROUP BY CUBE(rand())",
    "SELECT count(*) FROM ice.ns.d GROUP BY ROLLUP(k), k + rand()",
    "SELECT count(*) FROM ice.ns.d GROUP BY k + v, ROLLUP(k, v)",
    "SELECT count(*) FROM ice.ns.d GROUP BY GROUPING SETS ((k BETWEEN 1 AND v), (k, v))",
    "SELECT k + v AS y, count(*) FROM ice.ns.d GROUP BY ROLLUP(y)",
    "SELECT CAST(k AS BIGINT) AS y, count(*) FROM ice.ns.d GROUP BY GROUPING SETS ((y), ())",
    "SELECT abs(k) AS y, count(*) FROM ice.ns.d GROUP BY CUBE(y)",
    "SELECT k + v AS y, count(*) FROM ice.ns.d GROUP BY ROLLUP(1)",
    "SELECT count(*) FROM ice.ns.t GROUP BY ROLLUP(a.k)",
];

#[test]
fn a_grouping_set_with_any_key_that_is_not_a_column_falls_back_by_one_name() {
    let lookup = every_function();
    let world = world(&[
        "CREATE TABLE ice.ns.d (k INT, v INT)".to_string(),
        format!("{GRID_TABLE}k INT)"),
    ]);
    let wanted = "GROUPING SETS, ROLLUP or CUBE with an expression key";
    let mut wrong = Vec::new();
    for text in EXPRESSION_KEYS {
        let construct = match bind(&world, text, false, &lookup) {
            Ok(statement) => engine_sets(&statement),
            Err(error) => error
                .parameter("construct")
                .map_or_else(|| format!("{error:?}"), str::to_string),
        };
        if construct != wanted {
            wrong.push(format!("{text}: {construct}"));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[test]
fn a_grouping_set_binds_only_with_sets_that_are_certainly_sparks_and_else_falls_back() {
    let lookup = every_function();
    let world = world(&["CREATE TABLE ice.ns.d (k INT, v INT)".to_string()]);
    let aliased = [
        ("GROUPING SETS ((x), (k))", "one key written in two ways"),
        ("ROLLUP(x), k", "one key written in two ways"),
        ("GROUPING SETS ((x), (x))", "1:0,0"),
        ("ROLLUP(x)", "1:0,1"),
    ];
    let plain = CERTAIN_OR_FALLBACK.iter().map(|(form, wanted)| {
        (
            format!("SELECT count(*) FROM ice.ns.d GROUP BY {form}"),
            *wanted,
        )
    });
    let named = aliased.iter().map(|(form, wanted)| {
        (
            format!("SELECT k AS x, count(*) FROM ice.ns.d GROUP BY {form}"),
            *wanted,
        )
    });
    for (text, wanted) in plain.chain(named) {
        match bind(&world, &text, false, &lookup) {
            Ok(statement) => assert_eq!(engine_sets(&statement), wanted, "{text}"),
            Err(error) => assert_eq!(
                error.parameter("construct"),
                Some(format!("GROUPING SETS, ROLLUP or CUBE with {wanted}").as_str()),
                "{text}: {error:?}"
            ),
        }
    }
}

#[test]
fn the_judge_reports_a_cell_whose_sets_are_not_the_ids_of_sparks_expand() {
    let lookup = every_function();
    let world = world(&[format!("{GRID_TABLE}k INT)")]);
    let text = "SELECT count(*) FROM ice.ns.t GROUP BY GROUPING SETS ((k), ())";
    let statement = bind(&world, text, false, &lookup).unwrap();
    assert_eq!(set_row("gs1.s1.groupingsets40", &statement, "s1"), None);
    assert_eq!(
        set_row("a3c.k442", &statement, "corpus"),
        Some("a3c.k442\tcorpus\tbinding\tsets\t1:0,1\t2:1,1,2".to_string())
    );
}

const CORPUS_STANDINS: &[&str] = &[
    "CREATE TEMPORARY VIEW w AS SELECT * FROM VALUES (1, 2, 3, 4) AS w(a, b, c, d)",
    "CREATE TEMPORARY VIEW grouping AS SELECT * FROM VALUES (1, 2, 3, 4) AS grouping(a, b, c, d)",
    "CREATE TABLE tu (A INT, B INT, C INT) USING parquet",
    "CREATE TEMPORARY VIEW u AS SELECT * FROM VALUES (1, 2) AS u(A, B)",
];

const SPARK_BY_SPELLING: &[(&str, &str)] = &[
    (
        "SELECT a, b, c, d FROM grouping GROUP BY GROUPING SETS (a, b, c, d)",
        "4:7,11,13,14 a true, b true, c true, d true",
    ),
    (
        "SELECT a, b, count(*) FROM w GROUP BY GROUPING SETS ((a, b), (a), ())",
        "2:0,1,3 a true, b true, count(1) false",
    ),
    (
        "SELECT a + 1, count(*) FROM w GROUP BY GROUPING SETS ((a + 1), (a+1, b))",
        "an expression key",
    ),
    (
        "SELECT a, b, count(*) FROM w GROUP BY CUBE(a, b), a",
        "2:0,1,0,1 a false, b true, count(1) false",
    ),
    (
        "SELECT A, count(*) FROM w GROUP BY ROLLUP(a)",
        "a column written in another case",
    ),
    (
        "SELECT a, count(*) FROM w GROUP BY ROLLUP(`a`)",
        "1:0,1 a true, count(1) false",
    ),
    (
        "SELECT a, b, count(*) FROM w GROUP BY GROUPING SETS ((`a`, b), (a))",
        "2:0,1 a false, b true, count(1) false",
    ),
    (
        "SELECT w.a, count(*) FROM w GROUP BY ROLLUP(w.a)",
        "1:0,1 a true, count(1) false",
    ),
    (
        "SELECT a, b, count(*) FROM w GROUP BY GROUPING SETS ((w.a, b), (w.a))",
        "2:0,1 a false, b true, count(1) false",
    ),
    (
        "SELECT a, count(*) FROM w GROUP BY ROLLUP(W.a)",
        "1:0,1 a true, count(1) false",
    ),
    (
        "SELECT A, count(*) FROM tu GROUP BY ROLLUP(A)",
        "1:0,1 A true, count(1) false",
    ),
    (
        "SELECT A, count(*) FROM w GROUP BY ROLLUP(A)",
        "a column written in another case",
    ),
    (
        "SELECT a, count(*) FROM w GROUP BY ROLLUP(A)",
        "a column written in another case",
    ),
    (
        "SELECT A, b, count(*) FROM w GROUP BY GROUPING SETS ((A, b), (b))",
        "a column written in another case",
    ),
    (
        "SELECT `A`, count(*) FROM w GROUP BY ROLLUP(`A`)",
        "a column written in another case",
    ),
    (
        "SELECT a, count(*) FROM tu GROUP BY ROLLUP(a)",
        "a column written in another case",
    ),
    (
        "SELECT a, b, count(*) FROM tu GROUP BY GROUPING SETS ((a), (b))",
        "a column written in another case",
    ),
    (
        "SELECT a, b FROM tu GROUP BY GROUPING SETS ((a, b), (a), ())",
        "a column written in another case",
    ),
    (
        "SELECT a, count(*) FROM u GROUP BY CUBE(a)",
        "a column written in another case",
    ),
    (
        "SELECT a, count(*) FROM w GROUP BY GROUPING SETS ((a), (A))",
        "one key written in two ways",
    ),
    (
        "SELECT A, b, count(*) FROM w GROUP BY GROUPING SETS ((a, b), (A))",
        "one key written in two ways",
    ),
    (
        "SELECT a, b, count(*) FROM w GROUP BY GROUPING SETS ((a, b), (w.a))",
        "one key written in two ways",
    ),
    (
        "SELECT A + 1, count(*) FROM w GROUP BY ROLLUP(a)",
        "an expression over a key that is never null",
    ),
    (
        "SELECT A AS z, count(*) FROM w GROUP BY ROLLUP(a)",
        "1:0,1 z true, count(1) false",
    ),
    (
        "SELECT max(A), count(*) FROM w GROUP BY ROLLUP(a)",
        "1:0,1 max(A) true, count(1) false",
    ),
    (
        "SELECT a + 1, count(*) FROM w GROUP BY ROLLUP(A + 1)",
        "an expression key",
    ),
    (
        "SELECT w.A, count(*) FROM w GROUP BY ROLLUP(a)",
        "a column written in another case",
    ),
    (
        "SELECT a, count(*) FROM tu GROUP BY ROLLUP(A)",
        "a column written in another case",
    ),
];

fn as_the_corpus_binds(
    world: &World,
    text: &str,
    given: Option<&str>,
    lookup: &MemoryFunctions,
) -> String {
    let statement = parse(text).unwrap();
    match analyzed(&statement, &world.catalog, &world.context, lookup, given) {
        Ok(bound) => {
            let shown: Vec<String> = bound
                .output()
                .iter()
                .map(|shown| format!("{} {}", shown.name, shown.column.nullable))
                .collect();
            format!("{} {}", engine_sets(&bound), shown.join(", "))
        }
        Err(error) => error
            .parameter("construct")
            .and_then(|construct| construct.strip_prefix("GROUPING SETS, ROLLUP or CUBE with "))
            .map_or_else(|| format!("{error:?}"), str::to_string),
    }
}

#[test]
fn a_grouping_set_over_a_corpus_stand_in_is_judged_by_its_written_names_with_or_without_the_text() {
    let lookup = every_function();
    let standins: Vec<String> = CORPUS_STANDINS
        .iter()
        .map(|text| (*text).to_string())
        .collect();
    let world = standin_world(&standins, &lookup, &mut BTreeMap::new());
    let mut wrong = Vec::new();
    for (text, spark) in SPARK_BY_SPELLING {
        for given in [None, Some(*text)] {
            let mine = as_the_corpus_binds(&world, text, given, &lookup);
            if mine != *spark {
                wrong.push(format!("{text} (text {}): {mine}", given.is_some()));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}
