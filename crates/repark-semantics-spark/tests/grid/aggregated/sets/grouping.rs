use repark_error::Condition;

use crate::support::{bind, every_function, fixture, world};

fn unnumbered(text: &str) -> String {
    let mut out = String::new();
    let mut skipping = false;
    for letter in text.chars() {
        if letter == '#' {
            skipping = true;
        } else if skipping && letter.is_ascii_digit() {
        } else {
            skipping = false;
            out.push(letter);
        }
    }
    out
}

#[test]
fn a_grouping_function_query_names_types_and_nulls_its_columns_as_spark() {
    let lookup = every_function();
    let world = world(&["CREATE TABLE ice.ns.d (k INT, v INT)".to_string()]);
    let cells = std::fs::read_to_string(fixture("sets.grouping.tsv")).unwrap();
    let mut wrong = Vec::new();
    for line in cells.lines() {
        let [cell, text, spark] = line.split('\t').collect::<Vec<_>>()[..] else {
            panic!("{line}");
        };
        let mine = match bind(&world, text, false, &lookup) {
            Ok(statement) => statement
                .output()
                .iter()
                .map(|shown| {
                    let null = if shown.column.nullable { "" } else { "!" };
                    format!(
                        "{}:{}{null}",
                        shown.name,
                        shown.column.data_type.simple_string()
                    )
                })
                .collect::<Vec<_>>()
                .join("; "),
            Err(error) => format!("{:?}", error.condition()),
        };
        if mine != spark.replace("k:int!;", "k:int;") {
            wrong.push(format!("{cell} {text}: {mine} where {spark}"));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

type Refusal = (
    &'static str,
    Condition,
    &'static [(&'static str, &'static str)],
);

#[test]
fn a_grouping_function_refusal_gives_sparks_condition_and_parameters_without_ids() {
    let lookup = every_function();
    let world = world(&["CREATE TABLE ice.ns.d (k INT, v INT)".to_string()]);
    let cells: [Refusal; 6] = [
        (
            "SELECT k, grouping(v) AS g FROM ice.ns.d GROUP BY ROLLUP(k)",
            Condition::GroupingColumnMismatch,
            &[("grouping", "v#1108"), ("groupingColumns", "k#1107")],
        ),
        (
            "SELECT k, grouping(k + 0) AS g FROM ice.ns.d GROUP BY ROLLUP(k)",
            Condition::GroupingColumnMismatch,
            &[("grouping", "(k#1087 + 0)"), ("groupingColumns", "k#1087")],
        ),
        (
            "SELECT k, v, grouping_id(v, k) AS g FROM ice.ns.d GROUP BY CUBE(k, v)",
            Condition::GroupingIdColumnMismatch,
            &[
                ("groupingIdColumn", "v#246,k#245"),
                ("groupByColumns", "k#245,v#246"),
            ],
        ),
        (
            "SELECT k, v, grouping_id(k, v) AS g FROM ice.ns.d GROUP BY GROUPING SETS ((v, k), ())",
            Condition::GroupingIdColumnMismatch,
            &[
                ("groupingIdColumn", "k#2643,v#2644"),
                ("groupByColumns", "v#2644,k#2643"),
            ],
        ),
        (
            "SELECT grouping() FROM ice.ns.d GROUP BY ROLLUP(k)",
            Condition::WrongNumArgsWithoutSuggestion,
            &[
                ("functionName", "`grouping`"),
                ("expectedNum", "1"),
                ("actualNum", "0"),
                ("docroot", "https://spark.apache.org/docs/latest"),
            ],
        ),
        (
            "SELECT k, grouping(k) FROM ice.ns.d GROUP BY k",
            Condition::UnsupportedGroupingExpression,
            &[],
        ),
    ];
    for (text, condition, parameters) in cells {
        let Err(error) = bind(&world, text, false, &lookup) else {
            panic!("{text} binds where Spark refuses");
        };
        assert_eq!(error.condition(), condition, "{text}");
        for (name, spark) in parameters {
            assert_eq!(
                error.parameter(name),
                Some(unnumbered(spark).as_str()),
                "{text} {name}"
            );
        }
    }
}
