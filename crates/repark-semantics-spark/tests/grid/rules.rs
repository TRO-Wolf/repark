use repark_error::Condition;
use repark_plan_logical::{Expr, Plan, ProjectItem, Statement};
use repark_semantics_spark::{OUTPUT_CELLS, SPARK_NAMES};
use repark_types::DataType;

use crate::support::{GRID_TABLE, answers, bind, every_function, functions, is_not_yet, world};
use crate::{Tally, judge};

fn cell(question: &str, case_sensitive: bool) -> String {
    let set = answers();
    let wanted = if case_sensitive { "b.cs." } else { "b.ci." };
    set.answers()
        .iter()
        .find(|answer| answer.id().starts_with(wanted) && answer.request().question() == question)
        .map_or_else(
            || panic!("no recorded cell asks {question}"),
            |answer| answer.id().to_string(),
        )
}

fn tally(ids: &[String]) -> Tally {
    let set = answers();
    let mut tally = Tally::default();
    for id in ids {
        judge(set.get(id).unwrap(), &mut tally, false);
    }
    assert!(tally.off.is_empty(), "{}", tally.off.join("\n"));
    tally
}

fn agrees(ids: &[String]) {
    let tally = tally(ids);
    assert!(tally.not_yet.is_empty(), "{:?}", tally.not_yet);
    assert_eq!(tally.equal + tally.refused_equal, ids.len());
}

#[test]
fn r3_a_qualifier_matches_the_last_parts_of_the_full_name() {
    agrees(&[
        cell("SELECT t.k FROM ice.ns.t", false),
        cell("SELECT ns.t.k FROM ice.ns.t", false),
        cell("SELECT t.k FROM t", false),
    ]);
}

#[test]
fn r5_a_trailing_path_is_never_offered_to_a_qualifier() {
    agrees(&[
        cell("SELECT st.t.k FROM ice.ns.t", false),
        cell("SELECT a.t.k FROM ice.ns.t", false),
        cell("SELECT st.x FROM ice.ns.t AS st", false),
    ]);
}

#[test]
fn r6_an_alias_hides_the_table_name() {
    agrees(&[
        cell("SELECT ice.ns.t.k FROM ice.ns.t AS q", false),
        cell("SELECT t.k FROM ice.ns.t AS q", false),
        "g.ci.9294".to_string(),
        "g.ci.9298".to_string(),
    ]);
}

#[test]
fn a_case_sensitive_setting_compares_names_exactly() {
    agrees(&[
        cell("SELECT T.k FROM ice.ns.t", true),
        cell("SELECT K FROM ice.ns.t", true),
        cell("SELECT ICE.NS.T.k FROM ice.ns.t", true),
        cell("SELECT T.k FROM ice.ns.t", false),
    ]);
}

#[test]
fn a_star_never_expands_hidden_columns() {
    agrees(&[
        cell("SELECT * FROM ice.ns.t", false),
        cell("SELECT t.* FROM ice.ns.t", false),
    ]);
    let setup = vec![
        "CREATE NAMESPACE ice.ns".to_string(),
        format!("{GRID_TABLE}k INT) USING iceberg"),
    ];
    let world = world(&setup);
    let found = bind(&world, "SELECT _file FROM ice.ns.t", false, &functions());
    assert!(
        found.as_ref().err().is_some_and(is_not_yet),
        "{:?}",
        found.err()
    );
}

fn scan_ids(statement: &Statement) -> Vec<u64> {
    let Statement::Query(query) = statement else {
        panic!("a query");
    };
    let Plan::Project(project) = &query.input else {
        panic!("a projection");
    };
    let mut input = project.input.as_ref();
    while let Plan::Filter(filter) = input {
        input = filter.input.as_ref();
    }
    let Plan::Scan(scan) = input else {
        panic!("a scan");
    };
    scan.columns
        .iter()
        .map(|read| read.column.id.get())
        .collect()
}

#[test]
fn ids_are_minted_in_column_order_and_the_plan_is_the_same_twice() {
    let setup = vec![
        "CREATE NAMESPACE ice.ns".to_string(),
        format!("{GRID_TABLE}k INT) USING iceberg"),
    ];
    let world = world(&setup);
    let lookup = functions();
    let text = "SELECT st.y, *, m['x'] AS mx, st.x FROM ice.ns.t WHERE k > 1";
    let first = bind(&world, text, false, &lookup).unwrap();
    let second = bind(&world, text, false, &lookup).unwrap();
    assert_eq!(scan_ids(&first), (1..=10).collect::<Vec<u64>>());
    assert_eq!(first.to_text().unwrap(), second.to_text().unwrap());
    let Statement::Query(query) = &first else {
        panic!("a query");
    };
    let ids: Vec<u64> = query.columns.iter().map(|column| column.id.get()).collect();
    assert_eq!(ids, vec![16, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 17, 18]);
}

#[test]
fn every_rule_row_cites_a_recorded_cell_that_agrees() {
    let mut ids: Vec<String> = Vec::new();
    for cells in [
        SPARK_NAMES.literal_functions.cells,
        SPARK_NAMES.lateral_aliases.cells,
        SPARK_NAMES.order.cells,
        SPARK_NAMES.qualifier_match.cells,
        SPARK_NAMES.on_failure.cells,
        SPARK_NAMES.qualifiers.cells,
        SPARK_NAMES.steps.cells,
        SPARK_NAMES.star.cells,
    ] {
        ids.extend(cells.iter().map(|id| (*id).to_string()));
    }
    ids.extend(OUTPUT_CELLS.iter().map(|(_, id)| (*id).to_string()));
    ids.retain(|id| !crate::composed::SETS.iter().any(|set| id.starts_with(set)));
    let found = tally(&ids);
    let reported: Vec<&String> = found.not_yet.keys().collect();
    assert_eq!(
        reported,
        [
            "a lateral column alias",
            "the function current_date, which the function lookup does not hold",
            "the metadata column _file"
        ]
    );
    let mut lists = vec![
        SPARK_NAMES.literal_functions.cells,
        SPARK_NAMES.lateral_aliases.cells,
    ];
    lists.push(SPARK_NAMES.order.cells);
    assert!(lists.iter().all(|cells| !cells.is_empty()));
}

fn later_side_cast(statement: &Statement) -> (DataType, DataType) {
    let Statement::Query(query) = statement else {
        panic!("a query");
    };
    let Plan::SetOperation(node) = &query.input else {
        panic!("a set operation");
    };
    let Some(Plan::Project(project)) = node.inputs.get(1) else {
        panic!("a projection over the later side");
    };
    let Some(ProjectItem::Define(defined)) = project.items.first() else {
        panic!("a defined column");
    };
    let Expr::Cast(cast) = &defined.value else {
        panic!("a cast");
    };
    (cast.data_type.clone(), node.columns[0].data_type.clone())
}

fn first_field(data_type: &DataType) -> (String, bool) {
    let DataType::Struct(fields) = data_type else {
        panic!("a struct");
    };
    (fields[0].name().to_string(), fields[0].nullable())
}

#[test]
fn a_later_set_side_cast_only_for_name_case_never_narrows_its_nullability() {
    let world = world(&[]);
    let lookup = every_function();
    for operator in ["INTERSECT", "EXCEPT"] {
        let text = format!(
            "SELECT named_struct('a', 0) AS c {operator} SELECT named_struct('A', CAST(NULL AS INT)) AS c"
        );
        let bound = bind(&world, &text, false, &lookup).unwrap();
        let (cast, output) = later_side_cast(&bound);
        assert_eq!(first_field(&cast), ("a".to_string(), true), "{operator}");
        assert_eq!(first_field(&output), ("a".to_string(), false), "{operator}");
    }
}

#[test]
fn a_union_of_structs_named_apart_keeps_the_first_names_and_casts_no_side() {
    let world = world(&[]);
    let lookup = every_function();
    for later in [
        "named_struct('b', 3, 'a', 4)",
        "named_struct('c', 3, 'd', 4)",
    ] {
        for sensitive in [false, true] {
            let text = format!("SELECT named_struct('a', 1, 'b', 2) AS s UNION ALL SELECT {later}");
            let bound = bind(&world, &text, sensitive, &lookup).unwrap();
            let Statement::Query(query) = &bound else {
                panic!("a query");
            };
            let Plan::SetOperation(node) = &query.input else {
                panic!("a set operation");
            };
            for input in &node.inputs {
                let Plan::Project(project) = input else {
                    panic!("a projection");
                };
                let Some(ProjectItem::Define(defined)) = project.items.first() else {
                    panic!("a defined column");
                };
                assert!(!matches!(defined.value, Expr::Cast(_)), "{text}");
            }
            let output = &node.columns[0].data_type;
            assert_eq!(first_field(output), ("a".to_string(), false), "{text}");
            for operator in ["INTERSECT", "EXCEPT"] {
                let refused = text.replace("UNION ALL", operator);
                let error = bind(&world, &refused, sensitive, &lookup).unwrap_err();
                assert_eq!(
                    error.condition(),
                    Condition::IncompatibleColumnType,
                    "{refused}"
                );
            }
        }
    }
}

fn sort_keys(text: &str, sensitive: bool) -> Vec<String> {
    let bound = bind(&world(&[]), text, sensitive, &every_function()).unwrap();
    let Statement::Query(query) = &bound else {
        panic!("a query");
    };
    let mut plan = &query.input;
    let sort = loop {
        match plan {
            Plan::Sort(sort) => break sort,
            Plan::Project(project) => plan = &project.input,
            _ => panic!("a sort under the projections"),
        }
    };
    sort.keys
        .iter()
        .map(|key| {
            let Expr::Column(column) = &key.value else {
                panic!("{text}: a key that is not a column");
            };
            let Some(output) = query.columns.iter().find(|output| output.id == column.id) else {
                panic!("{text}: a key outside the output");
            };
            let direction = if key.ascending { "ASC" } else { "DESC" };
            let nulls = if key.nulls_first { "FIRST" } else { "LAST" };
            format!("{} {direction} NULLS {nulls}", output.name)
        })
        .collect()
}

#[test]
fn order_by_all_over_group_by_sorts_by_every_output_column() {
    let world = world(&[]);
    let lookup = every_function();
    let text = "SELECT col2 AS b, col2 FROM VALUES(1,2) GROUP BY 1,2 ORDER BY ALL";
    let bound = bind(&world, text, false, &lookup).unwrap();
    let Statement::Query(query) = &bound else {
        panic!("a query");
    };
    let mut plan = &query.input;
    let sort = loop {
        match plan {
            Plan::Sort(sort) => break sort,
            Plan::Project(project) => plan = &project.input,
            _ => panic!("a sort under the projections"),
        }
    };
    assert_eq!(sort.keys.len(), 2);
    assert!(sort.keys.iter().all(|key| key.ascending && key.nulls_first));
    assert!(
        sort.keys
            .iter()
            .all(|key| matches!(key.value, Expr::Column(_)))
    );
}

#[test]
fn order_by_all_over_group_by_sorts_by_a_column_named_all_when_the_case_setting_finds_one() {
    let values = "VALUES (1, 2), (1, 3), (2, NULL)";
    let both = |name: &str, other: &str| {
        vec![
            format!("{name} ASC NULLS FIRST"),
            format!("{other} ASC NULLS FIRST"),
        ]
    };
    let one = |name: &str| vec![format!("{name} ASC NULLS FIRST")];
    let cases = [
        (
            format!("SELECT `all`, sum(b) FROM {values} t(all, b) GROUP BY `all` ORDER BY ALL"),
            one("all"),
            both("all", "sum(b)"),
        ),
        (
            format!("SELECT a AS all, sum(b) FROM {values} t(a, b) GROUP BY a ORDER BY ALL"),
            one("all"),
            both("all", "sum(b)"),
        ),
        (
            format!("SELECT a, b AS all FROM {values} t(a, b) GROUP BY a, b ORDER BY ALL"),
            one("all"),
            both("a", "all"),
        ),
        (
            format!("SELECT a, sum(b) FROM {values} t(a, b) GROUP BY a ORDER BY ALL"),
            both("a", "sum(b)"),
            both("a", "sum(b)"),
        ),
        (
            format!("SELECT `ALL`, sum(b) FROM {values} t(ALL, b) GROUP BY `ALL` ORDER BY ALL"),
            one("ALL"),
            one("ALL"),
        ),
        (
            format!("SELECT a AS `ALL`, sum(b) FROM {values} t(a, b) GROUP BY a ORDER BY ALL"),
            one("ALL"),
            one("ALL"),
        ),
    ];
    for (text, insensitive, sensitive) in &cases {
        assert_eq!(&sort_keys(text, false), insensitive, "{text}");
        assert_eq!(&sort_keys(text, true), sensitive, "{text}");
    }
    let ungrouped = format!("SELECT a, count(*) FROM {values} t(a, all) GROUP BY a ORDER BY ALL");
    assert!(bind(&world(&[]), &ungrouped, false, &every_function()).is_err());
    assert_eq!(sort_keys(&ungrouped, true), both("a", "count(1)"));
}
