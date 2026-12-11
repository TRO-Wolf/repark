use std::panic::{AssertUnwindSafe, catch_unwind};

use repark_connector_api::{Context, RelationName, TableDescription};
use repark_plan_logical::{Expr, Plan, ProjectItem, Statement};
use repark_testkit::catalog_lookup::{MemoryCatalog, Style, iceberg_metadata};
use repark_types::{DataType, Schema};

use crate::aggregated::sets::rows::rows_of;
use crate::support::{World, bind, every_function, field, fixture, is_not_yet};

fn spark_table() -> World {
    let mut catalog = MemoryCatalog::new();
    catalog.catalog("spark_catalog", Style::Session, &[&["default"]]);
    catalog.catalog("ice", Style::Iceberg, &[&["ns"]]);
    let columns = ["id", "k", "v"].map(|name| field(name, DataType::Integer));
    let mut table = TableDescription::new(
        RelationName::named("ice", &["ns"], "d"),
        "uuid-d",
        Schema::new(columns.to_vec()),
    );
    table.metadata = Schema::new(iceberg_metadata());
    catalog.table(table, 0).unwrap();
    World {
        catalog,
        context: Context::spark(&["ice"]),
    }
}

fn shown(statement: &Statement) -> (String, String) {
    let output = statement.output();
    let names: Vec<&str> = output.iter().map(|column| column.name).collect();
    let types: Vec<String> = output
        .iter()
        .map(|column| {
            let text = column.column.data_type.simple_string();
            if column.column.nullable {
                text
            } else {
                format!("{text} not null")
            }
        })
        .collect();
    (names.join("|"), types.join("|"))
}

fn answered(text: &str, names: &str, types: &str, wanted: &str) -> String {
    let lookup = every_function();
    let world = spark_table();
    match bind(&world, text, false, &lookup) {
        Ok(statement) => {
            let (shown_names, shown_types) = shown(&statement);
            if (shown_names.as_str(), shown_types.as_str()) != (names, types) {
                return format!("names {shown_names} types {shown_types}");
            }
            if wanted == "named" {
                return wanted.to_string();
            }
            catch_unwind(AssertUnwindSafe(|| {
                rows_of(&statement, text.contains("ORDER BY"))
            }))
            .unwrap_or_else(|_| "a plan the test cannot evaluate".to_string())
        }
        Err(error) if is_not_yet(&error) => {
            error.parameter("construct").unwrap_or_default().to_string()
        }
        Err(error) => format!("ERROR {}", error.condition().name()),
    }
}

fn judged(group: &str) -> usize {
    let cells = std::fs::read_to_string(fixture("lca.rows.tsv")).unwrap();
    let mut wrong = Vec::new();
    let mut seen = 0;
    for line in cells.lines() {
        let [cell, text, spark, names, types, wanted, kind] =
            line.split('\t').collect::<Vec<_>>()[..]
        else {
            panic!("{line}");
        };
        if kind != group {
            continue;
        }
        seen += 1;
        let mine = answered(text, names, types, wanted);
        let expected = match wanted {
            "rows" | "spark" => spark,
            other => other,
        };
        if mine != expected {
            wrong.push(format!("{cell} {text}: {mine} where {expected}"));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
    seen
}

fn stack(plan: &Plan) -> Vec<&Plan> {
    let mut out = Vec::new();
    let mut current = plan;
    loop {
        match current {
            Plan::Project(node) => {
                out.push(current);
                current = &node.input;
            }
            Plan::Aggregate(_) => {
                out.push(current);
                return out;
            }
            Plan::Filter(node) => current = &node.input,
            Plan::Sort(node) => current = &node.input,
            other => panic!("no aggregate under {other:?}"),
        }
    }
}

fn projections(plan: &Plan) -> Vec<Vec<usize>> {
    stack(plan)
        .into_iter()
        .map(|node| match node {
            Plan::Project(project) => project
                .items
                .iter()
                .filter_map(|item| match item {
                    ProjectItem::Define(definition) => Some(reads(&definition.value)),
                    ProjectItem::Keep(_) => None,
                })
                .collect(),
            Plan::Aggregate(aggregate) => vec![aggregate.aggregates.len()],
            _ => Vec::new(),
        })
        .collect()
}

fn defined(plan: &Plan) -> Vec<String> {
    stack(plan)
        .into_iter()
        .map(|node| match node {
            Plan::Project(project) => {
                let labels: Vec<&str> = project
                    .items
                    .iter()
                    .filter_map(|item| match item {
                        ProjectItem::Define(definition) => Some(definition.column.label.as_str()),
                        ProjectItem::Keep(_) => None,
                    })
                    .collect();
                labels.join(" ")
            }
            Plan::Aggregate(aggregate) => format!("{} aggregates", aggregate.aggregates.len()),
            _ => String::new(),
        })
        .collect()
}

fn reads(value: &Expr) -> usize {
    let mut pending = vec![value];
    let mut found = 0;
    while let Some(current) = pending.pop() {
        if let Expr::Column(_) = current {
            found += 1;
        }
        pending.extend(current.children());
    }
    found
}

fn query_of(text: &str) -> Plan {
    let lookup = every_function();
    let world = spark_table();
    let statement = bind(&world, text, false, &lookup).unwrap();
    let Statement::Query(query) = statement else {
        panic!("a query");
    };
    query.input
}

fn chain_of(text: &str) -> Vec<Vec<usize>> {
    projections(&query_of(text))
}

fn levels_of(text: &str) -> Vec<String> {
    defined(&query_of(text))
}

#[test]
fn a_grouped_query_with_a_lateral_column_alias_returns_sparks_names_types_and_rows() {
    assert_eq!(judged("rows"), 65);
}

#[test]
fn an_input_column_wins_over_a_lateral_column_alias_in_the_select_list_having_and_order_by() {
    assert_eq!(judged("names"), 5);
}

#[test]
fn a_lateral_column_alias_form_the_engine_cannot_bind_falls_back_by_its_name_or_gives_sparks_condition()
 {
    assert_eq!(judged("refusals"), 33);
}

#[test]
fn a_lateral_column_alias_over_an_aggregate_reads_one_aggregate_through_a_projection_above_it() {
    let chain = chain_of(
        "SELECT sum(v) AS a, a + 1 AS b, b + 1 AS c FROM ice.ns.d GROUP BY k HAVING max(id) > 15",
    );
    assert_eq!(chain, vec![vec![], vec![1], vec![1], vec![2]]);
}

#[test]
fn a_chain_three_deep_binds_one_projection_per_alias_in_dependency_order() {
    let chain = chain_of(
        "SELECT 1 + sum(v) AS a, a + 1 AS b, b + 1 AS c, c + 1 AS e FROM ice.ns.d GROUP BY k",
    );
    assert_eq!(chain, vec![vec![1], vec![1], vec![1], vec![1], vec![1]]);
}

#[test]
fn two_aliases_of_one_level_written_before_their_reader_share_one_alias_projection() {
    let levels =
        levels_of("SELECT sum(v) + 1 AS a, max(v) + 1 AS x, a + x AS b FROM ice.ns.d GROUP BY k");
    assert_eq!(levels, ["b", "a x", "2 aggregates"]);
}

#[test]
fn an_alias_written_after_a_deeper_alias_binds_at_its_own_dependency_level() {
    let levels = levels_of(
        "SELECT sum(v) + 1 AS a, a + 1 AS b, max(v) + 1 AS m, m + b AS c FROM ice.ns.d GROUP BY k",
    );
    assert_eq!(levels, ["c", "b", "a m", "2 aggregates"]);
}
