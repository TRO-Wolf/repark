use std::collections::BTreeMap;

use repark_function_api::{Declaration, Kind, WithinGroup};

use crate::properties::declarations;

const MEASURED: &str = include_str!("../fixtures/families/shapes.tsv");

fn accepted(name: &str) -> BTreeMap<(String, String), bool> {
    let mut found = BTreeMap::new();
    for line in MEASURED.lines().skip(1) {
        let fields: Vec<&str> = line.split('\t').collect();
        let [written, form, mode, outcome] = fields.as_slice() else {
            continue;
        };
        if *written != name {
            continue;
        }
        let entry = found
            .entry(((*form).to_string(), (*mode).to_string()))
            .or_insert(true);
        *entry &= *outcome == "accepted";
    }
    found
}

fn declared(declaration: &Declaration, form: &str) -> Option<bool> {
    let kind = declaration.kind();
    if form == "plain" {
        return Some(!matches!(
            kind,
            Kind::Aggregate(shape) if shape.within_group == WithinGroup::Required
        ));
    }
    if form == "respect_nulls" || (form == "over" && matches!(kind, Kind::Window(_))) {
        return Some(true);
    }
    match (kind, form) {
        (Kind::Aggregate(shape), "ignore_nulls") => Some(shape.ignore_nulls),
        (Kind::Aggregate(shape), "distinct") => Some(shape.distinct),
        (Kind::Aggregate(shape), "filter") => Some(shape.filter),
        (Kind::Aggregate(shape), "within_group") => {
            Some(shape.within_group != WithinGroup::Forbidden)
        }
        (Kind::Window(shape), "ignore_nulls") => Some(shape.ignore_nulls),
        (Kind::Window(_), "distinct" | "filter" | "within_group") => Some(false),
        (Kind::Aggregate(_) | Kind::Scalar | Kind::Generator(_) | Kind::Window(_), _) => None,
    }
}

pub fn problems() -> (Vec<String>, usize) {
    let mut out = Vec::new();
    let mut cells = 0;
    for declaration in declarations() {
        if matches!(declaration.kind(), Kind::Scalar | Kind::Generator(_)) {
            continue;
        }
        let mut seen = false;
        for name in declaration.names() {
            for ((form, mode), spark) in accepted(name) {
                seen = true;
                let Some(ours) = declared(&declaration, &form) else {
                    continue;
                };
                cells += 1;
                if ours != spark {
                    out.push(format!(
                        "{name} {form} {mode}: declared {ours}, Spark accepts {spark}"
                    ));
                }
            }
        }
        if !seen {
            out.push(format!("{}: no shape cell", declaration.id().name()));
        }
    }
    (out, cells)
}

#[test]
fn every_aggregate_and_window_takes_the_clauses_spark_takes() {
    let (problems, cells) = problems();
    eprintln!("{cells} shape cell-modes compared");
    assert!(problems.is_empty(), "{problems:#?}");
}
