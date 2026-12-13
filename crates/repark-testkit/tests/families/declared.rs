use std::collections::BTreeSet;

use repark_function_api::{Declaration, Kind, NamedRule, TypeRule};

use crate::assembled::{FAMILIES, family};

const HEADER: &str = "name\tid\tfamily\tkind\tcounts\tlambdas";

fn counts(declaration: &Declaration) -> String {
    let mut fixed = BTreeSet::new();
    let mut repeated = None;
    for signature in declaration.signatures() {
        match signature.repeated {
            Some(minimum) => repeated = Some(minimum.max(signature.parameters.len())),
            None => fixed.extend(signature.required_count()..=signature.parameters.len()),
        }
    }
    let mut out: Vec<String> = fixed.iter().map(ToString::to_string).collect();
    out.extend(repeated.map(|low| format!("{low}+")));
    out.join(",")
}

fn lambdas(declaration: &Declaration) -> String {
    let TypeRule::Function(NamedRule {
        variables: Some(_), ..
    }) = declaration.rule()
    else {
        return "-".to_string();
    };
    let positions: BTreeSet<usize> = declaration
        .signatures()
        .iter()
        .flat_map(|signature| 1..signature.parameters.len())
        .collect();
    positions
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(",")
}

fn kind(declaration: &Declaration) -> &'static str {
    match declaration.kind() {
        Kind::Scalar => "scalar",
        Kind::Aggregate(_) => "aggregate",
        Kind::Window(_) => "window",
        Kind::Generator(_) => "generator",
    }
}

pub fn declared_rows() -> BTreeSet<String> {
    let mut rows = BTreeSet::new();
    for name in FAMILIES {
        for declaration in family(name) {
            for written in declaration.names() {
                rows.insert(format!(
                    "{written}\t{}\t{name}\t{}\t{}\t{}",
                    declaration.id().name(),
                    kind(&declaration),
                    counts(&declaration),
                    lambdas(&declaration)
                ));
            }
        }
    }
    rows
}

#[test]
fn the_stored_list_of_declared_functions_equals_the_assembled_lookup() {
    let text = include_str!("../fixtures/families/declared.tsv");
    let mut lines = text.lines();
    assert_eq!(lines.next(), Some(HEADER));
    let stored: BTreeSet<String> = lines.map(str::to_string).collect();
    let declared = declared_rows();
    let missing: Vec<&String> = declared.difference(&stored).collect();
    let extra: Vec<&String> = stored.difference(&declared).collect();
    assert!(
        missing.is_empty() && extra.is_empty(),
        "declared.tsv differs from the lookup\nnot stored:\n{}\nnot declared:\n{}",
        missing
            .iter()
            .map(|row| row.as_str())
            .collect::<Vec<_>>()
            .join("\n"),
        extra
            .iter()
            .map(|row| row.as_str())
            .collect::<Vec<_>>()
            .join("\n")
    );
    assert_eq!(
        stored.len() + 1,
        text.lines().count(),
        "a row is stored twice"
    );
}
