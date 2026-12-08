use std::collections::{BTreeMap, BTreeSet};

use crate::assembled::{FAMILIES, family, placement};

pub fn registry() -> Vec<(String, Vec<String>)> {
    let text = include_str!("../../../repark-function-api/tests/fixtures/registry.tsv");
    let mut lines = text.lines();
    let header: Vec<&str> = lines.next().expect("a header").split('\t').collect();
    let at = |name: &str| header.iter().position(|known| *known == name).expect(name);
    lines
        .map(|line| {
            let fields: Vec<&str> = line.split('\t').collect();
            let aliases = match fields[at("aliases")] {
                "-" => Vec::new(),
                listed => listed.split(',').map(str::to_string).collect(),
            };
            (fields[at("name")].to_string(), aliases)
        })
        .collect()
}

pub fn check(placed: &[(String, String)], declared: &[(String, Vec<String>)]) -> Vec<String> {
    let mut problems = Vec::new();
    let mut seen: BTreeMap<&str, &str> = BTreeMap::new();
    for (name, family) in placed {
        if !FAMILIES.contains(&family.as_str()) && family != "dialect" {
            problems.push(format!("{name} is placed in {family}, which is no family"));
        }
        if let Some(other) = seen.insert(name.as_str(), family.as_str()) {
            problems.push(format!("{name} is placed twice: {other} and {family}"));
        }
    }
    let registry = registry();
    let names: BTreeSet<&str> = registry.iter().map(|(name, _)| name.as_str()).collect();
    for name in &names {
        if !seen.contains_key(name) {
            problems.push(format!("{name} of Spark's registry is not placed"));
        }
    }
    for name in seen.keys() {
        if !names.contains(name) {
            problems.push(format!("{name} is placed but is not in Spark's registry"));
        }
    }
    let mut declaring: BTreeMap<&str, &str> = BTreeMap::new();
    for (family, names) in declared {
        for name in names {
            if let Some(other) = declaring.insert(name.as_str(), family.as_str()) {
                problems.push(format!("{name} is declared by {other} and by {family}"));
            }
            match seen.get(name.as_str()) {
                Some(placed) if *placed == family.as_str() => {}
                Some(placed) => problems.push(format!(
                    "{name} is declared by {family} and placed in {placed}"
                )),
                None => problems.push(format!("{name} is declared by {family} and not placed")),
            }
        }
    }
    problems
}

pub fn declared() -> Vec<(String, Vec<String>)> {
    FAMILIES
        .iter()
        .map(|name| {
            (
                (*name).to_string(),
                family(name)
                    .iter()
                    .flat_map(|declaration| declaration.names().to_vec())
                    .collect(),
            )
        })
        .collect()
}

pub const UNNAMED: &[(&str, &str)] = &[
    ("cast", "the parser builds CAST; the dialect owns it"),
    ("time", "a TIME conversion by type name has no cells yet"),
    (
        "struct",
        "struct names its fields after its argument columns, which a rule cannot see",
    ),
    (
        "regexp",
        "Spark names a regexp call REGEXP_LIKE or RLIKE by the written form; not yet measured",
    ),
    ("rlike", "the dialect owns RLIKE as an operator"),
    ("%", "the dialect owns % as an operator"),
    ("<<", "the dialect owns << as an operator"),
    (">>", "the dialect owns >> as an operator"),
    (">>>", "the dialect owns >>> as an operator"),
];

pub fn alias_problems() -> Vec<String> {
    let registry = registry();
    let mut problems = Vec::new();
    let declared_names: BTreeSet<String> = FAMILIES
        .iter()
        .flat_map(|name| family(name))
        .flat_map(|declaration| declaration.names().to_vec())
        .collect();
    for name in FAMILIES {
        for declaration in family(name) {
            let names = declaration.names();
            let Some((first, rest)) = names.split_first() else {
                continue;
            };
            let same_class = registry
                .iter()
                .find(|(known, _)| known == first)
                .map(|(_, aliases)| aliases.clone())
                .unwrap_or_default();
            for alias in rest {
                if !same_class.contains(alias) {
                    problems.push(format!(
                        "{first} names {alias}, which Spark's registry does not build from its class"
                    ));
                }
            }
            for sibling in &same_class {
                let exempt = UNNAMED.iter().any(|(name, _)| name == sibling);
                if !exempt && !declared_names.contains(sibling) {
                    problems.push(format!(
                        "{first}'s class also builds {sibling}, which no declaration names"
                    ));
                }
            }
        }
    }
    problems
}

#[test]
fn every_alias_is_a_name_spark_builds_from_the_same_class_and_none_is_missing() {
    let problems = alias_problems();
    assert!(problems.is_empty(), "{problems:#?}");
}

#[test]
fn every_registry_name_is_placed_once_and_declared_only_in_its_family() {
    let placed = placement();
    let problems = check(&placed, &declared());
    assert!(problems.is_empty(), "{problems:#?}");
    assert_eq!(placed.len(), 529);
}

#[test]
fn a_name_placed_in_two_families_is_caught() {
    let mut placed = placement();
    placed.push(("abs".to_string(), "string".to_string()));
    let problems = check(&placed, &declared());
    assert!(
        problems
            .iter()
            .any(|problem| problem.contains("abs is placed twice")),
        "{problems:#?}"
    );
}

#[test]
fn a_name_declared_by_two_families_is_caught() {
    let mut declared = declared();
    declared.push(("string".to_string(), vec!["abs".to_string()]));
    let problems = check(&placement(), &declared);
    assert!(
        problems
            .iter()
            .any(|problem| problem.contains("abs is declared by numeric and by string")),
        "{problems:#?}"
    );
}
