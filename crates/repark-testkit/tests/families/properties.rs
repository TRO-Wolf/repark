use std::collections::BTreeMap;

use repark_function_api::{Declaration, Determinism};

use crate::assembled::{FAMILIES, family};

const MEASURED: &str = include_str!("../fixtures/families/properties.tsv");

pub fn declarations() -> Vec<Declaration> {
    FAMILIES.iter().flat_map(|name| family(name)).collect()
}

pub fn deterministic(declarations: &[Declaration]) -> BTreeMap<String, bool> {
    let mut found: BTreeMap<String, bool> = BTreeMap::new();
    for line in MEASURED.lines().skip(1) {
        let fields: Vec<&str> = line.split('\t').collect();
        let [name, _, _, class, _, deterministic, ..] = fields.as_slice() else {
            continue;
        };
        if *class == "refused" {
            continue;
        }
        let Some(declaration) = declarations
            .iter()
            .find(|d| d.names().iter().any(|known| known == name))
        else {
            continue;
        };
        *found
            .entry(declaration.id().name().to_string())
            .or_insert(true) &= *deterministic == "true";
    }
    found
}

pub fn problems(declarations: &[Declaration], spark: &BTreeMap<String, bool>) -> Vec<String> {
    let mut out = Vec::new();
    for declaration in declarations {
        let name = declaration.id().name();
        let ours = declaration.properties();
        if ours.foldable {
            out.push(format!(
                "{name}: declared foldable, the cautious value is not"
            ));
        }
        if ours.null_intolerant {
            out.push(format!(
                "{name}: declared null-intolerant, the cautious value is not"
            ));
        }
        if ours.determinism == Determinism::Deterministic && spark.get(name) == Some(&false) {
            out.push(format!("{name}: declared deterministic, Spark is not"));
        }
    }
    out
}

#[test]
fn no_declaration_claims_more_than_the_cautious_properties() {
    let declarations = declarations();
    let problems = problems(&declarations, &deterministic(&declarations));
    assert!(problems.is_empty(), "{problems:#?}");
}
