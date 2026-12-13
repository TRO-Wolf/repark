use std::collections::BTreeMap;

use repark_function_api::{Declaration, Determinism};

use crate::assembled::{FAMILIES, family};

const MEASURED: &str = include_str!("../fixtures/families/properties.tsv");
const FOLDABLE: [&str; 3] = ["array", "map", "named_struct"];

pub fn declarations() -> Vec<Declaration> {
    FAMILIES.iter().flat_map(|name| family(name)).collect()
}

pub fn measured(declarations: &[Declaration]) -> (BTreeMap<String, bool>, BTreeMap<String, bool>) {
    let mut foldable: BTreeMap<String, bool> = BTreeMap::new();
    let mut deterministic: BTreeMap<String, bool> = BTreeMap::new();
    for line in MEASURED.lines().skip(1) {
        let fields: Vec<&str> = line.split('\t').collect();
        let [name, _, _, class, folds, det, ..] = fields.as_slice() else {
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
        let key = declaration.id().name().to_string();
        *foldable.entry(key.clone()).or_insert(true) &= *folds == "true";
        *deterministic.entry(key).or_insert(true) &= *det == "true";
    }
    (foldable, deterministic)
}

pub fn problems(
    declarations: &[Declaration],
    spark_foldable: &BTreeMap<String, bool>,
    spark_deterministic: &BTreeMap<String, bool>,
) -> Vec<String> {
    let mut out = Vec::new();
    for declaration in declarations {
        let name = declaration.id().name();
        let ours = declaration.properties();
        if ours.foldable {
            if !FOLDABLE.contains(&name) {
                out.push(format!(
                    "{name}: declared foldable, the cautious value is not"
                ));
            } else if spark_foldable.get(name) != Some(&true) {
                out.push(format!("{name}: declared foldable, Spark is not"));
            }
        }
        if ours.null_intolerant {
            out.push(format!(
                "{name}: declared null-intolerant, the cautious value is not"
            ));
        }
        if ours.determinism == Determinism::Deterministic
            && spark_deterministic.get(name) == Some(&false)
        {
            out.push(format!("{name}: declared deterministic, Spark is not"));
        }
    }
    out
}

#[test]
fn no_declaration_claims_more_than_the_cautious_properties() {
    let declarations = declarations();
    let (spark_foldable, spark_deterministic) = measured(&declarations);
    let problems = problems(&declarations, &spark_foldable, &spark_deterministic);
    assert!(problems.is_empty(), "{problems:#?}");
}
