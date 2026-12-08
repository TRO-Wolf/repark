use std::collections::BTreeMap;

use repark_function_api::{Declaration, Determinism, Kind};

use crate::assembled::{FAMILIES, family};

const MEASURED: &str = include_str!("../fixtures/families/properties.tsv");

pub const CAUTIOUS: &[(&str, &str, &str)] = &[
    (
        "curdate",
        "foldable",
        "returns one value for the whole query: Spark's analyzed expression reports deterministic and foldable and its optimizer replaces it with a literal before any rewrite; the declaration keeps one value per query, not foldable, so no rewrite folds it before that step",
    ),
    (
        "curdate",
        "deterministic",
        "returns one value for the whole query: Spark's analyzed expression reports deterministic and foldable and its optimizer replaces it with a literal before any rewrite; the declaration keeps one value per query, not foldable, so no rewrite folds it before that step",
    ),
    (
        "current_time",
        "foldable",
        "returns one value for the whole query: Spark's analyzed expression reports deterministic and foldable and its optimizer replaces it with a literal before any rewrite; the declaration keeps one value per query, not foldable, so no rewrite folds it before that step",
    ),
    (
        "current_time",
        "deterministic",
        "returns one value for the whole query: Spark's analyzed expression reports deterministic and foldable and its optimizer replaces it with a literal before any rewrite; the declaration keeps one value per query, not foldable, so no rewrite folds it before that step",
    ),
    (
        "localtimestamp",
        "foldable",
        "returns one value for the whole query: Spark's analyzed expression reports deterministic and foldable and its optimizer replaces it with a literal before any rewrite; the declaration keeps one value per query, not foldable, so no rewrite folds it before that step",
    ),
    (
        "localtimestamp",
        "deterministic",
        "returns one value for the whole query: Spark's analyzed expression reports deterministic and foldable and its optimizer replaces it with a literal before any rewrite; the declaration keeps one value per query, not foldable, so no rewrite folds it before that step",
    ),
    (
        "current_timezone",
        "deterministic",
        "reads the session time zone once per query; Spark's analyzed expression reports deterministic; the declaration keeps one value per query",
    ),
    (
        "unix_timestamp",
        "foldable",
        "determinism is per declaration, not per signature: Spark's unix_timestamp() reads the current time (one value per query) while its 1- and 2-argument forms are deterministic; the declaration keeps one value per query and not foldable for all forms",
    ),
    (
        "unix_timestamp",
        "deterministic",
        "determinism is per declaration, not per signature: Spark's unix_timestamp() reads the current time (one value per query) while its 1- and 2-argument forms are deterministic; the declaration keeps one value per query and not foldable for all forms",
    ),
];

pub const UNMEASURED: &[(&str, &str)] = &[
    (
        "make_time",
        "a TIME function: Spark refuses it with UNSUPPORTED_TIME_TYPE while spark.sql.timeType.enabled is false, so no literal call analyzes; the declaration keeps the cautious values, not foldable and not null-intolerant",
    ),
    (
        "time_diff",
        "a TIME function: Spark refuses it with UNSUPPORTED_TIME_TYPE while spark.sql.timeType.enabled is false, so no literal call analyzes; the declaration keeps the cautious values, not foldable and not null-intolerant",
    ),
    (
        "time_trunc",
        "a TIME function: Spark refuses it with UNSUPPORTED_TIME_TYPE while spark.sql.timeType.enabled is false, so no literal call analyzes; the declaration keeps the cautious values, not foldable and not null-intolerant",
    ),
    (
        "to_time",
        "a TIME function: Spark refuses it with UNSUPPORTED_TIME_TYPE while spark.sql.timeType.enabled is false, so no literal call analyzes; the declaration keeps the cautious values, not foldable and not null-intolerant",
    ),
    (
        "try_to_time",
        "a TIME function: Spark refuses it with UNSUPPORTED_TIME_TYPE while spark.sql.timeType.enabled is false, so no literal call analyzes; the declaration keeps the cautious values, not foldable and not null-intolerant",
    ),
];

#[derive(Clone, Copy, Debug)]
pub struct Spark {
    pub foldable: bool,
    pub deterministic: bool,
    pub null_intolerant: bool,
}

pub fn declarations() -> Vec<Declaration> {
    FAMILIES.iter().flat_map(|name| family(name)).collect()
}

pub fn measured(declarations: &[Declaration]) -> BTreeMap<String, Spark> {
    let mut found: BTreeMap<String, Spark> = BTreeMap::new();
    for line in MEASURED.lines().skip(1) {
        let fields: Vec<&str> = line.split('\t').collect();
        let [
            name,
            _,
            _,
            class,
            foldable,
            deterministic,
            null_intolerant,
            ..,
        ] = fields.as_slice()
        else {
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
        let entry = found
            .entry(declaration.id().name().to_string())
            .or_insert(Spark {
                foldable: true,
                deterministic: true,
                null_intolerant: true,
            });
        entry.foldable &= *foldable == "true";
        entry.deterministic &= *deterministic == "true";
        entry.null_intolerant &= *null_intolerant == "true";
    }
    found
}

fn listed(name: &str, property: &str) -> bool {
    CAUTIOUS
        .iter()
        .any(|(listed, what, _)| *listed == name && *what == property)
}

pub fn problems(declarations: &[Declaration], spark: &BTreeMap<String, Spark>) -> Vec<String> {
    let mut out = Vec::new();
    let mut cautious = Vec::new();
    for declaration in declarations {
        let name = declaration.id().name();
        let Some(spark) = spark.get(name) else {
            if !UNMEASURED.iter().any(|(listed, _)| *listed == name) {
                out.push(format!("{name}: no property cell"));
            } else if declaration.properties().foldable || declaration.properties().null_intolerant
            {
                out.push(format!("{name}: unmeasured but not declared cautiously"));
            }
            continue;
        };
        let ours = declaration.properties();
        let deterministic = ours.determinism == Determinism::Deterministic;
        for (property, declared, measured) in [
            ("foldable", ours.foldable, spark.foldable),
            ("deterministic", deterministic, spark.deterministic),
            (
                "null_intolerant",
                ours.null_intolerant,
                spark.null_intolerant,
            ),
        ] {
            if declared && !measured {
                out.push(format!("{name}: declared {property}, Spark is not"));
            } else if !declared && measured {
                cautious.push((name.to_string(), property));
                if !listed(name, property) {
                    out.push(format!(
                        "{name}: declared not {property} where Spark is, and not listed"
                    ));
                }
            }
        }
    }
    for (name, property, _) in CAUTIOUS {
        if !cautious
            .iter()
            .any(|(found, what)| found == name && what == property)
        {
            out.push(format!(
                "{name}: listed cautious in {property} but equals Spark"
            ));
        }
    }
    out
}

#[test]
fn declared_properties_equal_spark_or_differ_only_cautiously_and_are_listed() {
    let declarations = declarations();
    let spark = measured(&declarations);
    let problems = problems(&declarations, &spark);
    assert!(problems.is_empty(), "{problems:#?}");
}

#[test]
fn no_aggregate_window_or_generator_is_foldable() {
    let foldable: Vec<String> = declarations()
        .iter()
        .filter(|d| !matches!(d.kind(), Kind::Scalar) && d.properties().foldable)
        .map(|d| d.id().name().to_string())
        .collect();
    assert!(foldable.is_empty(), "{foldable:?}");
}
