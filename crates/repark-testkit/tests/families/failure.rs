use std::collections::BTreeMap;
use std::path::PathBuf;

use repark_function_api::{Declaration, Failure};
use repark_testkit::stored::AnswerSet;

use crate::assembled::{FAMILIES, family};

const EDGE_SETS: &[&str] = &[
    "e1a", "e1b", "e2a", "e2b", "e2c", "e2d", "e2e", "e2f", "e3", "e4", "e5", "e6", "e7", "e8",
    "e9", "e10",
];

const ANALYSIS: &[&str] = &[
    "DATATYPE_MISMATCH",
    "WRONG_NUM_ARGS",
    "UNRESOLVED_",
    "INVALID_TIME_ZONE",
    "NON_FOLDABLE",
    "UNSUPPORTED_",
    "INVALID_SCHEMA",
    "AGGREGATE_FUNCTION_WITH_NONDETERMINISTIC_EXPRESSION",
    "SEED_EXPRESSION_IS_UNFOLDABLE",
];

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Measured {
    pub ansi: Option<bool>,
    pub legacy: Option<bool>,
}

fn record(found: &mut BTreeMap<String, Measured>, name: &str, ansi: bool, raised: bool) {
    let entry = found.entry(name.to_string()).or_default();
    let slot = if ansi {
        &mut entry.ansi
    } else {
        &mut entry.legacy
    };
    *slot = Some(slot.unwrap_or(false) || raised);
}

pub fn measured() -> BTreeMap<String, Measured> {
    let mut found = BTreeMap::new();
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/families");
    let sets: Vec<AnswerSet> = EDGE_SETS
        .iter()
        .map(|set| {
            AnswerSet::load(
                &root.join(format!("{set}.requests.txt")),
                &root.join(format!("{set}.answers.txt")),
            )
            .unwrap_or_else(|error| panic!("{set}: {error:?}"))
        })
        .collect();
    for answer in sets.iter().flat_map(AnswerSet::answers) {
        let mut parts = answer.id().split('.');
        let (Some("edge"), Some(name), Some(_), Some(mode)) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            continue;
        };
        let ansi = mode == "ansi";
        if !answer.is_refused() {
            record(&mut found, name, ansi, false);
            continue;
        }
        let condition = answer
            .error()
            .ok()
            .and_then(|error| error.condition_name().map(str::to_string))
            .unwrap_or_default();
        if ANALYSIS.iter().any(|prefix| condition.starts_with(prefix)) {
            continue;
        }
        record(&mut found, name, ansi, true);
    }
    let failures = include_str!("../../../repark-function-api/tests/fixtures/failures.tsv");
    for line in failures.lines().skip(1) {
        let fields: Vec<&str> = line.split('\t').collect();
        let (Some(settings), Some(name), Some(raised)) =
            (fields.get(2), fields.get(4), fields.get(6))
        else {
            continue;
        };
        let ansi = settings.contains("spark.sql.ansi.enabled=true");
        record(&mut found, name, ansi, *raised != "-");
    }
    found
}

pub fn problems(
    declarations: &[Declaration],
    measured: &BTreeMap<String, Measured>,
) -> Vec<String> {
    let mut out = Vec::new();
    for declaration in declarations {
        let name = declaration.id().name();
        let Failure {
            with_ansi,
            without_ansi,
        } = declaration.properties().failure;
        let found = declaration
            .names()
            .iter()
            .filter_map(|known| measured.get(known))
            .fold(Measured::default(), |all, one| Measured {
                ansi: match (all.ansi, one.ansi) {
                    (Some(a), Some(b)) => Some(a || b),
                    (a, b) => a.or(b),
                },
                legacy: match (all.legacy, one.legacy) {
                    (Some(a), Some(b)) => Some(a || b),
                    (a, b) => a.or(b),
                },
            });
        match (found.ansi, found.legacy) {
            (Some(ansi), Some(legacy)) if ansi == with_ansi && legacy == without_ansi => {}
            (Some(ansi), Some(legacy)) => out.push(format!(
                "{name}: declared can fail {with_ansi}/{without_ansi} (ANSI/legacy), measured {ansi}/{legacy}"
            )),
            _ => out.push(format!("{name}: no executed edge measures whether it can fail")),
        }
    }
    out
}

#[test]
fn can_fail_is_declared_per_mode_as_the_executed_edges_raise() {
    let measured = measured();
    let declarations: Vec<Declaration> = FAMILIES.iter().flat_map(|name| family(name)).collect();
    let problems = problems(&declarations, &measured);
    assert!(problems.is_empty(), "{problems:#?}");
}
