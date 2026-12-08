use std::collections::BTreeMap;
use std::path::PathBuf;

use repark_function_api::{Declaration, Failure};
use repark_testkit::stored::AnswerSet;

use crate::assembled::{FAMILIES, family};

const EDGE_SETS: &[&str] = &[
    "e1a", "e1b", "e2a", "e2b", "e2c", "e2d", "e2e", "e2f", "e3", "e4", "e5", "e6", "e7", "e8",
    "e9", "e10", "e11",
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

const PROOFS: &str = include_str!("../fixtures/families/cannot-fail.md");

pub fn proofs() -> BTreeMap<String, Failure> {
    let mut found = BTreeMap::new();
    for line in PROOFS.lines() {
        let cells: Vec<&str> = line.split('|').map(str::trim).collect();
        let [_, name, ansi, legacy, reason, _] = cells.as_slice() else {
            continue;
        };
        if *name == "function" || name.starts_with("---") || reason.is_empty() {
            continue;
        }
        found.insert(
            (*name).to_string(),
            Failure {
                with_ansi: *ansi != "cannot fail",
                without_ansi: *legacy != "cannot fail",
            },
        );
    }
    found
}

fn raised(declaration: &Declaration, measured: &BTreeMap<String, Measured>) -> Measured {
    declaration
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
        })
}

pub fn problems(
    declarations: &[Declaration],
    measured: &BTreeMap<String, Measured>,
    proofs: &BTreeMap<String, Failure>,
) -> Vec<String> {
    let mut out = Vec::new();
    for declaration in declarations {
        let name = declaration.id().name();
        let declared = declaration.properties().failure;
        let found = raised(declaration, measured);
        if found.ansi == Some(true) && !declared.with_ansi {
            out.push(format!(
                "{name}: an executed edge raises under ANSI, declared unable to fail"
            ));
        }
        if found.legacy == Some(true) && !declared.without_ansi {
            out.push(format!(
                "{name}: an executed edge raises in legacy mode, declared unable to fail"
            ));
        }
        let unable = !declared.with_ansi || !declared.without_ansi;
        match proofs.get(name) {
            Some(proof) if *proof == declared => {}
            Some(proof) => out.push(format!(
                "{name}: declared can fail {}/{} (ANSI/legacy), the table says {}/{}",
                declared.with_ansi, declared.without_ansi, proof.with_ansi, proof.without_ansi
            )),
            None if unable => out.push(format!(
                "{name}: declared unable to fail without a line in cannot-fail.md"
            )),
            None => {}
        }
    }
    for name in proofs.keys() {
        if !declarations.iter().any(|d| d.id().name() == name) {
            out.push(format!(
                "{name}: a line in cannot-fail.md names no declaration"
            ));
        }
    }
    out
}

#[test]
fn every_raising_edge_is_declared_able_and_every_unable_function_has_its_proof() {
    let measured = measured();
    let declarations: Vec<Declaration> = FAMILIES.iter().flat_map(|name| family(name)).collect();
    let problems = problems(&declarations, &measured, &proofs());
    assert!(problems.is_empty(), "{problems:#?}");
}

#[test]
fn the_reviewed_functions_are_able_to_fail_where_their_edges_raise() {
    let measured = measured();
    let declarations: Vec<Declaration> = FAMILIES.iter().flat_map(|name| family(name)).collect();
    let reviewed = [
        "validate_utf8",
        "make_interval",
        "make_dt_interval",
        "make_ym_interval",
        "add_months",
        "timestamp_seconds",
        "timestamp_millis",
        "array_repeat",
        "map",
        "from_json",
        "from_csv",
        "repeat",
        "concat_ws",
        "format_number",
        "substring_index",
        "sum",
        "avg",
        "abs",
        "schema_of_json",
    ];
    let mut wrong = Vec::new();
    for name in reviewed {
        let Some(declaration) = declarations.iter().find(|d| d.id().name() == name) else {
            wrong.push(format!("{name}: not declared"));
            continue;
        };
        let found = raised(declaration, &measured);
        let declared = declaration.properties().failure;
        if found.ansi != Some(true) || !declared.with_ansi {
            wrong.push(format!(
                "{name}: no raising ANSI edge or declared unable under ANSI"
            ));
        }
        if found.legacy == Some(true) && !declared.without_ansi {
            wrong.push(format!("{name}: raises in legacy mode, declared unable"));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}
