mod edits;
mod kinds;

use std::path::PathBuf;

use super::{Answer, AnswerSet};

pub(super) const SETS: [&str; 8] = [
    "grid", "analysis", "rows", "verdicts", "printed", "tables", "facts", "binding",
];

pub(super) fn fixture(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures")
        .join(name)
}

pub(super) fn texts(set: &str) -> (String, String) {
    let read =
        |suffix: &str| std::fs::read_to_string(fixture(&format!("{set}.{suffix}.txt"))).unwrap();
    (read("requests"), read("answers"))
}

pub(super) fn load(set: &str) -> AnswerSet {
    let requests = fixture(&format!("{set}.requests.txt"));
    let answers = fixture(&format!("{set}.answers.txt"));
    AnswerSet::load(&requests, &answers).unwrap_or_else(|e| panic!("{e}"))
}

pub(super) fn answers(set: &str) -> Vec<Answer> {
    load(set).answers().to_vec()
}

#[test]
fn every_recorded_set_reads_back_with_its_provenance() {
    let mut total = 0;
    for set in SETS {
        for answer in answers(set) {
            let provenance = answer.provenance();
            assert_eq!(provenance.spark(), "4.1.2", "{}", answer.id());
            assert_eq!(provenance.recorder(), "1");
            assert!(provenance.recorded().ends_with('Z'), "{}", answer.id());
            assert!(provenance.setting("spark.sql.session.timeZone").is_some());
            assert_eq!(
                provenance.iceberg().is_some(),
                provenance.catalog().is_some()
            );
            total += 1;
        }
    }
    assert!(total >= 200, "{total} cells");
}

#[test]
fn a_default_setting_is_not_stored_as_set() {
    for answer in answers("rows") {
        assert_eq!(
            answer
                .provenance()
                .setting("spark.sql.ansi.enabled")
                .is_some(),
            answer.id() == "rows.ansi_off"
        );
    }
}

#[test]
fn the_grid_cells_bind_to_their_requests_in_order() {
    let set = load("grid");
    assert_eq!(set.answers().len(), 20);
    let refused = set
        .answers()
        .iter()
        .filter(|answer| answer.is_refused())
        .count();
    assert_eq!(refused, 4);
    let cell = set.get("grid.c2.del.exists.talias.full").unwrap();
    assert_eq!(cell.request().read(), Some("ice.ns.t_20013"));
    assert_eq!(cell.provenance().iceberg(), Some("1.11.0"));
    assert!(
        set.get("grid.no.such.cell")
            .unwrap_err()
            .message()
            .contains("grid.no.such.cell")
    );
}
