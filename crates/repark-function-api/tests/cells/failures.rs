use std::collections::BTreeSet;

use repark_function_api::{Failure, FunctionLookup};

use crate::declare::sample;
use crate::sample::{Ours, answer, cells, learned};
use crate::support::{Columns, Table};

#[test]
fn every_failure_measured_on_spark_is_declared_for_its_mode() {
    let table = Table::read(include_str!("../fixtures/failures.tsv"));
    let at = |name: &str| table.column(name);
    let lookup = sample();
    let mut raised: BTreeSet<(String, bool)> = BTreeSet::new();
    for row in &table.rows {
        assert_eq!(row[at("spark")], "4.1.2");
        let ansi = row[at("settings")].contains("spark.sql.ansi.enabled=true");
        let function = row[at("function")].clone();
        let declaration = lookup.candidates(&function)[0];
        if row[at("raised")] != "-" {
            assert!(
                declaration.properties().failure.for_mode(Some(ansi)),
                "{function} raised {} with ANSI {ansi} and is declared unable to fail",
                row[at("raised")]
            );
            raised.insert((function, ansi));
        }
    }
    assert_eq!(raised.len(), 7);
    let standin = learned();
    let columns = Columns::read();
    let mut checked = 0;
    for cell in cells().iter().filter(|cell| cell.answer == "ok") {
        if let Ours::Bound(signature, _) = answer(&lookup, &columns, cell, &standin) {
            let declared = lookup.candidates(&cell.function)[0].properties().failure;
            assert_eq!(
                signature.can_fail(),
                declared.for_mode(Some(cell.ansi)),
                "{}",
                cell.id
            );
            if raised.contains(&(cell.function.clone(), cell.ansi)) {
                assert!(signature.can_fail(), "{} binds as unable to fail", cell.id);
                checked += 1;
            }
        }
    }
    assert!(checked > 100, "{checked}");
    assert!(!Failure::WITH_ANSI.for_mode(Some(false)));
}
