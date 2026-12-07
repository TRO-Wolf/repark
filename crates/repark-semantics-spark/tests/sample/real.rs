use repark_semantics_spark::SparkCoercion;

use crate::declare::sample;
use crate::sample::{answer, cells, compare, learned, prepare};
use crate::support::Columns;

const KNOWN: &[(&str, &str)] = &[
    (
        "size",
        "with a real coercion the sample's declaration gives a non-null result where Spark's is nullable",
    ),
    (
        "bit_count",
        "with a real coercion the sample's declaration converts BOOLEAN, which Spark refuses, and gives a non-null result where Spark's is nullable",
    ),
    (
        "sum",
        "Spark accepts TIMESTAMP (a DOUBLE result); the sample's declaration names only NUMERIC or ANSI INTERVAL",
    ),
    (
        "avg",
        "Spark accepts TIMESTAMP (a DOUBLE result); the sample's declaration names only NUMERIC or ANSI INTERVAL",
    ),
    (
        "array_contains",
        "Spark widens ARRAY<INT> with a DECIMAL; the sample's declaration asks for the same element type",
    ),
];

#[test]
fn the_sample_holds_with_the_real_tables() {
    let lookup = sample();
    let columns = Columns::read();
    let learned_tables = learned();
    let all = cells();
    let mut problems = Vec::new();
    let mut named = 0;
    let mut differed = Vec::new();
    for cell in &all {
        let observed = prepare(&lookup, &columns, cell, &SparkCoercion)
            .map(|prepared| prepared.observed)
            .unwrap_or_default();
        let real = compare(
            cell,
            &answer(&lookup, &columns, cell, &SparkCoercion),
            &observed,
        );
        let measured = compare(
            cell,
            &answer(&lookup, &columns, cell, &learned_tables),
            &observed,
        );
        if real != measured {
            differed.push(format!("{}: real {real:?}; stand-in {measured:?}", cell.id));
        }
        if let Some(problem) = real {
            if KNOWN.iter().any(|(function, _)| *function == cell.function) {
                named += 1;
            } else {
                problems.push(format!("{}: {problem}", cell.id));
            }
        }
    }
    eprintln!(
        "sample: {} cells; with the real tables {} differ from Spark in the functions KNOWN names, {} elsewhere; {} answered unlike the stand-in",
        all.len(),
        named,
        problems.len(),
        differed.len()
    );
    for line in &differed {
        eprintln!("  differed {line}");
    }
    for line in problems.iter().take(40) {
        eprintln!("  off {line}");
    }
    assert!(all.len() >= 3000);
    assert!(problems.is_empty());
}
