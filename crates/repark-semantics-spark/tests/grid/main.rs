mod a5;
mod aggregated;
mod composed;
mod corpus;
mod correlated;
mod depth;
mod dml;
mod dta1;
mod dtt1;
mod dtx1;
mod fwg1;
mod gen2;
mod generated;
mod ic1;
mod joined;
mod lambdas;
mod measured;
mod metadata;
mod names2;
mod names2_time;
mod qual1;
mod rc;
mod rules;
mod sk1;
mod sk2;
mod sorted;
mod structs;
mod subqueried;
mod support;
mod synonyms;
mod tn1;
mod travelled;
mod typing;
mod units;
mod windowed;

use std::collections::BTreeMap;

use repark_testkit::stored::Answer;

use support::{answers, bind, functions, is_not_yet, rendered, world};

#[derive(Default, Debug)]
struct Tally {
    equal: usize,
    refused_equal: usize,
    not_yet: BTreeMap<String, usize>,
    off: Vec<String>,
}

fn case_sensitive(answer: &Answer) -> bool {
    answer.provenance().setting("spark.sql.caseSensitive") == Some("true")
}

fn judge(answer: &Answer, tally: &mut Tally, names_only: bool) {
    let request = answer.request();
    let world = world(request.setup());
    let lookup = functions();
    let mine = bind(&world, request.question(), case_sensitive(answer), &lookup);
    let id = answer.id().to_string();
    match (answer.binding(), mine) {
        (_, Err(error)) if is_not_yet(&error) => {
            let construct = error.parameter("construct").unwrap_or("?").to_string();
            *tally.not_yet.entry(construct).or_default() += 1;
        }
        (Ok(spark), Ok(statement)) => {
            let found = rendered(&statement);
            let names: Vec<String> = spark
                .columns()
                .iter()
                .map(|c| c.name().to_string())
                .collect();
            let types: Vec<_> = spark
                .columns()
                .iter()
                .map(|c| (c.data_type().clone(), c.nullable()))
                .collect();
            let same_names = names == found.names;
            let same_binding = names_only
                || (spark.bound() == found.bound.as_slice()
                    && spark.filters() == found.filters.as_slice()
                    && types == found.types);
            if same_names && same_binding {
                tally.equal += 1;
            } else {
                tally.off.push(format!(
                    "{id}: {} spark {:?} {:?} {names:?}; mine {:?} {:?} {:?}",
                    request.question(),
                    spark.bound(),
                    spark.filters(),
                    found.bound,
                    found.filters,
                    found.names
                ));
            }
        }
        (Ok(_), Err(error)) => tally.off.push(format!(
            "{id}: {} spark answered; mine refused {}",
            request.question(),
            error.message()
        )),
        (Err(_), Ok(statement)) => tally.off.push(format!(
            "{id}: {} spark refused {:?}; mine bound {:?}",
            request.question(),
            answer.error().ok().and_then(|e| e.condition_name()),
            rendered(&statement).bound
        )),
        (Err(_), Err(error)) => {
            let spark = answer.error().ok().and_then(|e| e.condition_name());
            if spark == Some(error.condition().name()) {
                tally.refused_equal += 1;
            } else {
                tally.off.push(format!(
                    "{id}: {} spark refused {spark:?}; mine refused {}",
                    request.question(),
                    error.message()
                ));
            }
        }
    }
}

fn tally_of(prefixes: &[&str], names_only: bool) -> Tally {
    let set = answers();
    let mut tally = Tally::default();
    for answer in set
        .answers()
        .iter()
        .filter(|a| prefixes.iter().any(|prefix| a.id().starts_with(prefix)))
    {
        judge(answer, &mut tally, names_only);
    }
    tally
}

#[test]
fn every_grid_cell_binds_as_spark_binds() {
    let tally = tally_of(&["b.", "x."], false);
    let not_yet: usize = tally.not_yet.values().sum();
    eprintln!(
        "grid: equal {} refused-equal {} not-yet {not_yet} {:?} off {}",
        tally.equal,
        tally.refused_equal,
        tally.not_yet,
        tally.off.len()
    );
    assert!(tally.off.is_empty(), "{}", tally.off.join("\n"));
    assert_eq!(tally.equal + tally.refused_equal + not_yet, 2_914);
    assert!(tally.equal + tally.refused_equal >= 2_000);
}

#[test]
fn output_names_of_the_written_classes_equal_spark() {
    let tally = tally_of(&["n."], true);
    let not_yet: usize = tally.not_yet.values().sum();
    eprintln!(
        "names: equal {} refused-equal {} not-yet {not_yet} {:?} off {}",
        tally.equal,
        tally.refused_equal,
        tally.not_yet,
        tally.off.len()
    );
    assert!(tally.off.is_empty(), "{}", tally.off.join("\n"));
    assert_eq!(tally.equal + tally.refused_equal + not_yet, 210);
}

#[test]
fn the_eight_top_level_cells_bind_as_spark_binds() {
    let tally = tally_of(&["g."], false);
    assert!(tally.off.is_empty(), "{}", tally.off.join("\n"));
    assert!(tally.not_yet.is_empty(), "{:?}", tally.not_yet);
    assert_eq!(tally.equal + tally.refused_equal, 16);
}
