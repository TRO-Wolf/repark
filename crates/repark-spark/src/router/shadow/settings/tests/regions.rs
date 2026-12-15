use std::collections::BTreeMap;
use std::fmt::Debug;
use std::str::FromStr;

use repark_conf::region_ids;

use super::super::zone_rules;
use super::WITHOUT_RULES;

const SPARK_OFFSETS: &str = include_str!("spark_offsets.tsv");
const LISTED_WITH_RULES: usize = 590;

struct Recorded {
    instants: Vec<i64>,
    offsets: BTreeMap<&'static str, Vec<i32>>,
}

fn numbers<T>(row: &str) -> Vec<T>
where
    T: FromStr,
    T::Err: Debug,
{
    row.split(' ')
        .map(|number| number.parse().expect("a recorded number"))
        .collect()
}

fn recorded() -> Recorded {
    let mut lines = SPARK_OFFSETS.lines();
    let instants = lines
        .next()
        .and_then(|header| header.strip_prefix("instant\t"))
        .map(numbers)
        .expect("the instants row");
    let offsets = lines
        .map(|line| {
            let (region, row) = line.split_once('\t').expect("a region row");
            (region, numbers(row))
        })
        .collect();
    Recorded { instants, offsets }
}

#[test]
fn every_listed_region_keeps_the_offsets_spark_gives_it() {
    let spark = recorded();
    assert_eq!(spark.instants.len(), 24);
    let rules = zone_rules();
    let mut wrong = Vec::new();
    let mut compared = 0;
    for region in region_ids() {
        let Some(found) = rules.rules().region(region) else {
            assert!(WITHOUT_RULES.contains(&region), "{region} has no rules");
            continue;
        };
        let Some(want) = spark.offsets.get(region) else {
            wrong.push(format!("{region}: no recorded row"));
            continue;
        };
        assert_eq!(want.len(), spark.instants.len(), "{region}");
        compared += 1;
        for (at, want) in spark.instants.iter().zip(want) {
            let offset = found.offset_at(*at);
            if offset != *want {
                wrong.push(format!("{region} at {at}: {offset} against Spark {want}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{} wrong: {wrong:#?}", wrong.len());
    assert_eq!(compared, LISTED_WITH_RULES);
}

#[test]
fn every_recorded_region_is_a_listed_one() {
    let listed: Vec<&str> = region_ids().collect();
    let spark = recorded();
    let unlisted: Vec<&&str> = spark
        .offsets
        .keys()
        .filter(|region| !listed.contains(region))
        .collect();
    assert!(unlisted.is_empty(), "{unlisted:?}");
}
