use std::collections::BTreeMap;

use repark_function_api::{FunctionLookup, Output, Slot, Written};
use repark_testkit::stored::Typed;
use repark_types::Scalar;

use crate::arguments::split_call;
use crate::assembled::Assembled;
use crate::cells::{Call, Ours, call_for, ours, sets, shown_and_key, written};

const UNIT_FN2: &[&str] = &[
    "percentile_approx",
    "try_sum",
    "try_avg",
    "histogram_numeric",
    "nth_value",
];

const DEFAULT_ACCURACY: &str = "the analyzer binds no defaulted argument, so a two-argument percentile_approx names no accuracy 10000";

const IGNORE_NULLS: &str = "the dialect prints nth_value's flag as an argument where Spark prints ignore nulls after the call";

#[derive(Default)]
struct Compared {
    unit: Vec<String>,
    open: BTreeMap<&'static str, usize>,
    others: BTreeMap<String, (usize, String)>,
}

fn whole_name(lookup: &Assembled, name: &str, call: &Call) -> Option<String> {
    let positional = vec![Written::Positional; call.arguments.len()];
    let resolved = lookup.resolve(name, &positional).ok()?;
    let (display, key) = shown_and_key(lookup, name);
    let written = name.to_lowercase();
    let shown = if written == key { display } else { written };
    let parts: Vec<String> = resolved
        .slots
        .iter()
        .map(|slot| match slot {
            Slot::Given(index) => call.pretty.get(*index).cloned().unwrap_or_default(),
            Slot::Default(Scalar::String(text, _)) => text.clone(),
            Slot::Default(Scalar::Null(_)) => "NULL".to_string(),
            Slot::Default(value) => value.sql(),
        })
        .collect();
    Some(format!("{shown}({})", parts.join(", ")))
}

fn open_class(mine: &str, spark: &str) -> Option<&'static str> {
    let head = mine.strip_suffix(')')?;
    let percentile =
        mine.starts_with("percentile_approx(") || mine.starts_with("approx_percentile(");
    if percentile && spark == format!("{head}, 10000)") {
        return Some(DEFAULT_ACCURACY);
    }
    if !mine.starts_with("nth_value(") {
        return None;
    }
    let flagged = head
        .strip_suffix(", true")
        .map(|call| format!("{call}) ignore nulls"))
        .or_else(|| head.strip_suffix(", false").map(|call| format!("{call})")));
    (flagged.as_deref() == Some(spark)).then_some(IGNORE_NULLS)
}

fn compared() -> Compared {
    let lookup = Assembled::new();
    let mut out = Compared::default();
    for set in sets() {
        for answer in set.answers() {
            let Ok(typing) = answer.typing() else {
                continue;
            };
            let Some((name, parts)) = split_call(answer.request().question()) else {
                continue;
            };
            let Some(parts) = parts
                .iter()
                .map(|part| written(part))
                .collect::<Option<Vec<_>>>()
            else {
                continue;
            };
            let ntz =
                answer.provenance().setting("spark.sql.timestampType") == Some("TIMESTAMP_NTZ");
            let (_, key) = shown_and_key(&lookup, &name);
            for tuple in typing.tuples() {
                let Typed::Typed { name: spark, .. } = &tuple.answer else {
                    continue;
                };
                for ansi in [true, false] {
                    if !tuple.modes.covers(ansi) {
                        continue;
                    }
                    let call = call_for(typing, &parts, &tuple.tuple);
                    let Some(Ours::Bound {
                        output: Output::Value { .. },
                        ..
                    }) = ours(&lookup, &name, &call, ansi, ntz)
                    else {
                        continue;
                    };
                    let Some(mine) = whole_name(&lookup, &name, &call) else {
                        continue;
                    };
                    let theirs = spark.split(" OVER (").next().unwrap_or_default();
                    if mine == theirs {
                        continue;
                    }
                    if !UNIT_FN2.contains(&key.as_str()) {
                        let entry = out
                            .others
                            .entry(key.clone())
                            .or_insert((0, format!("ours {mine}, Spark {theirs}")));
                        entry.0 += 1;
                        continue;
                    }
                    match open_class(&mine, theirs) {
                        Some(class) => *out.open.entry(class).or_default() += 1,
                        None => out.unit.push(format!(
                            "{} {:?} {}: ours {mine}, Spark {theirs}",
                            answer.id(),
                            tuple.tuple,
                            if ansi { "ansi" } else { "legacy" }
                        )),
                    }
                }
            }
        }
    }
    out
}

#[test]
fn the_functions_of_unit_fn2_name_their_column_as_spark_does() {
    let found = compared();
    let total: usize = found.others.values().map(|(count, _)| count).sum();
    eprintln!(
        "other declared functions whose whole name differs: {} functions, {total} cell-modes",
        found.others.len()
    );
    let mut classes: Vec<(&String, &(usize, String))> = found.others.iter().collect();
    classes.sort_by(|a, b| b.1.0.cmp(&a.1.0).then(a.0.cmp(b.0)));
    for (key, (count, example)) in classes.iter().take(10) {
        eprintln!("  {count} {key}: {example}");
    }
    for (class, count) in &found.open {
        eprintln!("open {count}: {class}");
    }
    for line in &found.unit {
        eprintln!("  off {line}");
    }
    assert!(
        found.unit.is_empty(),
        "{} cell-modes of unit FN2's functions differ in their whole name",
        found.unit.len()
    );
    assert_eq!(
        found.open,
        BTreeMap::from([(DEFAULT_ACCURACY, 94), (IGNORE_NULLS, 12)])
    );
}
