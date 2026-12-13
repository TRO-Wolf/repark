use std::collections::BTreeMap;

use repark_analyzer::{Dialect, OrderStyle, Shape, ShapedOrder};
use repark_function_api::{CallStyle, Declaration, Kind, Mode, Output, Setting, Slot, WithinGroup};
use repark_semantics_spark::Spark;
use repark_testkit::stored::Typed;
use repark_types::{DataType, Scalar};

use crate::arguments::{resolve_call, split_call};
use crate::assembled::Assembled;
use crate::cells::{Call, Ours, call_for, ours, sets, shown_and_key, snapshot, written};

const ALIAS: &str = "Spark prints an alias registered with setAlias as written; the analyzer prints the declaration's name";

const DATEPART: &str =
    "Spark prints datepart as datepart(FIELD FROM source) and date_part by its written alias";

const LOWER_CASE: &str =
    "Spark prints the two-argument floor and ceil, and the ceiling alias, in lower case";

const TRIM: &str = "Spark prints a two-argument trim as TRIM(LEADING, TRAILING or BOTH x FROM y)";

const UNDECLARED: &str =
    "a literal default Spark's constructor fills in is not yet declared optional";

const BY_TYPE: &str =
    "the pad default depends on the input's type, a space for a string and X'00' for a binary";

const EXPRESSION: &str =
    "Spark's default is an expression or a text made from the call, not a literal";

const ENTRIES: &str = "Spark names from_json with a MAP schema entries";

const LAMBDA: &str =
    "Spark prints a lambda variable as namedlambdavariable(); the test kit's text names x";

const COLLATED: &str =
    "Spark prints a string literal cast to another argument's collation as 'x' collate NAME";

const FLAG: &str = "Spark prints an ignoreNulls flag as ignore nulls after the call, or not at all";

const INTERVAL: &str = "Spark prints a SECOND interval literal with two digits";

const NULL_TEXT: &str = "a NULL-typed argument: the test kit's text for it is not Spark's";

const OPEN: &[(&str, usize, &str)] = &[
    ("aes_decrypt", 286, UNDECLARED),
    ("aes_encrypt", 286, UNDECLARED),
    ("aggregate", 6, LAMBDA),
    ("array_append", 8, COLLATED),
    ("array_contains", 8, COLLATED),
    ("array_join", 22, COLLATED),
    ("array_position", 8, COLLATED),
    ("assert_true", 6, EXPRESSION),
    ("bit_and", 2, NULL_TEXT),
    ("bit_or", 2, NULL_TEXT),
    ("bit_xor", 2, NULL_TEXT),
    ("bround", 40, UNDECLARED),
    ("ceil", 320, LOWER_CASE),
    ("chr", 80, ALIAS),
    ("concat_ws", 32, COLLATED),
    ("convert_timezone", 200, EXPRESSION),
    ("date_part", 410, DATEPART),
    ("datediff", 142, ALIAS),
    ("dayofmonth", 50, ALIAS),
    ("exists", 34, LAMBDA),
    ("filter", 48, LAMBDA),
    ("floor", 168, LOWER_CASE),
    ("forall", 34, LAMBDA),
    ("format_string", 495, ALIAS),
    ("from_json", 104, ENTRIES),
    ("from_unixtime", 112, UNDECLARED),
    ("getbit", 236, ALIAS),
    ("lag", 32, FLAG),
    ("lead", 16, FLAG),
    ("length", 590, ALIAS),
    ("locate", 656, ALIAS),
    ("log", 76, EXPRESSION),
    ("lower", 216, ALIAS),
    ("lpad", 282, BY_TYPE),
    ("ltrim", 286, TRIM),
    ("make_dt_interval", 422, UNDECLARED),
    ("make_interval", 78, UNDECLARED),
    ("make_ym_interval", 42, UNDECLARED),
    ("map_filter", 2, LAMBDA),
    ("map_zip_with", 2, LAMBDA),
    ("mask", 32, COLLATED),
    ("months_between", 78, UNDECLARED),
    ("nth_value", 12, FLAG),
    ("ntile", 20, UNDECLARED),
    ("nvl", 296, ALIAS),
    ("power", 188, ALIAS),
    ("raise_error", 78, EXPRESSION),
    ("reduce", 6, LAMBDA),
    ("regexp_like", 20, ALIAS),
    ("round", 76, UNDECLARED),
    ("rpad", 218, BY_TYPE),
    ("rtrim", 286, TRIM),
    ("sequence", 38, INTERVAL),
    ("sha1", 38, ALIAS),
    ("signum", 178, ALIAS),
    ("size", 42, ALIAS),
    ("sort_array", 76, UNDECLARED),
    ("substring", 594, ALIAS),
    ("to_unix_timestamp", 46, UNDECLARED),
    ("transform", 48, LAMBDA),
    ("transform_keys", 2, LAMBDA),
    ("transform_values", 2, LAMBDA),
    ("trim", 284, TRIM),
    ("try_add", 6, NULL_TEXT),
    ("try_make_interval", 76, UNDECLARED),
    ("try_mod", 6, NULL_TEXT),
    ("try_multiply", 6, NULL_TEXT),
    ("try_parse_url", 20, NULL_TEXT),
    ("try_subtract", 6, NULL_TEXT),
    ("unix_timestamp", 48, EXPRESSION),
    ("upper", 158, ALIAS),
    ("zip_with", 6, LAMBDA),
];

#[derive(Default)]
struct Compared {
    off: BTreeMap<String, (usize, String)>,
}

fn template(name: &str, count: usize) -> String {
    let slots: Vec<String> = (0..count).map(|at| format!("\u{1}{at}\u{1}")).collect();
    format!("{name}({})", slots.join(", "))
}

fn displayed(declaration: &Declaration, count: usize) -> Option<String> {
    let (display, style) = declaration.display();
    (display != declaration.id().name() && matches!(style, CallStyle::Function))
        .then(|| template(display, count))
}

fn whole_name(
    lookup: &Assembled,
    name: &str,
    call: &Call,
    conversions: &[Vec<String>],
    ansi: bool,
) -> Option<String> {
    let (declaration, slots) = resolve_call(lookup, name, call.arguments.len()).ok()?;
    let mut types: Vec<DataType> = Vec::new();
    let mut arguments: Vec<Shape> = Vec::new();
    for (at, slot) in slots.iter().enumerate() {
        match slot {
            Slot::Given(index) => {
                types.push(call.arguments.get(*index)?.data_type.clone());
                let nulled = conversions
                    .get(at)
                    .and_then(|chain| chain.first())
                    .is_some_and(|step| step.starts_with("null "));
                arguments.push(if nulled {
                    Shape::Literal(Scalar::Null(DataType::Null))
                } else {
                    Shape::Alias(call.pretty.get(*index)?.clone())
                });
            }
            Slot::Default(value) => {
                types.push(value.data_type());
                arguments.push(Shape::Literal(value.clone()));
            }
        }
    }
    if matches!(
        declaration.kind(),
        Kind::Aggregate(shape) if shape.within_group == WithinGroup::Required
    ) && arguments.len() == 2
    {
        let mut iter = arguments.into_iter();
        let col = iter.next()?;
        let pct = iter.next()?;
        let aggregate = Shape::Call {
            function: declaration.id().clone(),
            arguments: vec![pct],
            spelled: None,
        };
        return Spark.output().name(&Shape::WithinGroup {
            aggregate: Box::new(aggregate),
            order: vec![ShapedOrder {
                value: col,
                ascending: true,
                nulls_first: true,
            }],
            style: OrderStyle::Direction,
            collation: None,
        });
    }
    let rules = Spark.rules(&snapshot(ansi)).ok()?;
    let cast_mode = Mode::new(vec![Setting::Ansi(ansi)]).ok()?;
    let mut spelled = rules
        .types
        .spelled(declaration.id(), &types, &cast_mode)
        .or_else(|| displayed(declaration, types.len()));
    match declaration.kind() {
        Kind::Aggregate(_) => {
            if let Some((shown, count)) = Spark.aggregates().spelled(name, arguments.len()) {
                spelled = Some(template(&shown, count));
            }
        }
        Kind::Window(_) => {
            let padded = Spark
                .windows()
                .padded(declaration.id().name(), call.arguments.len());
            arguments.extend(padded.into_iter().map(Shape::Literal));
        }
        Kind::Scalar | Kind::Generator(_) => {}
    }
    Spark.output().name(&Shape::Call {
        function: declaration.id().clone(),
        arguments,
        spelled,
    })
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
                        conversions,
                    }) = ours(&lookup, &name, &call, ansi, ntz)
                    else {
                        continue;
                    };
                    let Some(mine) = whole_name(&lookup, &name, &call, &conversions, ansi) else {
                        continue;
                    };
                    let theirs = spark.split(" OVER (").next().unwrap_or_default();
                    if mine == theirs {
                        continue;
                    }
                    let entry = out.off.entry(key.clone()).or_insert((
                        0,
                        format!(
                            "{} {:?} {}: ours {mine}, Spark {theirs}",
                            answer.id(),
                            tuple.tuple,
                            if ansi { "ansi" } else { "legacy" }
                        ),
                    ));
                    entry.0 += 1;
                }
            }
        }
    }
    out
}

#[test]
fn every_declared_function_names_its_column_as_spark_does_outside_the_stored_classes() {
    let found = compared();
    let total: usize = found.off.values().map(|(count, _)| count).sum();
    eprintln!(
        "declared functions whose whole name differs: {} functions, {total} cell-modes",
        found.off.len()
    );
    let mut classes: Vec<(&String, &(usize, String))> = found.off.iter().collect();
    classes.sort_by(|a, b| b.1.0.cmp(&a.1.0).then(a.0.cmp(b.0)));
    for (key, (count, example)) in &classes {
        eprintln!("  {count} {key}: {example}");
    }
    let counted: BTreeMap<String, usize> = found
        .off
        .iter()
        .map(|(key, (count, _))| (key.clone(), *count))
        .collect();
    let stored: BTreeMap<String, usize> = OPEN
        .iter()
        .map(|(key, count, _)| ((*key).to_string(), *count))
        .collect();
    assert_eq!(counted, stored);
}
