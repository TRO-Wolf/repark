use std::collections::BTreeSet;

use repark_error::Condition;
use repark_error::text::read_value;
use repark_function_api::{Argument, Declaration, MAX_ARGUMENTS, Mode};
use repark_semantics_spark::SparkCoercion;
use repark_types::{DataType, Field, MAX_NESTING, Scalar};

use crate::assembled::{FAMILIES, family};
use crate::cells::{mode, sets};

const SECOND: &[&str] = &[
    "(decimal 5 5)",
    "(decimal 3 2)",
    "(decimal 19 0)",
    "(decimal 30 15)",
    "(decimal 38 37)",
    "(decimal 4 0)",
    "(string \"UNICODE_CI_AI\")",
    "(string \"en_CI\")",
    "(string \"UNICODE_RTRIM\")",
    "(string \"de\")",
    "(array (array int false) false)",
    "(array (array long false) false)",
    "(array (struct (field \"a\" int false) (field \"b\" string false)) false)",
    "(struct (field \"a\" int false) (field \"b\" (struct (field \"c\" int false)) false))",
    "(struct (field \"a\" long false) (field \"b\" (struct (field \"c\" (decimal 10 2) true)) false))",
    "(struct (field \"x\" int false) (field \"y\" int false))",
    "(map int string false)",
    "(map long string false)",
    "(map string (array int false) false)",
    "(array date false)",
    "(array timestamp false)",
    "(array (decimal 10 2) true)",
    "(array (string \"UTF8_LCASE\") false)",
    "(struct (field \"A\" long false) (field \"b\" (struct (field \"C\" int false)) false))",
    "(array (array (array int false) false) false)",
    "(char 3)",
    "(varchar 5)",
    "(time 6)",
];

pub fn classes() -> Vec<(DataType, bool)> {
    let mut seen: BTreeSet<String> = BTreeSet::new();
    let mut out = Vec::new();
    for set in sets() {
        for answer in set.answers() {
            let Ok(typing) = answer.typing() else {
                continue;
            };
            for field in typing.columns() {
                let key = format!("{:?} {}", field.data_type(), field.nullable());
                if seen.insert(key) {
                    out.push((field.data_type().clone(), field.nullable()));
                }
            }
        }
    }
    for text in SECOND {
        let data_type: DataType =
            read_value(text).unwrap_or_else(|error| panic!("{text}: {error}"));
        out.push((data_type, false));
    }
    out
}

fn nested(depth: usize) -> DataType {
    let mut data_type = DataType::Integer;
    for level in 0..depth {
        data_type = match level % 3 {
            0 => DataType::array(data_type, level % 2 == 0),
            1 => DataType::map(DataType::string(), data_type, true),
            _ => DataType::Struct(vec![Field::new("f", data_type, true)]),
        };
    }
    data_type
}

fn counts(declaration: &Declaration) -> Vec<usize> {
    let mut out = BTreeSet::new();
    for signature in declaration.signatures() {
        let low = signature.required_count();
        let high = match signature.repeated {
            Some(minimum) => minimum.max(signature.parameters.len()) + 2,
            None => signature.parameters.len(),
        };
        for count in low..=high.min(low + 3) {
            out.insert(count);
        }
    }
    out.into_iter().collect()
}

fn answered(declaration: &Declaration, arguments: &[Argument], settings: &Mode) -> bool {
    match declaration.bind(arguments, settings, &SparkCoercion::default()) {
        Ok(_) => true,
        Err(refusal) => {
            assert!(
                Condition::ALL.contains(&refusal.condition)
                    && refusal.condition != Condition::InternalError,
                "{} refused with {:?}",
                declaration.id(),
                refusal
            );
            false
        }
    }
}

fn drive(declaration: &Declaration, classes: &[(DataType, bool)]) -> (usize, usize) {
    let mut calls = 0;
    let mut bound = 0;
    let modes = [mode(true, false), mode(false, false)];
    let base = Argument::column(DataType::string(), true);
    for count in counts(declaration) {
        let positions: Vec<usize> = (0..count.min(4)).collect();
        for &first in &positions {
            for &second in positions.iter().filter(|second| **second > first) {
                let mut arguments = vec![base.clone(); count];
                for (left, left_null) in classes {
                    arguments[first] = Argument::column(left.clone(), *left_null);
                    for (right, right_null) in classes {
                        arguments[second] = Argument::column(right.clone(), *right_null);
                        for settings in &modes {
                            calls += 1;
                            bound += usize::from(answered(declaration, &arguments, settings));
                        }
                    }
                }
            }
            for (data_type, nullable) in classes {
                let mut arguments = vec![base.clone(); count];
                arguments[first] = Argument::column(data_type.clone(), *nullable);
                let mut constant = arguments.clone();
                constant[first] = Argument::constant(Scalar::Null(data_type.clone()));
                for settings in &modes {
                    calls += 2;
                    bound += usize::from(answered(declaration, &arguments, settings));
                    bound += usize::from(answered(declaration, &constant, settings));
                }
            }
        }
        if count >= 3 {
            let mut state: u64 = 0x5eed_0f01;
            for _ in 0..400 {
                let arguments: Vec<Argument> = (0..count)
                    .map(|_| {
                        state = state
                            .wrapping_mul(6_364_136_223_846_793_005)
                            .wrapping_add(1);
                        let at = usize::try_from(state >> 33).unwrap_or(0) % classes.len();
                        Argument::column(classes[at].0.clone(), classes[at].1)
                    })
                    .collect();
                for settings in &modes {
                    calls += 1;
                    bound += usize::from(answered(declaration, &arguments, settings));
                }
            }
        }
    }
    (calls, bound)
}

#[test]
fn every_declared_rule_answers_every_pair_of_type_classes_in_both_modes() {
    let classes = classes();
    assert!(classes.len() >= 57, "{} classes", classes.len());
    let mut calls = 0;
    let mut bound = 0;
    let mut functions = 0;
    for name in FAMILIES {
        for declaration in family(name) {
            let (made, answered) = drive(&declaration, &classes);
            calls += made;
            bound += answered;
            functions += 1;
        }
    }
    eprintln!(
        "totality: {} type classes, {functions} functions, {calls} binds, {bound} bound",
        classes.len()
    );
}

#[test]
fn no_rule_crashes_on_a_deep_type_or_a_long_argument_list() {
    let worker = std::thread::Builder::new()
        .stack_size(2 * 1024 * 1024)
        .spawn(|| {
            let deep = nested(MAX_NESTING);
            let modes = [mode(true, false), mode(false, false)];
            let mut checked = 0;
            for name in FAMILIES {
                for declaration in family(name) {
                    for count in counts(&declaration) {
                        for at in 0..count {
                            let mut arguments =
                                vec![Argument::column(DataType::Integer, true); count];
                            arguments[at] = Argument::column(deep.clone(), true);
                            for settings in &modes {
                                answered(&declaration, &arguments, settings);
                                checked += 1;
                            }
                        }
                    }
                    let long = vec![Argument::column(DataType::Integer, true); MAX_ARGUMENTS + 1];
                    answered(&declaration, &long, &modes[0]);
                    checked += 1;
                }
            }
            checked
        })
        .expect("a worker thread");
    let checked = worker.join().expect("no panic on a 2 MiB stack");
    assert!(checked > 0);
}
