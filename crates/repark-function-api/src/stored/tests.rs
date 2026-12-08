use repark_error::stack::Deep;
use repark_error::text::{Text, print_value, read_value};
use repark_types::{DataType, Field, FieldId};

use crate::id::{FunctionId, Origin};
use crate::mode::{Mode, Setting, TimestampKind};
use crate::rule::{Column, Output};
use crate::signature::ResolvedSignature;

fn ids() -> Vec<FunctionId> {
    vec![
        FunctionId::builtin("abs").unwrap(),
        FunctionId::builtin("+").unwrap(),
        FunctionId::new(Origin::Session(7), "my fn \"q\" `x`").unwrap(),
        FunctionId::new(Origin::Session(u64::MAX), "é").unwrap(),
    ]
}

fn modes() -> Vec<Mode> {
    vec![
        Mode::default(),
        Mode::new(vec![Setting::Ansi(true)]).unwrap(),
        Mode::new(vec![
            Setting::TimeZone("America/New_York".to_string()),
            Setting::Ansi(false),
            Setting::TimestampType(TimestampKind::Ntz),
            Setting::DecimalPrecisionLoss(true),
            Setting::LegacySizeOfNull(false),
            Setting::LegacyStatisticalAggregate(true),
        ])
        .unwrap(),
        Mode::new(vec![Setting::TimestampType(TimestampKind::Ltz)]).unwrap(),
    ]
}

fn types() -> Vec<DataType> {
    vec![
        DataType::Integer,
        DataType::string(),
        DataType::decimal(38, 10).unwrap(),
        DataType::array(DataType::map(DataType::Long, DataType::Double, false), true),
        DataType::Struct(vec![
            Field::new("a", DataType::Boolean, false),
            Field::new("b\"c", DataType::Date, true),
        ]),
    ]
}

fn signatures() -> Vec<ResolvedSignature> {
    let mut all = Vec::new();
    for (index, id) in ids().into_iter().enumerate() {
        for (mode_index, mode) in modes().into_iter().enumerate() {
            let arguments: Vec<DataType> = types().into_iter().take(index + mode_index).collect();
            let output = if mode_index % 2 == 0 {
                Output::Value {
                    data_type: types().swap_remove(mode_index),
                    nullable: index % 2 == 0,
                }
            } else {
                Output::Columns(vec![
                    Column {
                        name: "col".to_string(),
                        data_type: DataType::Long,
                        nullable: false,
                    },
                    Column {
                        name: String::new(),
                        data_type: types().swap_remove(index),
                        nullable: true,
                    },
                ])
            };
            all.push(
                ResolvedSignature::new(id.clone(), arguments, output, mode, index % 3 == 0)
                    .unwrap(),
            );
        }
    }
    all
}

fn round_trip<T: Text + PartialEq + std::fmt::Debug>(value: &T) {
    let text = print_value(value).expect("a stored text");
    assert_eq!(
        text,
        print_value(value).expect("a stored text"),
        "the print changed on a second run"
    );
    let back: T = read_value(&text).unwrap_or_else(|e| panic!("{text}: {}", e.message()));
    assert_eq!(&back, value, "{text}");
}

#[test]
fn ids_modes_and_signatures_read_back_equal() {
    for id in ids() {
        round_trip(&id);
    }
    for mode in modes() {
        round_trip(&mode);
    }
    let all = signatures();
    assert_eq!(all.len(), 16);
    for signature in &all {
        round_trip(signature);
    }
    assert_eq!(
        print_value(&FunctionId::builtin("abs").unwrap()).expect("a stored text"),
        "(function builtin \"abs\")\n"
    );
    assert_eq!(
        print_value(&Mode::new(vec![Setting::Ansi(true)]).unwrap()).expect("a stored text"),
        "(mode [(ansi true)])\n"
    );
}

#[test]
fn the_three_types_compare_and_clone_through_the_depth_trait() {
    let depth = repark_error::stack::Depth::START;
    for signature in signatures() {
        let copy = signature.clone_at(depth);
        assert!(copy.eq_at(&signature, depth));
        let shown = format!("{:?}", repark_error::stack::At(&signature, depth));
        assert_eq!(shown, format!("{signature:?}"));
    }
    let left = FunctionId::builtin("abs").unwrap();
    let right = FunctionId::builtin("abs2").unwrap();
    assert!(!left.eq_at(&right, depth));
    let first = Mode::default();
    assert!(!first.eq_at(&Mode::new(vec![Setting::Ansi(true)]).unwrap(), depth));
}

#[test]
fn a_damaged_text_is_refused() {
    let refused = [
        ("", "the text ends early"),
        ("(function builtin)", "expected a string"),
        ("(function builtin \"ABS\")", "invalid function id"),
        ("(function builtin \"\")", "invalid function id"),
        ("(function (session -1) \"f\")", "expected an integer"),
        ("(function native \"f\")", "expected an origin"),
        ("(function builtin \"f\") x", "text follows"),
        ("(mode [(ansi true) (ansi false)])", "invalid mode"),
        ("(mode [(ansi maybe)])", "expected true or false"),
        ("(mode [(colour true)])", "unknown setting"),
        ("(mode [(timestamp_type utc)])", "expected ltz or ntz"),
        ("(mode [(time_zone \"\")])", "invalid mode"),
        ("(mode [(ansi true)]", "the text ends early"),
    ];
    for (text, needle) in refused {
        let message = if text.starts_with("(mode") {
            read_value::<Mode>(text).err()
        } else {
            read_value::<FunctionId>(text).err()
        }
        .unwrap_or_else(|| panic!("{text} was read"))
        .message();
        assert!(message.contains(needle), "{text}: {message}");
    }
    let good = print_value(&signatures().swap_remove(11)).expect("a stored text");
    let with_id = good.replace(
        "(field \"a\" boolean false)",
        "(field \"a\" boolean false :id 3)",
    );
    assert_ne!(with_id, good);
    let message = read_value::<ResolvedSignature>(&with_id)
        .err()
        .map(|e| e.message())
        .unwrap_or_default();
    assert!(message.contains("invalid resolved signature"), "{message}");
    let unknown_output = good.replacen(":output (", ":output (nothing ", 1);
    assert_ne!(unknown_output, good);
    assert!(read_value::<ResolvedSignature>(&unknown_output).is_err());
    let field_with_id = Field::new("a", DataType::Integer, true).with_id(FieldId::new(3));
    assert!(field_with_id.id().is_some());
}

#[test]
fn every_cut_of_a_signature_text_is_refused_and_never_panics() {
    for signature in signatures().iter().take(6) {
        let text = print_value(signature).expect("a stored text");
        let chars: Vec<char> = text.chars().collect();
        for cut in 0..chars.len() {
            let mut damaged: String = chars.iter().take(cut).collect();
            damaged.extend(chars.iter().skip(cut + 1));
            if let Ok(back) = read_value::<ResolvedSignature>(&damaged) {
                assert_eq!(
                    read_value::<ResolvedSignature>(&print_value(&back).expect("a stored text"))
                        .ok(),
                    Some(back)
                );
            }
            let prefix: String = chars.iter().take(cut).collect();
            if prefix.trim_end() != text.trim_end() {
                assert!(
                    read_value::<ResolvedSignature>(&prefix).is_err(),
                    "{prefix}"
                );
            }
        }
    }
}
