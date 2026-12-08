use std::mem::discriminant;

use repark_error::text::{print_value, read_value};

use super::generate::Gen;
use crate::literal::{ArrayValue, Equality, MapValue, Scalar, StructValue};
use crate::logical::DataType;

const PAIRS: usize = 200_000;

fn float_sibling(value: f32, pick: usize) -> f32 {
    [
        value,
        -value,
        f32::NAN,
        f32::from_bits(0x7f80_0001),
        0.0,
        -0.0,
    ][pick % 6]
}

fn double_sibling(value: f64, pick: usize) -> f64 {
    [
        value,
        -value,
        f64::NAN,
        f64::from_bits(0xfff0_0000_0000_0007),
        0.0,
        -0.0,
    ][pick % 6]
}

fn string_sibling(text: &str, pick: usize) -> String {
    match pick % 5 {
        0 => text.to_uppercase(),
        1 => format!("{text} "),
        2 => text.to_lowercase(),
        3 => format!("{text}x"),
        _ => text.to_string(),
    }
}

fn sibling(value: &Scalar, generator: &mut Gen) -> Scalar {
    let pick = generator.below(12);
    match value {
        Scalar::Float(v) => Scalar::Float(float_sibling(*v, pick)),
        Scalar::Double(v) => Scalar::Double(double_sibling(*v, pick)),
        Scalar::String(text, collation) => Scalar::String(string_sibling(text, pick), *collation),
        Scalar::Integer(v) if pick == 0 => Scalar::Integer(v.wrapping_add(1)),
        Scalar::Array(array) => {
            let data_type = value.data_type();
            let DataType::Array {
                element,
                contains_null,
            } = &data_type
            else {
                return value.clone();
            };
            let mut items: Vec<Scalar> = array
                .elements()
                .iter()
                .map(|item| sibling(item, generator))
                .collect();
            if pick == 1 {
                items.reverse();
            }
            ArrayValue::new(element.as_ref().clone(), *contains_null, items)
                .map_or_else(|_| value.clone(), Scalar::Array)
        }
        Scalar::Map(map) => {
            let data_type = value.data_type();
            let DataType::Map {
                key,
                value: item,
                value_contains_null,
            } = &data_type
            else {
                return value.clone();
            };
            let mut entries: Vec<(Scalar, Scalar)> = map
                .entries()
                .iter()
                .map(|(k, v)| (k.clone(), sibling(v, generator)))
                .collect();
            if pick < 6 {
                entries.reverse();
            }
            MapValue::new(
                key.as_ref().clone(),
                item.as_ref().clone(),
                *value_contains_null,
                entries,
            )
            .map_or_else(|_| value.clone(), Scalar::Map)
        }
        Scalar::Struct(structure) => {
            let data_type = value.data_type();
            let DataType::Struct(fields) = &data_type else {
                return value.clone();
            };
            let values = structure
                .values()
                .iter()
                .map(|item| sibling(item, generator))
                .collect();
            StructValue::new(fields.clone(), values).map_or_else(|_| value.clone(), Scalar::Struct)
        }
        Scalar::Null(_)
        | Scalar::Boolean(_)
        | Scalar::Byte(_)
        | Scalar::Short(_)
        | Scalar::Integer(_)
        | Scalar::Long(_)
        | Scalar::Decimal(_)
        | Scalar::Char(_)
        | Scalar::Binary(_)
        | Scalar::Date(_)
        | Scalar::Timestamp(_)
        | Scalar::TimestampNtz(_)
        | Scalar::Time(_)
        | Scalar::CalendarInterval(_)
        | Scalar::YearMonthInterval(_)
        | Scalar::DayTimeInterval(_) => value.clone(),
    }
}

fn kind(answer: &Equality) -> String {
    match answer {
        Equality::NotComparable(error) => format!("refused {}", error.condition().name()),
        Equality::Equal | Equality::Unequal | Equality::Unknown | Equality::Undecided(_) => {
            format!("{:?}", discriminant(answer))
        }
    }
}

fn check_pair(a: &Scalar, b: &Scalar) -> [Equality; 3] {
    let answers = [a.equal_to(b), a.equal_null_safe(b), a.same_group(b)];
    let mirrored = [b.equal_to(a), b.equal_null_safe(a), b.same_group(a)];
    for (one, other) in answers.iter().zip(&mirrored) {
        assert_eq!(kind(one), kind(other), "not symmetric: {a:?} {b:?}");
    }
    if !a.is_null() && !b.is_null() {
        assert_eq!(
            kind(&answers[0]),
            kind(&answers[1]),
            "= and <=> differ: {a:?} {b:?}"
        );
    }
    assert!(
        !matches!(answers[1], Equality::Unknown) && !matches!(answers[2], Equality::Unknown),
        "<=> and grouping always answer: {a:?} {b:?}"
    );
    if a.is_identical(b) {
        assert!(b.is_identical(a));
        assert!(
            matches!(
                answers[0],
                Equality::Equal | Equality::Unknown | Equality::NotComparable(_)
            ) && matches!(answers[1], Equality::Equal | Equality::NotComparable(_))
                && matches!(answers[2], Equality::Equal | Equality::NotComparable(_)),
            "identical values compare {answers:?}: {a:?}"
        );
    }
    answers
}

#[test]
fn every_comparison_answers_and_keeps_its_laws_on_generated_pairs() {
    let mut generator = Gen::new(11);
    let (mut pairs, mut equal, mut undecided, mut refused) = (0, 0, 0, 0);
    while pairs < PAIRS {
        let a = generator.scalar(0);
        let b = sibling(&a, &mut generator);
        let c = sibling(&b, &mut generator);
        let reflexive = a.same_group(&a);
        assert!(
            matches!(reflexive, Equality::Equal | Equality::NotComparable(_)),
            "grouping is not reflexive: {a:?}"
        );
        assert!(a.is_identical(&a.clone()));
        let text = print_value(&a).expect("a stored text");
        let back: Scalar = read_value(&text).expect("the stored form reads back");
        assert!(back.is_identical(&a), "{text}");
        let ab = check_pair(&a, &b);
        let bc = check_pair(&b, &c);
        let ac = check_pair(&a, &c);
        if ab[2] == Equality::Equal && bc[2] == Equality::Equal {
            assert_eq!(
                ac[2],
                Equality::Equal,
                "grouping is not transitive: {a:?} {b:?} {c:?}"
            );
        }
        for answers in [&ab, &bc, &ac] {
            equal += usize::from(answers[2] == Equality::Equal);
            undecided += usize::from(matches!(answers[2], Equality::Undecided(_)));
            refused += usize::from(matches!(answers[1], Equality::NotComparable(_)));
        }
        pairs += 3;
    }
    assert!(equal > PAIRS / 10, "{equal} equal pairs");
    assert_eq!(generator.values.len(), 22, "{:?}", generator.values);
    assert!(
        undecided > 0 && refused > 0,
        "{undecided} undecided, {refused} refused"
    );
}
