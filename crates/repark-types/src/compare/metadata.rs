use crate::columns::{Metadata, MetadataValue};

#[derive(Clone, Copy, PartialEq, Eq)]
enum Place {
    Entry,
    Item,
}

#[derive(Clone, Copy)]
enum Number {
    Long(i64),
    Double(f64),
}

fn number(value: &MetadataValue) -> Option<Number> {
    match value {
        MetadataValue::Long(x) => Some(Number::Long(*x)),
        MetadataValue::Double(x) => Some(Number::Double(*x)),
        MetadataValue::Null
        | MetadataValue::Boolean(_)
        | MetadataValue::String(_)
        | MetadataValue::Metadata(_)
        | MetadataValue::Array(_) => None,
    }
}

fn canonical_bits(value: f64) -> u64 {
    if value.is_nan() {
        f64::NAN.to_bits()
    } else {
        value.to_bits()
    }
}

#[expect(
    clippy::cast_precision_loss,
    reason = "Scala compares a Long with a Double as two doubles"
)]
fn as_double(value: i64) -> f64 {
    value as f64
}

#[expect(
    clippy::float_cmp,
    reason = "Spark's metadata equality is Scala's numeric ==, exact"
)]
fn numbers_equal(a: &MetadataValue, b: &MetadataValue, place: Place) -> Option<bool> {
    let (x, y) = (number(a)?, number(b)?);
    Some(match (x, y, place) {
        (Number::Long(x), Number::Long(y), Place::Entry | Place::Item) => x == y,
        (Number::Double(x), Number::Double(y), Place::Entry) => x == y,
        (Number::Double(x), Number::Double(y), Place::Item) => {
            canonical_bits(x) == canonical_bits(y)
        }
        (Number::Long(x), Number::Double(y), Place::Entry) => as_double(x) == y,
        (Number::Double(x), Number::Long(y), Place::Entry) => x == as_double(y),
        (Number::Long(_), Number::Double(_), Place::Item)
        | (Number::Double(_), Number::Long(_), Place::Item) => false,
    })
}

pub(super) fn spark_equals(left: &Metadata, right: &Metadata) -> bool {
    let mut objects = vec![(left, right)];
    let mut values: Vec<(&MetadataValue, &MetadataValue, Place)> = Vec::new();
    loop {
        if let Some((one, other)) = objects.pop() {
            if std::ptr::eq(one, other) {
                continue;
            }
            if one.0.len() != other.0.len() {
                return false;
            }
            for (key, mine) in &one.0 {
                let Some(theirs) = other.0.get(key) else {
                    return false;
                };
                values.push((mine, theirs, Place::Entry));
            }
            continue;
        }
        let Some((mine, theirs, place)) = values.pop() else {
            return true;
        };
        if let Some(equal) = numbers_equal(mine, theirs, place) {
            if !equal {
                return false;
            }
            continue;
        }
        let equal = match mine {
            MetadataValue::Null => matches!(theirs, MetadataValue::Null),
            MetadataValue::Boolean(flag) => {
                matches!(theirs, MetadataValue::Boolean(o) if flag == o)
            }
            MetadataValue::String(text) => matches!(theirs, MetadataValue::String(o) if text == o),
            MetadataValue::Metadata(inner) => {
                if let MetadataValue::Metadata(o) = theirs {
                    objects.push((inner, o));
                    true
                } else {
                    false
                }
            }
            MetadataValue::Array(items) => {
                if let MetadataValue::Array(o) = theirs {
                    values.extend(items.iter().zip(o).map(|(l, r)| (l, r, Place::Item)));
                    items.len() == o.len()
                } else {
                    false
                }
            }
            MetadataValue::Long(_) | MetadataValue::Double(_) => false,
        };
        if !equal {
            return false;
        }
    }
}
