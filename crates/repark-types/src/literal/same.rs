use repark_error::Error;

use super::Scalar;
use crate::collate::Collation;
use crate::failure::undecided;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Floats {
    Bits,
    Normalized,
}

fn f64_key(v: f64, floats: Floats) -> u64 {
    match floats {
        Floats::Normalized if v.is_nan() => f64::NAN.to_bits(),
        Floats::Normalized if v.to_bits() << 1 == 0 => 0,
        Floats::Bits | Floats::Normalized => v.to_bits(),
    }
}

fn f64_same(a: f64, b: f64, floats: Floats) -> bool {
    f64_key(a, floats) == f64_key(b, floats)
}

fn f32_same(a: f32, b: f32, floats: Floats) -> bool {
    f64_same(f64::from(a), f64::from(b), floats)
}

fn strings_same(a: &str, b: &str, collation: Collation, floats: Floats) -> Result<bool, Error> {
    if floats == Floats::Bits {
        return Ok(a == b);
    }
    collation
        .equals(a, b)
        .ok_or_else(|| undecided(&collation.name()))
}

fn pair_same<'a>(
    a: &'a Scalar,
    b: &'a Scalar,
    floats: Floats,
    pending: &mut Vec<(&'a Scalar, &'a Scalar)>,
) -> Result<bool, Error> {
    Ok(match (a, b) {
        (Scalar::Null(_), Scalar::Null(_)) => true,
        (Scalar::Boolean(x), Scalar::Boolean(y)) => x == y,
        (Scalar::Byte(x), Scalar::Byte(y)) => x == y,
        (Scalar::Short(x), Scalar::Short(y)) => x == y,
        (Scalar::Integer(x), Scalar::Integer(y)) | (Scalar::Date(x), Scalar::Date(y)) => x == y,
        (Scalar::Long(x), Scalar::Long(y))
        | (Scalar::Timestamp(x), Scalar::Timestamp(y))
        | (Scalar::TimestampNtz(x), Scalar::TimestampNtz(y)) => x == y,
        (Scalar::Float(x), Scalar::Float(y)) => f32_same(*x, *y, floats),
        (Scalar::Double(x), Scalar::Double(y)) => f64_same(*x, *y, floats),
        (Scalar::Decimal(x), Scalar::Decimal(y)) => x == y,
        (Scalar::String(x, cx), Scalar::String(y, cy)) => {
            cx == cy && strings_same(x, y, *cx, floats)?
        }
        (Scalar::Char(x), Scalar::Char(y)) => x == y,
        (Scalar::Binary(x), Scalar::Binary(y)) => x == y,
        (Scalar::Time(x), Scalar::Time(y)) => x == y,
        (Scalar::CalendarInterval(x), Scalar::CalendarInterval(y)) => x == y,
        (Scalar::YearMonthInterval(x), Scalar::YearMonthInterval(y)) => x == y,
        (Scalar::DayTimeInterval(x), Scalar::DayTimeInterval(y)) => x == y,
        (Scalar::Array(x), Scalar::Array(y)) => {
            pending.extend(x.elements.iter().zip(&y.elements));
            x.elements.len() == y.elements.len()
        }
        (Scalar::Struct(x), Scalar::Struct(y)) => {
            pending.extend(x.values.iter().zip(&y.values));
            x.values.len() == y.values.len()
        }
        (Scalar::Map(x), Scalar::Map(y)) => {
            for ((kx, vx), (ky, vy)) in x.entries.iter().zip(&y.entries) {
                pending.push((kx, ky));
                pending.push((vx, vy));
            }
            x.entries.len() == y.entries.len()
        }
        (
            Scalar::Null(_)
            | Scalar::Boolean(_)
            | Scalar::Byte(_)
            | Scalar::Short(_)
            | Scalar::Integer(_)
            | Scalar::Long(_)
            | Scalar::Float(_)
            | Scalar::Double(_)
            | Scalar::Decimal(_)
            | Scalar::String(..)
            | Scalar::Char(_)
            | Scalar::Binary(_)
            | Scalar::Date(_)
            | Scalar::Timestamp(_)
            | Scalar::TimestampNtz(_)
            | Scalar::Time(_)
            | Scalar::CalendarInterval(_)
            | Scalar::YearMonthInterval(_)
            | Scalar::DayTimeInterval(_)
            | Scalar::Array(_)
            | Scalar::Map(_)
            | Scalar::Struct(_),
            _,
        ) => false,
    })
}

fn same(a: &Scalar, b: &Scalar, floats: Floats) -> Result<bool, Error> {
    if !a.data_type().equals_ignore_field_ids(&b.data_type()) {
        return Ok(false);
    }
    let mut pending = vec![(a, b)];
    let mut undecidable: Option<Error> = None;
    while let Some((x, y)) = pending.pop() {
        match pair_same(x, y, floats, &mut pending) {
            Ok(true) => {}
            Ok(false) => return Ok(false),
            Err(error) => {
                undecidable.get_or_insert(error);
            }
        }
    }
    match undecidable {
        Some(error) => Err(error),
        None => Ok(true),
    }
}

impl Scalar {
    #[must_use]
    pub fn equals_exact(&self, other: &Scalar) -> bool {
        same(self, other, Floats::Bits).unwrap_or(false)
    }

    pub fn equals_null_safe(&self, other: &Scalar) -> Result<bool, Error> {
        same(self, other, Floats::Normalized)
    }

    pub fn equals_sql(&self, other: &Scalar) -> Result<Option<bool>, Error> {
        if self.is_null() || other.is_null() {
            return Ok(None);
        }
        self.equals_null_safe(other).map(Some)
    }
}

impl PartialEq for Scalar {
    fn eq(&self, other: &Self) -> bool {
        self.equals_exact(other)
    }
}
