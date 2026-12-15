use repark_error::{Condition, Error};

use super::{CharValue, MapValue, Scalar};
use crate::collate::Collation;
use crate::failure::{refuse, undecided};
use crate::logical::DataType;

mod key;

pub(super) use key::check_keys;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Equality {
    Equal,
    Unequal,
    Unknown,
    Undecided(Collation),
    NotComparable(Error),
}

impl Equality {
    pub fn into_result(self) -> Result<Option<bool>, Error> {
        match self {
            Self::Equal => Ok(Some(true)),
            Self::Unequal => Ok(Some(false)),
            Self::Unknown => Ok(None),
            Self::Undecided(collation) => Err(undecided(&collation.name())),
            Self::NotComparable(error) => Err(error),
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    Sql,
    NullSafe,
    Grouping,
}

enum Step {
    Same,
    Differ,
    Open(Collation),
}

fn quoted(data_type: &DataType) -> String {
    format!("\"{}\"", data_type.sql())
}

fn expression(a: &Scalar, b: &Scalar, mode: Mode) -> String {
    let operator = if mode == Mode::Sql { "=" } else { "<=>" };
    format!("\"({} {operator} {})\"", a.sql(), b.sql())
}

fn reach(data_type: &DataType) -> (bool, bool, bool, bool) {
    let (mut map, mut calendar, mut variant, mut collated) = (false, false, false, false);
    for node in data_type.distinct_parts() {
        match node {
            DataType::Map { .. } => map = true,
            DataType::CalendarInterval => calendar = true,
            DataType::Variant => variant = true,
            DataType::String(collation) => collated |= !collation.is_utf8_binary(),
            DataType::Null
            | DataType::Boolean
            | DataType::Byte
            | DataType::Short
            | DataType::Integer
            | DataType::Long
            | DataType::Float
            | DataType::Double
            | DataType::Decimal(_)
            | DataType::Char(_)
            | DataType::Varchar(_)
            | DataType::Binary
            | DataType::Date
            | DataType::Timestamp
            | DataType::TimestampNtz
            | DataType::TimestampNs
            | DataType::TimestampTzNs
            | DataType::Time(_)
            | DataType::YearMonthInterval(_)
            | DataType::DayTimeInterval(_)
            | DataType::Array { .. }
            | DataType::Struct(_)
            | DataType::Geometry(_)
            | DataType::Geography(_) => {}
        }
    }
    (map, calendar, variant, collated)
}

fn comparable(a: &Scalar, b: &Scalar, mode: Mode) -> Result<bool, Error> {
    let (left, right) = (a.data_type(), b.data_type());
    if !left.equals_structurally(&right, true) {
        if mode == Mode::Grouping {
            return Err(crate::failure::mismatch(&left.sql(), &right.sql()));
        }
        return Err(refuse(
            Condition::DatatypeMismatchBinaryOpDiffTypes,
            &[
                ("sqlExpr", expression(a, b, mode)),
                ("left", quoted(&left)),
                ("right", quoted(&right)),
            ],
        ));
    }
    let (map, calendar, variant, collated) = reach(&left);
    if mode == Mode::Grouping {
        if variant {
            return Err(refuse(
                Condition::GroupExpressionTypeIsNotOrderable,
                &[
                    ("sqlExpr", format!("\"{}\"", a.sql())),
                    ("dataType", quoted(&left)),
                ],
            ));
        }
        if calendar && collated {
            return Err(refuse(
                Condition::DatatypeCannotOrder,
                &[("dataType", "PhysicalCalendarIntervalType".to_string())],
            ));
        }
        return Ok(!collated);
    }
    if !(map || calendar || variant) {
        return Ok(false);
    }
    let operator = if mode == Mode::Sql { "`=`" } else { "`<=>`" };
    Err(refuse(
        Condition::DatatypeMismatchInvalidOrderingType,
        &[
            ("sqlExpr", expression(a, b, mode)),
            ("functionName", operator.to_string()),
            ("dataType", quoted(&left)),
        ],
    ))
}

pub(super) fn f64_key(v: f64) -> u64 {
    if v.is_nan() {
        f64::NAN.to_bits()
    } else if v.to_bits() << 1 == 0 {
        0
    } else {
        v.to_bits()
    }
}

pub(super) fn f32_key(v: f32) -> u32 {
    if v.is_nan() {
        f32::NAN.to_bits()
    } else if v.to_bits() << 1 == 0 {
        0
    } else {
        v.to_bits()
    }
}

fn strings(a: &str, b: &str, collation: Collation) -> Step {
    match collation.equals(a, b) {
        Some(true) => Step::Same,
        Some(false) => Step::Differ,
        None => Step::Open(collation),
    }
}

fn chars(a: &CharValue, b: &CharValue) -> bool {
    a.content() == b.content() && a.length == b.length && a.padded == b.padded
}

fn maps<'a>(
    x: &'a MapValue,
    y: &'a MapValue,
    pending: &mut Vec<(&'a Scalar, &'a Scalar)>,
    exact_keys: bool,
) -> Step {
    let (left, right) = (key::sorted_keys(x), key::sorted_keys(y));
    let open = left.open.or(right.open);
    let same_keys = left.keys.len() == right.keys.len()
        && left.keys.iter().zip(&right.keys).all(|(p, q)| p.0 == q.0);
    if !same_keys {
        return open.map_or(Step::Differ, Step::Open);
    }
    for ((_, i), (_, j)) in left.keys.iter().zip(&right.keys) {
        if let (Some(a), Some(b)) = (x.entries.get(*i), y.entries.get(*j)) {
            if exact_keys && key::exact_key(&a.0) != key::exact_key(&b.0) {
                return Step::Differ;
            }
            pending.push((&a.1, &b.1));
        }
    }
    Step::Same
}

fn pair<'a>(
    left: &'a Scalar,
    right: &'a Scalar,
    pending: &mut Vec<(&'a Scalar, &'a Scalar)>,
    exact_keys: bool,
) -> Step {
    let same = match (left, right) {
        (Scalar::Null(_), Scalar::Null(_)) => true,
        (Scalar::Boolean(x), Scalar::Boolean(y)) => x == y,
        (Scalar::Byte(x), Scalar::Byte(y)) => x == y,
        (Scalar::Short(x), Scalar::Short(y)) => x == y,
        (Scalar::Integer(x), Scalar::Integer(y)) | (Scalar::Date(x), Scalar::Date(y)) => x == y,
        (Scalar::Long(x), Scalar::Long(y))
        | (Scalar::Timestamp(x), Scalar::Timestamp(y))
        | (Scalar::TimestampNtz(x), Scalar::TimestampNtz(y)) => x == y,
        (Scalar::Float(x), Scalar::Float(y)) => f32_key(*x) == f32_key(*y),
        (Scalar::Double(x), Scalar::Double(y)) => f64_key(*x) == f64_key(*y),
        (Scalar::Decimal(x), Scalar::Decimal(y)) => x.unscaled == y.unscaled,
        (Scalar::String(x, c), Scalar::String(y, _)) => return strings(x, y, *c),
        (Scalar::Char(x), Scalar::Char(y)) => chars(x, y),
        (Scalar::Binary(x), Scalar::Binary(y)) => x == y,
        (Scalar::Time(x), Scalar::Time(y)) => x.nanos == y.nanos,
        (Scalar::CalendarInterval(x), Scalar::CalendarInterval(y)) => x == y,
        (Scalar::YearMonthInterval(x), Scalar::YearMonthInterval(y)) => x.months == y.months,
        (Scalar::DayTimeInterval(x), Scalar::DayTimeInterval(y)) => x.micros == y.micros,
        (Scalar::Array(x), Scalar::Array(y)) => {
            pending.extend(x.elements.iter().zip(&y.elements));
            x.elements.len() == y.elements.len()
        }
        (Scalar::Struct(x), Scalar::Struct(y)) => {
            pending.extend(x.values.iter().zip(&y.values));
            x.values.len() == y.values.len()
        }
        (Scalar::Map(x), Scalar::Map(y)) => return maps(x, y, pending, exact_keys),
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
    };
    if same { Step::Same } else { Step::Differ }
}

fn compare(a: &Scalar, b: &Scalar, mode: Mode) -> Equality {
    let exact_keys = match comparable(a, b, mode) {
        Ok(stable) => stable,
        Err(error) => return Equality::NotComparable(error),
    };
    let (left_null, right_null) = (a.is_null(), b.is_null());
    if left_null || right_null {
        return match mode {
            Mode::Sql => Equality::Unknown,
            Mode::NullSafe | Mode::Grouping if left_null && right_null => Equality::Equal,
            Mode::NullSafe | Mode::Grouping => Equality::Unequal,
        };
    }
    let mut pending = vec![(a, b)];
    let mut open = None;
    while let Some((x, y)) = pending.pop() {
        match pair(x, y, &mut pending, exact_keys) {
            Step::Same => {}
            Step::Differ => return Equality::Unequal,
            Step::Open(collation) => {
                open.get_or_insert(collation);
            }
        }
    }
    open.map_or(Equality::Equal, Equality::Undecided)
}

fn identical_pair<'a>(
    a: &'a Scalar,
    b: &'a Scalar,
    pending: &mut Vec<(&'a Scalar, &'a Scalar)>,
) -> bool {
    match (a, b) {
        (Scalar::Float(x), Scalar::Float(y)) => x.to_bits() == y.to_bits(),
        (Scalar::Double(x), Scalar::Double(y)) => x.to_bits() == y.to_bits(),
        (Scalar::String(x, cx), Scalar::String(y, cy)) => x == y && cx == cy,
        (Scalar::Decimal(x), Scalar::Decimal(y)) => x == y,
        (Scalar::Time(x), Scalar::Time(y)) => x == y,
        (Scalar::YearMonthInterval(x), Scalar::YearMonthInterval(y)) => x == y,
        (Scalar::DayTimeInterval(x), Scalar::DayTimeInterval(y)) => x == y,
        (Scalar::Null(x), Scalar::Null(y)) => x.equals_exact(y),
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
        ) => matches!(pair(a, b, pending, false), Step::Same),
    }
}

impl Scalar {
    #[must_use]
    pub fn equal_to(&self, other: &Scalar) -> Equality {
        compare(self, other, Mode::Sql)
    }

    #[must_use]
    pub fn equal_null_safe(&self, other: &Scalar) -> Equality {
        compare(self, other, Mode::NullSafe)
    }

    #[must_use]
    pub fn same_group(&self, other: &Scalar) -> Equality {
        compare(self, other, Mode::Grouping)
    }

    #[must_use]
    pub fn is_identical(&self, other: &Scalar) -> bool {
        if !self.data_type().equals_exact(&other.data_type()) {
            return false;
        }
        let mut pending = vec![(self, other)];
        while let Some((x, y)) = pending.pop() {
            if !identical_pair(x, y, &mut pending) {
                return false;
            }
        }
        true
    }
}

impl PartialEq for Scalar {
    fn eq(&self, other: &Self) -> bool {
        self.is_identical(other)
    }
}
