use repark_function_api::{Coercion, CommonKind, Converted, Expect, Mode, Site};
use repark_types::{DataType, DayTimeField, DecimalType, Field, YearMonthField};

use crate::casts::force_nullable;
use crate::class::{Class, class_of};
use crate::common::{Width, decimal_of, wider_common};

pub struct SparkCoercion;

pub const EXPECTS: Site = Site::Rule("spark.expects_input_types");

#[must_use]
pub fn ansi_of(mode: &Mode) -> bool {
    mode.ansi().unwrap_or(true)
}

fn numeric(data_type: &DataType) -> bool {
    matches!(
        class_of(data_type),
        Class::Byte
            | Class::Short
            | Class::Int
            | Class::Long
            | Class::Float
            | Class::Double
            | Class::Decimal
    )
}

fn datetime(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Date | DataType::Timestamp | DataType::TimestampNtz | DataType::Time(_)
    )
}

fn atomic(data_type: &DataType) -> bool {
    !matches!(
        data_type,
        DataType::Null
            | DataType::CalendarInterval
            | DataType::Array { .. }
            | DataType::Map { .. }
            | DataType::Struct(_)
            | DataType::Geometry(_)
            | DataType::Geography(_)
    )
}

#[must_use]
pub fn default_concrete(expect: &Expect) -> Option<DataType> {
    Some(match expect {
        Expect::Any => return None,
        Expect::OneOf(choices) => return choices.first().and_then(default_concrete),
        Expect::Exact(data_type) => data_type.clone(),
        Expect::String => DataType::string(),
        Expect::Numeric | Expect::Fractional | Expect::NumericOrAnsiInterval => DataType::Double,
        Expect::Integral => DataType::Integer,
        Expect::Decimal => DataType::Decimal(DecimalType::new(38, 18).ok()?),
        Expect::Array => DataType::array(DataType::Null, true),
        Expect::Map => DataType::map(DataType::Null, DataType::Null, true),
        Expect::Struct => DataType::Struct(Vec::<Field>::new()),
        Expect::YearMonthInterval => {
            DataType::year_month(YearMonthField::Year, YearMonthField::Month).ok()?
        }
        Expect::DayTimeInterval => {
            DataType::day_time(DayTimeField::Day, DayTimeField::Second).ok()?
        }
        Expect::AnyTimestamp => DataType::Timestamp,
        Expect::Time => DataType::time(6).ok()?,
        Expect::Geometry => DataType::Geometry(repark_types::GeometrySrid::any()),
        Expect::Geography => DataType::Geography(repark_types::GeographySrid::any()),
    })
}

#[must_use]
pub fn store_assignable(from: &DataType, to: &DataType) -> bool {
    if from == to || matches!(from, DataType::Null) {
        return true;
    }
    match (from, to) {
        (_, DataType::String(_)) => atomic(from) || matches!(from, DataType::CalendarInterval),
        (
            DataType::Array {
                element: a,
                contains_null: an,
            },
            DataType::Array {
                element: b,
                contains_null: bn,
            },
        ) => (!*an || *bn) && store_assignable(a, b),
        (
            DataType::Map {
                key: ka,
                value: va,
                value_contains_null: an,
            },
            DataType::Map {
                key: kb,
                value: vb,
                value_contains_null: bn,
            },
        ) => (!*an || *bn) && store_assignable(ka, kb) && store_assignable(va, vb),
        (DataType::Struct(a), DataType::Struct(b)) => {
            a.len() == b.len()
                && a.iter().zip(b).all(|(fa, fb)| {
                    (!fa.nullable() || fb.nullable())
                        && store_assignable(fa.data_type(), fb.data_type())
                })
        }
        _ => (numeric(from) && numeric(to)) || (datetime(from) && datetime(to)),
    }
}

fn legacy_implicit(from: &DataType, expect: &Expect) -> Option<DataType> {
    if expect.accepts(from) {
        return Some(from.clone());
    }
    if let Some(choices) = spread(expect) {
        return legacy_implicit(from, &choices);
    }
    if matches!(from, DataType::Null) {
        return default_concrete(expect);
    }
    if let Expect::OneOf(choices) = expect {
        return choices
            .iter()
            .find_map(|choice| legacy_implicit(from, choice));
    }
    match (from, expect) {
        (DataType::String(a), Expect::Exact(DataType::String(b))) => (a == b).then(|| from.clone()),
        (DataType::String(_), Expect::Numeric) => Some(DataType::Double),
        (_, Expect::Decimal) if numeric(from) => decimal_of(from).map(DataType::Decimal),
        (_, Expect::Exact(target)) if numeric(from) && numeric(target) => Some(target.clone()),
        (_, Expect::Exact(target)) if datetime(from) && datetime(target) => Some(target.clone()),
        (_, Expect::AnyTimestamp) if datetime(from) => Some(DataType::Timestamp),
        (DataType::String(_), Expect::Decimal) => default_concrete(expect),
        (DataType::String(_), Expect::Exact(target)) if numeric(target) || datetime(target) => {
            Some(target.clone())
        }
        (DataType::String(_), Expect::AnyTimestamp) => Some(DataType::Timestamp),
        (DataType::String(_), Expect::Exact(DataType::Binary)) => Some(DataType::Binary),
        (_, Expect::Exact(DataType::String(collation))) if atomic(from) => {
            Some(DataType::String(*collation))
        }
        (_, Expect::String) if atomic(from) => Some(DataType::string()),
        (
            DataType::Array { element, .. },
            Expect::Exact(DataType::Array {
                element: to,
                contains_null: true,
            }),
        ) => legacy_implicit(element, &Expect::Exact(to.as_ref().clone()))
            .map(|found| DataType::array(found, true)),
        _ => None,
    }
}

fn spread(expect: &Expect) -> Option<Expect> {
    matches!(expect, Expect::NumericOrAnsiInterval).then(|| {
        Expect::OneOf(vec![
            Expect::Numeric,
            Expect::YearMonthInterval,
            Expect::DayTimeInterval,
        ])
    })
}

fn ansi_implicit(from: &DataType, expect: &Expect) -> Option<DataType> {
    if expect.accepts(from) {
        return Some(from.clone());
    }
    if let Some(choices) = spread(expect) {
        return ansi_implicit(from, &choices);
    }
    if let Expect::OneOf(choices) = expect {
        return choices
            .iter()
            .find_map(|choice| ansi_implicit(from, choice));
    }
    match (from, expect) {
        (_, Expect::Decimal) if numeric(from) => decimal_of(from).map(DataType::Decimal),
        (DataType::String(a), Expect::Exact(DataType::String(b))) => (a == b).then(|| from.clone()),
        (DataType::String(_), Expect::String)
        | (DataType::Float | DataType::Double | DataType::Decimal(_), Expect::Integral) => None,
        (DataType::String(_), Expect::Exact(target)) if atomic(target) => Some(target.clone()),
        (DataType::String(_), Expect::Numeric | Expect::Decimal | Expect::AnyTimestamp) => {
            default_concrete(expect)
        }
        _ => {
            let concrete = default_concrete(expect)?;
            store_assignable(from, &concrete).then_some(concrete)
        }
    }
}

#[must_use]
pub fn implicit_type(from: &DataType, expect: &Expect, ansi: bool) -> Option<DataType> {
    if ansi {
        ansi_implicit(from, expect)
    } else {
        legacy_implicit(from, expect)
    }
}

fn dated(from: &DataType, to: &Expect, ansi: bool) -> Option<DataType> {
    let date = to.accepts(&DataType::Date);
    match from {
        DataType::String(_) | DataType::Timestamp | DataType::TimestampNtz if date => {
            Some(DataType::Date)
        }
        DataType::String(_) if ansi && to.accepts(&DataType::Integer) => Some(DataType::Integer),
        DataType::Null
        | DataType::Boolean
        | DataType::Byte
        | DataType::Short
        | DataType::Integer
        | DataType::Long
        | DataType::Float
        | DataType::Double
        | DataType::Decimal(_)
        | DataType::String(_)
        | DataType::Char(_)
        | DataType::Varchar(_)
        | DataType::Binary
        | DataType::Date
        | DataType::Timestamp
        | DataType::TimestampNtz
        | DataType::Time(_)
        | DataType::CalendarInterval
        | DataType::YearMonthInterval(_)
        | DataType::DayTimeInterval(_)
        | DataType::Array { .. }
        | DataType::Map { .. }
        | DataType::Struct(_)
        | DataType::Variant
        | DataType::Geometry(_)
        | DataType::Geography(_) => None,
    }
}

#[must_use]
pub fn width_of(kind: CommonKind) -> Width {
    match kind {
        CommonKind::Tightest => Width::Tightest,
        CommonKind::WiderWithoutStringPromotion => Width::WiderWithoutStrings,
        CommonKind::Wider | CommonKind::Concat | CommonKind::Arithmetic => Width::Wider,
    }
}

impl Coercion for SparkCoercion {
    fn implicit(&self, from: &DataType, to: &Expect, site: Site, mode: &Mode) -> Option<Converted> {
        let ansi = ansi_of(mode);
        let expects =
            site == EXPECTS || site == Site::Rule("mask") || site == Site::Rule("date_add");
        if matches!(from, DataType::Null) && expects {
            return default_concrete(to).map(Converted::null_literal);
        }
        let target = if site == Site::Rule("date_add") {
            dated(from, to, ansi)?
        } else if site == Site::Rule("arithmetic") && !ansi && matches!(from, DataType::String(_)) {
            DataType::Double
        } else if expects {
            return None;
        } else {
            implicit_type(from, to, ansi)?
        };
        let may_be_null = force_nullable(from, &target);
        Some(Converted::new(target, may_be_null))
    }

    fn common(&self, types: &[DataType], kind: CommonKind, mode: &Mode) -> Option<DataType> {
        if kind == CommonKind::Arithmetic {
            if types.iter().all(|t| matches!(t, DataType::Null)) {
                return Some(DataType::Double);
            }
            let found = wider_common(types, width_of(kind), ansi_of(mode))?;
            let arithmetic = Expect::OneOf(vec![
                Expect::Numeric,
                Expect::YearMonthInterval,
                Expect::DayTimeInterval,
            ]);
            let first = types.first().cloned().unwrap_or(DataType::Null);
            let same = types.iter().all(|t| t.equals_ignore_nullability(&first));
            let promoted = ansi_of(mode) && types.iter().any(|t| matches!(t, DataType::String(_)));
            return (arithmetic.accepts(&found) || same || promoted).then_some(found);
        }
        wider_common(types, width_of(kind), ansi_of(mode))
    }

    fn may_be_null(&self, from: &DataType, to: &DataType, _mode: &Mode) -> bool {
        force_nullable(from, to)
    }
}
