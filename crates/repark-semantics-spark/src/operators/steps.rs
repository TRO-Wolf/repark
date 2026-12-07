use repark_function_api::{Bound, Conversion, Converted, Expect, Output, RuleInput};
use repark_types::DataType;

use crate::casts::force_nullable;
use crate::class::{Class, class_of};
use crate::common::{decimal_of, tightest};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Side {
    pub original: DataType,
    pub data_type: DataType,
    pub null_literal: bool,
    pub nullable: bool,
    pub forced: bool,
    pub steps: Vec<DataType>,
}

impl Side {
    pub fn cast(&mut self, target: &DataType) {
        if self.data_type != *target {
            self.data_type = target.clone();
            self.steps.push(target.clone());
        }
    }

    pub fn force(&mut self, target: &DataType) {
        self.cast(target);
        self.forced = true;
        if self.steps.last() != Some(target) {
            self.steps.push(target.clone());
        }
    }
}

#[must_use]
pub fn sides(input: &RuleInput<'_>) -> Vec<Side> {
    input
        .arguments
        .iter()
        .map(|argument| Side {
            original: argument.data_type.clone(),
            data_type: argument.data_type.clone(),
            null_literal: false,
            nullable: argument.nullable,
            forced: false,
            steps: Vec::new(),
        })
        .collect()
}

#[must_use]
pub fn ansi(input: &RuleInput<'_>) -> bool {
    input.mode.ansi().unwrap_or(true)
}

#[must_use]
pub fn converted(side: &Side) -> Conversion {
    if side.null_literal {
        return Conversion::Cast(Converted::null_literal(side.data_type.clone()));
    }
    if side.data_type == side.original && !side.forced {
        return Conversion::Keep;
    }
    Conversion::Cast(Converted::new(
        side.data_type.clone(),
        force_nullable(&side.original, &side.data_type),
    ))
}

#[must_use]
pub fn conversions(all: &[Side]) -> Vec<Conversion> {
    all.iter().map(converted).collect()
}

#[must_use]
pub fn nullable_after(side: &Side) -> bool {
    if side.null_literal {
        return true;
    }
    side.nullable || force_nullable(&side.original, &side.data_type)
}

#[must_use]
pub fn bound(all: &[Side], data_type: DataType, nullable: bool) -> Bound {
    Bound {
        conversions: conversions(all),
        output: Output::Value {
            data_type,
            nullable,
        },
    }
}

#[must_use]
pub fn is_string(data_type: &DataType) -> bool {
    matches!(data_type, DataType::String(_))
}

#[must_use]
pub fn is_integral(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Byte | DataType::Short | DataType::Integer | DataType::Long
    )
}

#[must_use]
pub fn numeric(data_type: &DataType) -> bool {
    is_numeric(data_type)
}

#[must_use]
pub fn is_numeric(data_type: &DataType) -> bool {
    is_integral(data_type)
        || matches!(
            data_type,
            DataType::Float | DataType::Double | DataType::Decimal(_)
        )
}

#[must_use]
pub fn is_interval(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::CalendarInterval | DataType::YearMonthInterval(_) | DataType::DayTimeInterval(_)
    )
}

#[must_use]
pub fn atomic(data_type: &DataType) -> bool {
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
pub fn wider_for_string(left: &DataType, right: &DataType) -> Option<DataType> {
    match (left, right) {
        (DataType::String(_), other) | (other, DataType::String(_))
            if !matches!(other, DataType::String(_)) =>
        {
            match class_of(other) {
                Class::Byte | Class::Short | Class::Int | Class::Long => Some(DataType::Long),
                Class::Float | Class::Double | Class::Decimal => Some(DataType::Double),
                Class::Null => Some(if is_string(left) { left } else { right }.clone()),
                Class::YearMonth | Class::DayTime => None,
                Class::Boolean
                | Class::String
                | Class::Char
                | Class::Varchar
                | Class::Binary
                | Class::Date
                | Class::Timestamp
                | Class::TimestampNtz
                | Class::Time
                | Class::CalendarInterval
                | Class::Variant
                | Class::Array
                | Class::Map
                | Class::Struct
                | Class::Geometry
                | Class::Geography => atomic(other).then(|| other.clone()),
            }
        }
        (DataType::String(a), DataType::String(b)) => (a == b).then(|| left.clone()),
        _ => None,
    }
}

pub fn promote_both(all: &mut [Side], target: &DataType) {
    for side in all.iter_mut() {
        if matches!(side.data_type, DataType::Null) {
            side.data_type = target.clone();
            side.null_literal = true;
        } else {
            side.cast(target);
        }
    }
}

pub fn ansi_strings(all: &mut [Side]) -> bool {
    let [left, right] = all else {
        return false;
    };
    match wider_for_string(&left.data_type, &right.data_type) {
        Some(target) if left.data_type != target || right.data_type != target => {
            promote_both(all, &target);
            true
        }
        Some(_) | None => false,
    }
}

pub fn decimal_precision(all: &mut [Side]) -> bool {
    let [left, right] = all else {
        return false;
    };
    if left.data_type.equals_ignore_nullability(&right.data_type) {
        return false;
    }
    match (&left.data_type, &right.data_type) {
        (narrow, DataType::Decimal(_)) if is_integral(narrow) => {
            let target = decimal_of(narrow).map(DataType::Decimal);
            target.is_some_and(|target| {
                left.cast(&target);
                true
            })
        }
        (DataType::Decimal(_), narrow) if is_integral(narrow) => {
            let target = decimal_of(narrow).map(DataType::Decimal);
            target.is_some_and(|target| {
                right.cast(&target);
                true
            })
        }
        (DataType::Float | DataType::Double, DataType::Decimal(_)) => {
            right.cast(&DataType::Double);
            true
        }
        (DataType::Decimal(_), DataType::Float | DataType::Double) => {
            left.cast(&DataType::Double);
            true
        }
        _ => false,
    }
}

pub fn implicit_casts(all: &mut [Side], accepts: &Expect, ansi: bool) -> bool {
    let [left, right] = all else {
        return false;
    };
    let decimal = |t: &DataType| matches!(t, DataType::Decimal(_));
    let handles = match (&left.data_type, &right.data_type) {
        (DataType::Decimal(_), DataType::Null) | (DataType::Null, DataType::Decimal(_)) => true,
        (a, b) => !decimal(a) && !decimal(b) && a != b,
    };
    if !handles {
        return false;
    }
    let Some(common) = tightest(&left.data_type, &right.data_type, ansi) else {
        return false;
    };
    if !accepts.accepts(&common) {
        return false;
    }
    let before = (left.data_type.clone(), right.data_type.clone());
    left.cast(&common);
    right.cast(&common);
    before != (left.data_type.clone(), right.data_type.clone())
}
