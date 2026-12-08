use repark_analyzer::{Replaced, Rewrite};
use repark_function_api::Argument;
use repark_types::{DataType, DecimalValue, Scalar};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Round {
    Floor,
    Ceil,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Beyond {
    True,
    False,
}

pub struct RewriteRow {
    pub function: &'static str,
    pub decimal_right: bool,
    pub round: Round,
    pub below_long: Beyond,
    pub above_long: Beyond,
    pub cells: &'static [&'static str],
}

const fn row(
    function: &'static str,
    decimal_right: bool,
    round: Round,
    below_long: Beyond,
    above_long: Beyond,
    cells: &'static [&'static str],
) -> RewriteRow {
    RewriteRow {
        function,
        decimal_right,
        round,
        below_long,
        above_long,
        cells,
    }
}

pub static LITERAL_REWRITES: &[RewriteRow] = &[
    row(
        ">",
        true,
        Round::Floor,
        Beyond::True,
        Beyond::False,
        &["lit.gt.r09:4", "lit.gt.r13:4", "lit.gt.r16:4"],
    ),
    row(
        ">=",
        true,
        Round::Ceil,
        Beyond::True,
        Beyond::False,
        &["lit.ge.r09:4", "lit.ge.r13:4", "lit.ge.r16:4"],
    ),
    row(
        "<",
        true,
        Round::Ceil,
        Beyond::False,
        Beyond::True,
        &["lit.lt.r09:4", "lit.lt.r13:4", "lit.lt.r16:4"],
    ),
    row(
        "<=",
        true,
        Round::Floor,
        Beyond::False,
        Beyond::True,
        &["lit.le.r09:4", "lit.le.r13:4", "lit.le.r16:4"],
    ),
    row(
        ">",
        false,
        Round::Ceil,
        Beyond::False,
        Beyond::True,
        &["lit.gt.l09:4", "lit.gt.l13:4", "lit.gt.l16:4"],
    ),
    row(
        ">=",
        false,
        Round::Floor,
        Beyond::False,
        Beyond::True,
        &["lit.ge.l09:4", "lit.ge.l13:4", "lit.ge.l16:4"],
    ),
    row(
        "<",
        false,
        Round::Floor,
        Beyond::True,
        Beyond::False,
        &["lit.lt.l09:4", "lit.lt.l13:4", "lit.lt.l16:4"],
    ),
    row(
        "<=",
        false,
        Round::Ceil,
        Beyond::True,
        Beyond::False,
        &["lit.le.l09:4", "lit.le.l13:4", "lit.le.l16:4"],
    ),
];

fn decimal_literal(argument: &Argument) -> Option<DecimalValue> {
    match &argument.value {
        Some(Scalar::Decimal(value)) => Some(*value),
        Some(_) | None => None,
    }
}

fn integral(argument: &Argument) -> bool {
    matches!(
        argument.data_type,
        DataType::Byte | DataType::Short | DataType::Integer | DataType::Long
    )
}

fn rounded(value: DecimalValue, round: Round) -> i128 {
    let scale = u32::from(value.data_type().scale());
    let unit = 10_i128.pow(scale);
    let unscaled = value.unscaled();
    match round {
        Round::Floor => unscaled.div_euclid(unit),
        Round::Ceil => -(-unscaled).div_euclid(unit),
    }
}

fn exceeds(value: DecimalValue, bound: i64, above: bool) -> bool {
    let scale = u32::from(value.data_type().scale());
    let Some(limit) = i128::from(bound).checked_mul(10_i128.pow(scale)) else {
        return false;
    };
    if above {
        value.unscaled() > limit
    } else {
        value.unscaled() < limit
    }
}

fn beyond(found: Beyond) -> Replaced {
    Replaced::Value(Scalar::Boolean(found == Beyond::True))
}

#[must_use]
pub fn replaced(function: &str, arguments: &[Argument]) -> Option<Replaced> {
    let [left, right] = arguments else {
        return None;
    };
    let (decimal_right, value) = match (decimal_literal(left), decimal_literal(right)) {
        (None, Some(value)) if integral(left) => (true, value),
        (Some(value), None) if integral(right) => (false, value),
        (Some(_) | None, Some(_) | None) => return None,
    };
    let row = LITERAL_REWRITES
        .iter()
        .find(|row| row.function == function && row.decimal_right == decimal_right)?;
    if exceeds(value, i64::MIN, false) {
        return Some(beyond(row.below_long));
    }
    if exceeds(value, i64::MAX, true) {
        return Some(beyond(row.above_long));
    }
    let whole = i64::try_from(rounded(value, row.round)).ok()?;
    let literal = Some(Scalar::Long(whole));
    Some(Replaced::Arguments(if decimal_right {
        vec![None, literal]
    } else {
        vec![literal, None]
    }))
}

pub struct BooleanRow {
    pub function: &'static str,
    pub one: bool,
    pub cells: &'static [&'static str],
}

pub static BOOLEAN_EQUALITY: &[BooleanRow] = &[
    BooleanRow {
        function: "=",
        one: true,
        cells: &["lit.eq.r01:1", "lit.eq.l01:1"],
    },
    BooleanRow {
        function: "=",
        one: false,
        cells: &["lit.eq.r00:1", "lit.eq.l00:1"],
    },
    BooleanRow {
        function: "<=>",
        one: true,
        cells: &["lit.nseq.r01:1", "lit.nseq.l01:1"],
    },
    BooleanRow {
        function: "<=>",
        one: false,
        cells: &["lit.nseq.r00:1", "lit.nseq.l00:1"],
    },
];

fn numeric_one_or_zero(argument: &Argument) -> Option<bool> {
    let value = match argument.value.as_ref()? {
        Scalar::Byte(value) => i128::from(*value),
        Scalar::Short(value) => i128::from(*value),
        Scalar::Integer(value) => i128::from(*value),
        Scalar::Long(value) => i128::from(*value),
        Scalar::Decimal(value) => {
            let unit = 10_i128.pow(u32::from(value.data_type().scale()));
            if value.unscaled() % unit != 0 {
                return None;
            }
            value.unscaled() / unit
        }
        Scalar::Null(_)
        | Scalar::Boolean(_)
        | Scalar::Float(_)
        | Scalar::Double(_)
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
        | Scalar::Struct(_) => return None,
    };
    match value {
        1 => Some(true),
        0 => Some(false),
        _ => None,
    }
}

#[must_use]
pub fn boolean_equality(function: &str, arguments: &[Argument]) -> Option<Replaced> {
    let [left, right] = arguments else {
        return None;
    };
    let (at, one) = match (&left.data_type, &right.data_type) {
        (DataType::Boolean, _) => (0, numeric_one_or_zero(right)?),
        (_, DataType::Boolean) => (1, numeric_one_or_zero(left)?),
        _ => return None,
    };
    let row = BOOLEAN_EQUALITY
        .iter()
        .find(|row| row.function == function && row.one == one)?;
    let value = Rewrite::Argument(at);
    let tested = if row.one {
        value.clone()
    } else {
        Rewrite::Call("not", vec![value.clone()])
    };
    Some(Replaced::Rewrite(if row.function == "=" {
        tested
    } else {
        Rewrite::Call("and", vec![Rewrite::Call("isnotnull", vec![value]), tested])
    }))
}
