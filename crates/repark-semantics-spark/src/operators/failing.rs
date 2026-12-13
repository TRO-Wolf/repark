use repark_types::DataType;

use crate::casts::Fails;
use crate::class::{Class, EXACT, FLOATING, NUMERIC, class_of};

pub struct FailingRow {
    pub functions: &'static [&'static str],
    pub left: &'static [Class],
    pub right: &'static [Class],
    pub either_order: bool,
    pub fails: Fails,
    pub digits: u32,
    pub cells: &'static [&'static str],
}

const YM: &[Class] = &[Class::YearMonth];
const DT: &[Class] = &[Class::DayTime];
const DATE: &[Class] = &[Class::Date];
const TIME: &[Class] = &[Class::Time];
const DECIMAL: &[Class] = &[Class::Decimal];
const TIMESTAMPS: &[Class] = &[Class::Timestamp, Class::TimestampNtz];
const INTEGRAL: &[Class] = &[Class::Byte, Class::Short, Class::Int, Class::Long];
const STRINGS: &[Class] = &[Class::String];
const NONE: &[Class] = &[];

const fn row(
    functions: &'static [&'static str],
    left: &'static [Class],
    right: &'static [Class],
    either_order: bool,
    fails: Fails,
    cells: &'static [&'static str],
) -> FailingRow {
    FailingRow {
        functions,
        left,
        right,
        either_order,
        fails,
        digits: 0,
        cells,
    }
}

const ADD: &[&str] = &["+", "-"];

pub static FAILING: &[FailingRow] = &[
    row(ADD, YM, YM, false, Fails::Always, &["fail.103", "fail.104"]),
    row(ADD, DT, DT, false, Fails::Always, &["fail.105"]),
    row(ADD, DATE, YM, true, Fails::Always, &["fail.114"]),
    row(
        ADD,
        TIMESTAMPS,
        YM,
        true,
        Fails::Always,
        &["fail.115", "fail.116"],
    ),
    row(ADD, TIMESTAMPS, DT, true, Fails::Always, &["fail.117"]),
    row(ADD, DATE, DT, true, Fails::Always, &["fail.118max"]),
    row(ADD, DATE, INTEGRAL, true, Fails::Always, &["fail.119max"]),
    row(&["-"], DATE, DATE, false, Fails::Always, &["fail.167"]),
    row(
        &["-"],
        TIMESTAMPS,
        TIMESTAMPS,
        false,
        Fails::Always,
        &["fail.168", "fail.169", "fail.170"],
    ),
    row(
        ADD,
        TIME,
        DT,
        true,
        Fails::Always,
        &["fail.171", "fail.172", "fail.173"],
    ),
    row(
        &["+", "-", "*"],
        FLOATING,
        FLOATING,
        false,
        Fails::Never,
        &["fail.096", "fail.097", "fail.098"],
    ),
    row(
        &["/", "%", "div"],
        NUMERIC,
        NUMERIC,
        false,
        Fails::WithAnsi,
        &["fail.090", "fail.093", "fail.094", "fail.095"],
    ),
    row(
        &["+", "-", "*"],
        EXACT,
        EXACT,
        false,
        Fails::WithAnsi,
        &["fail.082", "fail.085", "fail.088"],
    ),
    row(
        &["negative"],
        FLOATING,
        NONE,
        false,
        Fails::Never,
        &["fail.102"],
    ),
    FailingRow {
        digits: 35,
        ..row(
            &["negative"],
            DECIMAL,
            NONE,
            false,
            Fails::Always,
            &["fail.174", "fail.175", "fail.176"],
        )
    },
    row(
        &["negative"],
        EXACT,
        NONE,
        false,
        Fails::WithAnsi,
        &["fail.099", "fail.101"],
    ),
    row(&["negative"], YM, NONE, false, Fails::Always, &["fail.106"]),
    row(&["negative"], DT, NONE, false, Fails::Always, &["fail.145"]),
    row(
        &["like", "ilike"],
        STRINGS,
        STRINGS,
        false,
        Fails::Always,
        &["fail.146", "fail.147"],
    ),
    row(
        &["rlike"],
        STRINGS,
        STRINGS,
        false,
        Fails::Always,
        &["fail.128"],
    ),
];

fn holds(row: &FailingRow, left: Class, right: Option<Class>) -> bool {
    let matched = |l: Class, r: Option<Class>| {
        row.left.contains(&l)
            && match r {
                Some(r) => row.right.contains(&r),
                None => row.right.is_empty(),
            }
    };
    matched(left, right) || (row.either_order && right.is_some_and(|r| matched(r, Some(left))))
}

#[must_use]
pub fn failing_row(name: &str, types: &[DataType]) -> Option<&'static FailingRow> {
    let (left, right) = match types {
        [only] => (class_of(only), None),
        [left, right] => (class_of(left), Some(class_of(right))),
        _ => return None,
    };
    FAILING.iter().find(|row| {
        row.functions.contains(&name) && holds(row, left, right) && wide_enough(row, types)
    })
}

fn wide_enough(row: &FailingRow, types: &[DataType]) -> bool {
    row.digits == 0
        || types.iter().any(|data_type| {
            matches!(data_type, DataType::Decimal(decimal) if u32::from(decimal.precision()) >= row.digits)
        })
}

#[must_use]
pub fn fails(name: &str, types: &[DataType], ansi: bool) -> Option<bool> {
    failing_row(name, types).map(|row| match row.fails {
        Fails::Never => false,
        Fails::WithAnsi => ansi,
        Fails::Always | Fails::Range => true,
    })
}
