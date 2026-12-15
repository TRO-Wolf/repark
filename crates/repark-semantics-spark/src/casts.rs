use repark_error::stack::{Depth, descend};
use repark_types::{DataType, DecimalType};

use crate::class::{ANY, Class, EXACT, FLOATING, INTEGRAL, INTERVALS, NUMERIC, STRINGS, class_of};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Context {
    Legacy,
    Ansi,
    Try,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum When {
    Always,
    VariantTarget,
    VariantSource,
}

pub struct CastRow {
    pub from: &'static [Class],
    pub to: &'static [Class],
    pub when: When,
    pub legacy: bool,
    pub ansi: bool,
    pub cells: &'static [&'static str],
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Forced {
    No,
    Yes,
    UnlessDecimalFits,
}

pub struct NullRow {
    pub from: &'static [Class],
    pub to: &'static [Class],
    pub forced: Forced,
    pub cells: &'static [&'static str],
}

const fn both(
    from: &'static [Class],
    to: &'static [Class],
    cells: &'static [&'static str],
) -> CastRow {
    CastRow {
        from,
        to,
        when: When::Always,
        legacy: true,
        ansi: true,
        cells,
    }
}

const fn legacy(
    from: &'static [Class],
    to: &'static [Class],
    cells: &'static [&'static str],
) -> CastRow {
    CastRow {
        from,
        to,
        when: When::Always,
        legacy: true,
        ansi: false,
        cells,
    }
}

const fn forced(
    from: &'static [Class],
    to: &'static [Class],
    forced: Forced,
    cells: &'static [&'static str],
) -> NullRow {
    NullRow {
        from,
        to,
        forced,
        cells,
    }
}

const B: Class = Class::Boolean;
const D: Class = Class::Date;
const TS: Class = Class::Timestamp;
const NTZ: Class = Class::TimestampNtz;
const TIME: Class = Class::Time;
const BIN: Class = Class::Binary;
const VAR: Class = Class::Variant;

pub static CAST_ROWS: &[CastRow] = &[
    both(ANY, STRINGS, &["cast.string:1", "cast.string:45"]),
    both(STRINGS, &[BIN], &["cast.binary:15"]),
    legacy(INTEGRAL, &[BIN], &["cast.binary:4"]),
    both(STRINGS, &[B], &["cast.boolean:15"]),
    legacy(&[D, TS], &[B], &["cast.boolean:20", "cast.boolean:21"]),
    both(NUMERIC, &[B], &["cast.boolean:4", "cast.boolean:10"]),
    both(
        STRINGS,
        &[TS, NTZ],
        &["cast.timestamp:15", "cast.timestamp_ntz:15"],
    ),
    legacy(&[B], &[TS], &["cast.timestamp:1"]),
    both(
        &[D],
        &[TS, NTZ],
        &["cast.timestamp:20", "cast.timestamp_ntz:20"],
    ),
    both(NUMERIC, &[TS], &["cast.timestamp:4"]),
    both(&[NTZ], &[TS], &["cast.timestamp:22"]),
    both(&[TS], &[NTZ], &["cast.timestamp_ntz:21"]),
    both(STRINGS, &[D, TIME], &["cast.date:15"]),
    both(&[TS, NTZ], &[D], &["cast.date:21", "cast.date:22"]),
    both(&[TIME], &[Class::Decimal], &["time.cast_decimal:1"]),
    both(
        STRINGS,
        &[Class::CalendarInterval, Class::YearMonth, Class::DayTime],
        &["cast.interval:15", "cast.ym_y:15", "cast.dt_ds:15"],
    ),
    both(&[Class::DayTime], &[Class::DayTime], &["cast.dt_d:30"]),
    both(&[Class::YearMonth], &[Class::YearMonth], &["cast.ym_y:25"]),
    both(INTERVALS, EXACT, &["cast.int:24", "cast.decimal_10_2:30"]),
    both(EXACT, INTERVALS, &["cast.ym_y:4", "cast.dt_dh:4"]),
    both(STRINGS, NUMERIC, &["cast.int:15", "cast.double:15"]),
    both(&[B], NUMERIC, &["cast.int:1"]),
    legacy(&[D], NUMERIC, &["cast.int:20"]),
    both(&[TS], NUMERIC, &["cast.bigint:21"]),
    both(NUMERIC, NUMERIC, &["cast.int:7", "cast.decimal_38_38:5"]),
    CastRow {
        from: &[VAR],
        to: ANY,
        when: When::VariantTarget,
        legacy: true,
        ansi: true,
        cells: &["cast.int:37", "cast.array_int:37", "cast.map:37"],
    },
    CastRow {
        from: ANY,
        to: &[VAR],
        when: When::VariantSource,
        legacy: true,
        ansi: true,
        cells: &["cast.variant:4", "cast.variant:38", "cast.variant:20"],
    },
    both(&[TIME], &[TIME], &["time.cast_time_0:2"]),
    both(&[TIME], INTEGRAL, &["time.cast_bigint:1"]),
];

pub static NULL_ROWS: &[NullRow] = &[
    forced(&[VAR], ANY, Forced::Yes, &["cast.int:37", "cast.string:37"]),
    forced(STRINGS, &[BIN], Forced::No, &["cast.binary:15"]),
    forced(STRINGS, STRINGS, Forced::No, &["cast.lcase:15"]),
    forced(STRINGS, ANY, Forced::Yes, &["cast.int:15", "cast.date:15"]),
    forced(
        ANY,
        STRINGS,
        Forced::No,
        &["cast.string:4", "cast.string:20"],
    ),
    forced(
        &[TS],
        &[Class::Byte, Class::Short, Class::Int],
        Forced::Yes,
        &["cast.int:21"],
    ),
    forced(
        &[TIME],
        &[Class::Byte, Class::Short],
        Forced::Yes,
        &["time.cast_tinyint:1", "time.cast_smallint:1"],
    ),
    forced(FLOATING, &[TS], Forced::Yes, &["cast.timestamp:7"]),
    forced(&[TS], &[D], Forced::No, &["cast.date:21"]),
    forced(ANY, &[D], Forced::Yes, &["cast.date:22"]),
    forced(&[D], &[TS], Forced::No, &["cast.timestamp:20"]),
    forced(&[D], ANY, Forced::Yes, &["cast.timestamp_ntz:20"]),
    forced(
        ANY,
        &[Class::CalendarInterval],
        Forced::Yes,
        &["cast.interval:15"],
    ),
    forced(
        ANY,
        &[Class::Decimal],
        Forced::UnlessDecimalFits,
        &[
            "cast.decimal_10_2:4",
            "cast.decimal_38_0:4",
            "cast.decimal_1_0:9",
        ],
    ),
    forced(FLOATING, INTEGRAL, Forced::Yes, &["cast.int:7"]),
    forced(&[Class::Decimal], INTEGRAL, Forced::Yes, &["cast.int:10"]),
];

fn variant_target(data_type: &DataType, structs_and_maps: bool) -> bool {
    let mut pending = vec![data_type];
    while let Some(current) = pending.pop() {
        let fits = match current {
            DataType::Byte
            | DataType::Short
            | DataType::Integer
            | DataType::Long
            | DataType::Float
            | DataType::Double
            | DataType::Decimal(_)
            | DataType::Boolean
            | DataType::String(_)
            | DataType::Binary
            | DataType::Date
            | DataType::Timestamp
            | DataType::TimestampNtz
            | DataType::Time(_)
            | DataType::Variant => true,
            DataType::Array { element, .. } => {
                pending.push(element);
                true
            }
            DataType::Map { key, value, .. } if structs_and_maps => {
                pending.push(value);
                matches!(key.as_ref(), DataType::String(_))
            }
            DataType::Struct(fields) if structs_and_maps => {
                pending.extend(fields.iter().map(repark_types::Field::data_type));
                true
            }
            DataType::Char(_)
            | DataType::Varchar(_)
            | DataType::Map { .. }
            | DataType::Struct(_)
            | DataType::Null
            | DataType::CalendarInterval
            | DataType::YearMonthInterval(_)
            | DataType::DayTimeInterval(_)
            | DataType::TimestampNs
            | DataType::TimestampTzNs
            | DataType::Geometry(_)
            | DataType::Geography(_) => false,
        };
        if !fits {
            return false;
        }
    }
    true
}

fn holds(row: &CastRow, from: &DataType, to: &DataType) -> bool {
    row.from.contains(&class_of(from))
        && row.to.contains(&class_of(to))
        && match row.when {
            When::Always => true,
            When::VariantTarget => variant_target(to, true),
            When::VariantSource => variant_target(from, false),
        }
}

#[must_use]
pub fn row_for(from: &DataType, to: &DataType) -> Option<&'static CastRow> {
    CAST_ROWS.iter().find(|row| holds(row, from, to))
}

fn geo(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Geometry(_) | DataType::Geography(_))
}

fn flat(from: &DataType, to: &DataType, ansi: bool) -> bool {
    if from == to || matches!(from, DataType::Null) {
        return true;
    }
    if geo(from) != geo(to) {
        return false;
    }
    match (from, to) {
        (DataType::Geography(a), DataType::Geography(b)) => a.get().is_some() && b.get().is_none(),
        (DataType::Geometry(a), DataType::Geometry(b)) => a.get().is_some() && b.get().is_none(),
        (DataType::Geography(a), DataType::Geometry(b)) => a.get() == b.get(),
        _ => row_for(from, to).is_some_and(|row| if ansi { row.ansi } else { row.legacy }),
    }
}

fn nested(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Array { .. } | DataType::Map { .. } | DataType::Struct(_)
    )
}

#[must_use]
pub fn can_cast(from: &DataType, to: &DataType, context: Context) -> bool {
    if !nested(from) || !nested(to) {
        return flat(from, to, matches!(context, Context::Ansi | Context::Try));
    }
    let mut pending = vec![(from, to, context)];
    while let Some((from, to, context)) = pending.pop() {
        let nested_context = match context {
            Context::Ansi => Context::Ansi,
            Context::Legacy | Context::Try => Context::Legacy,
        };
        let guarded = |from: &DataType, nullable: bool| match context {
            Context::Ansi => nullable || matches!(from, DataType::Variant),
            Context::Legacy | Context::Try => nullable,
        };
        let forced_by = |inner_from: &DataType, inner_to: &DataType| match context {
            Context::Ansi => false,
            Context::Legacy | Context::Try => force_nullable(inner_from, inner_to),
        };
        let fits = match (from, to) {
            (
                DataType::Array {
                    element: a,
                    contains_null: an,
                },
                DataType::Array {
                    element: b,
                    contains_null: bn,
                },
            ) if from != to => {
                pending.push((a, b, nested_context));
                !(guarded(a, *an) || forced_by(a, b)) || *bn
            }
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
            ) if from != to => {
                pending.push((ka, kb, nested_context));
                pending.push((va, vb, nested_context));
                !forced_by(ka, kb) && (!(guarded(va, *an) || forced_by(va, vb)) || *bn)
            }
            (DataType::Struct(a), DataType::Struct(b)) if from != to => {
                a.len() == b.len()
                    && a.iter().zip(b).all(|(fa, fb)| {
                        pending.push((fa.data_type(), fb.data_type(), nested_context));
                        !(guarded(fa.data_type(), fa.nullable())
                            || forced_by(fa.data_type(), fb.data_type()))
                            || fb.nullable()
                    })
            }
            _ => flat(from, to, matches!(context, Context::Ansi | Context::Try)),
        };
        if !fits {
            return false;
        }
    }
    true
}

fn decimal_fits(from: &DataType, to: DecimalType) -> bool {
    let wider = |precision: u8, scale: u8| {
        i32::from(to.precision()) - i32::from(to.scale()) >= i32::from(precision) - i32::from(scale)
            && to.scale() >= scale
    };
    match from {
        DataType::Boolean => wider(1, 0),
        DataType::Byte => wider(3, 0),
        DataType::Short => wider(5, 0),
        DataType::Integer => wider(10, 0),
        DataType::Long => wider(20, 0),
        DataType::Decimal(source) => {
            wider(source.precision(), source.scale())
                || i32::from(to.precision()) - i32::from(to.scale())
                    > i32::from(source.precision()) - i32::from(source.scale())
        }
        DataType::Null
        | DataType::Float
        | DataType::Double
        | DataType::String(_)
        | DataType::Char(_)
        | DataType::Varchar(_)
        | DataType::Binary
        | DataType::Date
        | DataType::Timestamp
        | DataType::TimestampNtz
        | DataType::TimestampNs
        | DataType::TimestampTzNs
        | DataType::Time(_)
        | DataType::CalendarInterval
        | DataType::YearMonthInterval(_)
        | DataType::DayTimeInterval(_)
        | DataType::Array { .. }
        | DataType::Map { .. }
        | DataType::Struct(_)
        | DataType::Variant
        | DataType::Geometry(_)
        | DataType::Geography(_) => false,
    }
}

#[must_use]
pub fn force_nullable(from: &DataType, to: &DataType) -> bool {
    if matches!(from, DataType::Null) {
        return false;
    }
    let (from_class, to_class) = (class_of(from), class_of(to));
    NULL_ROWS
        .iter()
        .find(|row| row.from.contains(&from_class) && row.to.contains(&to_class))
        .filter(|_| from != to)
        .is_some_and(|row| match row.forced {
            Forced::No => false,
            Forced::Yes => true,
            Forced::UnlessDecimalFits => match to {
                DataType::Decimal(target) => !decimal_fits(from, *target),
                DataType::Null
                | DataType::Boolean
                | DataType::Byte
                | DataType::Short
                | DataType::Integer
                | DataType::Long
                | DataType::Float
                | DataType::Double
                | DataType::String(_)
                | DataType::Char(_)
                | DataType::Varchar(_)
                | DataType::Binary
                | DataType::Date
                | DataType::Timestamp
                | DataType::TimestampNtz
                | DataType::TimestampNs
                | DataType::TimestampTzNs
                | DataType::Time(_)
                | DataType::CalendarInterval
                | DataType::YearMonthInterval(_)
                | DataType::DayTimeInterval(_)
                | DataType::Array { .. }
                | DataType::Map { .. }
                | DataType::Struct(_)
                | DataType::Variant
                | DataType::Geometry(_)
                | DataType::Geography(_) => true,
            },
        })
}

fn precedence(data_type: &DataType) -> Option<usize> {
    crate::class::numeric_rank(class_of(data_type))
}

fn tighter(decimal: DecimalType, other: &DataType) -> bool {
    let narrow = |precision: u8, scale: u8| {
        i32::from(decimal.precision()) - i32::from(decimal.scale())
            <= i32::from(precision) - i32::from(scale)
            && decimal.scale() <= scale
    };
    match other {
        DataType::Decimal(wide) => narrow(wide.precision(), wide.scale()),
        DataType::Byte => narrow(3, 0),
        DataType::Short => narrow(5, 0),
        DataType::Integer => narrow(10, 0),
        DataType::Long => narrow(20, 0),
        DataType::Null
        | DataType::Boolean
        | DataType::Float
        | DataType::Double
        | DataType::String(_)
        | DataType::Char(_)
        | DataType::Varchar(_)
        | DataType::Binary
        | DataType::Date
        | DataType::Timestamp
        | DataType::TimestampNtz
        | DataType::TimestampNs
        | DataType::TimestampTzNs
        | DataType::Time(_)
        | DataType::CalendarInterval
        | DataType::YearMonthInterval(_)
        | DataType::DayTimeInterval(_)
        | DataType::Array { .. }
        | DataType::Map { .. }
        | DataType::Struct(_)
        | DataType::Variant
        | DataType::Geometry(_)
        | DataType::Geography(_) => false,
    }
}

#[must_use]
pub fn up_cast(from: &DataType, to: &DataType) -> bool {
    up_cast_at(from, to, Depth::START)
}

fn up_cast_at(from: &DataType, to: &DataType, depth: Depth) -> bool {
    if from == to || matches!(from, DataType::Null) {
        return true;
    }
    let up_cast =
        |from: &DataType, to: &DataType| descend(depth, |next| up_cast_at(from, to, next));
    match (from, to) {
        (DataType::Variant, _) => false,
        (_, DataType::Decimal(wide))
            if precedence(from).is_some()
                && !matches!(from, DataType::Float | DataType::Double) =>
        {
            decimal_fits(from, *wide)
        }
        (DataType::Decimal(narrow), _)
            if precedence(to).is_some() || matches!(to, DataType::Decimal(_)) =>
        {
            tighter(*narrow, to)
        }
        (DataType::Date, DataType::Timestamp | DataType::TimestampNtz)
        | (DataType::TimestampNtz | DataType::Long, DataType::Timestamp)
        | (DataType::Timestamp, DataType::TimestampNtz | DataType::Long)
        | (DataType::DayTimeInterval(_), DataType::DayTimeInterval(_))
        | (DataType::YearMonthInterval(_), DataType::YearMonthInterval(_))
        | (DataType::String(_), DataType::String(_)) => true,
        (_, DataType::String(_)) => {
            crate::operators::atomic(from) || matches!(from, DataType::CalendarInterval)
        }
        (
            DataType::Array {
                element: a,
                contains_null: an,
            },
            DataType::Array {
                element: b,
                contains_null: bn,
            },
        ) => (!*an || *bn) && up_cast(a, b),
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
        ) => (!*an || *bn) && up_cast(ka, kb) && up_cast(va, vb),
        (DataType::Struct(a), DataType::Struct(b)) => {
            a.len() == b.len()
                && a.iter().zip(b).all(|(fa, fb)| {
                    (!fa.nullable() || fb.nullable()) && up_cast(fa.data_type(), fb.data_type())
                })
        }
        _ => matches!((precedence(from), precedence(to)), (Some(a), Some(b)) if a < b),
    }
}

#[must_use]
pub fn nullable(input: bool, from: &DataType, to: &DataType, try_cast: bool) -> bool {
    if !try_cast {
        return input || force_nullable(from, to);
    }
    match (from, to) {
        (DataType::String(_), DataType::Binary) => input,
        (
            DataType::Decimal(_),
            DataType::Byte | DataType::Short | DataType::Integer | DataType::Long,
        ) => true,
        _ => input || !up_cast(from, to),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fails {
    Never,
    WithAnsi,
    Always,
    Range,
}

pub struct FailRow {
    pub from: &'static [Class],
    pub to: &'static [Class],
    pub fails: Fails,
    pub cells: &'static [&'static str],
}

const fn fails(
    from: &'static [Class],
    to: &'static [Class],
    fails: Fails,
    cells: &'static [&'static str],
) -> FailRow {
    FailRow {
        from,
        to,
        fails,
        cells,
    }
}

const TIMESTAMPS: &[Class] = &[TS, NTZ];
const NARROW: &[Class] = &[Class::Byte, Class::Short, Class::Int, Class::Decimal];

pub static FAIL_ROWS: &[FailRow] = &[
    fails(
        ANY,
        STRINGS,
        Fails::Never,
        &["fail.062", "fail.079", "fail.070"],
    ),
    fails(
        &[VAR],
        ANY,
        Fails::Always,
        &["fail.065", "fail.068", "fail.069", "fail.071"],
    ),
    fails(ANY, &[VAR], Fails::Never, &["fail.073", "fail.074"]),
    fails(
        STRINGS,
        &[BIN, Class::CalendarInterval],
        Fails::Never,
        &["fail.010", "fail.014"],
    ),
    fails(
        STRINGS,
        INTERVALS,
        Fails::Always,
        &["fail.011", "fail.012", "fail.013"],
    ),
    fails(
        INTERVALS,
        INTERVALS,
        Fails::Never,
        &["fail.060", "fail.061"],
    ),
    fails(
        INTERVALS,
        EXACT,
        Fails::Range,
        &[
            "fail.049", "fail.051", "fail.053", "fail.151", "fail.153", "fail.158",
        ],
    ),
    fails(
        EXACT,
        INTERVALS,
        Fails::Range,
        &["fail.054", "fail.058", "fail.059", "fail.154", "fail.155"],
    ),
    fails(
        NUMERIC,
        FLOATING,
        Fails::Never,
        &["fail.030", "fail.031", "fail.032"],
    ),
    fails(EXACT, &[TS], Fails::Never, &["fail.036", "fail.037"]),
    fails(
        &[TS],
        &[Class::Long, Class::Float, Class::Double],
        Fails::Never,
        &["fail.040", "fail.042"],
    ),
    fails(&[D], NUMERIC, Fails::Never, &["fail.043"]),
    fails(
        &[TS],
        NARROW,
        Fails::WithAnsi,
        &["fail.038", "fail.039", "fail.041"],
    ),
    fails(&[D], TIMESTAMPS, Fails::Always, &["fail.163", "fail.164"]),
    fails(TIMESTAMPS, TIMESTAMPS, Fails::Always, &["fail.165"]),
    fails(TIMESTAMPS, &[D], Fails::Never, &["fail.047"]),
    fails(&[B], ANY, Fails::Never, &["fail.063"]),
    fails(NUMERIC, &[B], Fails::Never, &["fail.064"]),
    fails(
        STRINGS,
        ANY,
        Fails::WithAnsi,
        &["fail.000", "fail.007", "fail.017"],
    ),
    fails(
        FLOATING,
        TIMESTAMPS,
        Fails::WithAnsi,
        &["fail.034", "fail.035"],
    ),
    fails(
        NUMERIC,
        NUMERIC,
        Fails::WithAnsi,
        &["fail.018", "fail.023", "fail.028"],
    ),
];

#[must_use]
pub fn fail_row(from: &DataType, to: &DataType) -> Option<&'static FailRow> {
    let (from_class, to_class) = (class_of(from), class_of(to));
    FAIL_ROWS
        .iter()
        .find(|row| row.from.contains(&from_class) && row.to.contains(&to_class))
}

fn element_pairs<'a>(
    from: &'a DataType,
    to: &'a DataType,
) -> Option<Vec<(&'a DataType, &'a DataType)>> {
    match (from, to) {
        (DataType::Array { element: a, .. }, DataType::Array { element: b, .. }) => {
            Some(vec![(a.as_ref(), b.as_ref())])
        }
        (
            DataType::Map {
                key: ka, value: va, ..
            },
            DataType::Map {
                key: kb, value: vb, ..
            },
        ) => Some(vec![(ka.as_ref(), kb.as_ref()), (va.as_ref(), vb.as_ref())]),
        (DataType::Struct(a), DataType::Struct(b)) if a.len() == b.len() => Some(
            a.iter()
                .zip(b)
                .map(|(fa, fb)| (fa.data_type(), fb.data_type()))
                .collect(),
        ),
        _ => None,
    }
}

#[must_use]
pub fn can_fail(from: &DataType, to: &DataType, try_cast: bool, ansi: bool) -> bool {
    if try_cast {
        return false;
    }
    can_fail_at(from, to, ansi, Depth::START)
}

fn can_fail_at(from: &DataType, to: &DataType, ansi: bool, depth: Depth) -> bool {
    if from == to || matches!(from, DataType::Null) {
        return false;
    }
    if let Some(pairs) = element_pairs(from, to) {
        return pairs
            .into_iter()
            .any(|(a, b)| descend(depth, |next| can_fail_at(a, b, ansi, next)));
    }
    match fail_row(from, to).map(|row| row.fails) {
        Some(Fails::Never) => false,
        Some(Fails::Always) => true,
        Some(Fails::Range) => !interval_fits(from, to),
        Some(Fails::WithAnsi) | None => ansi && !up_cast(from, to),
    }
}

const MONTHS: i128 = i32::MAX as i128;
const MICROS: i128 = i64::MAX as i128;

fn unit(data_type: &DataType) -> Option<(i128, i128)> {
    match data_type {
        DataType::YearMonthInterval(range) => Some(match range.end() {
            repark_types::YearMonthField::Year => (12, MONTHS),
            repark_types::YearMonthField::Month => (1, MONTHS),
        }),
        DataType::DayTimeInterval(range) => Some(match range.end() {
            repark_types::DayTimeField::Day => (86_400_000_000, MICROS),
            repark_types::DayTimeField::Hour => (3_600_000_000, MICROS),
            repark_types::DayTimeField::Minute => (60_000_000, MICROS),
            repark_types::DayTimeField::Second => (1_000_000, MICROS),
        }),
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
        | DataType::TimestampNs
        | DataType::TimestampTzNs
        | DataType::Time(_)
        | DataType::CalendarInterval
        | DataType::Array { .. }
        | DataType::Map { .. }
        | DataType::Struct(_)
        | DataType::Variant
        | DataType::Geometry(_)
        | DataType::Geography(_) => None,
    }
}

fn whole_range(data_type: &DataType) -> Option<i128> {
    match data_type {
        DataType::Byte => Some(i128::from(i8::MAX) + 1),
        DataType::Short => Some(i128::from(i16::MAX) + 1),
        DataType::Integer => Some(i128::from(i32::MAX) + 1),
        DataType::Long => Some(i128::from(i64::MAX) + 1),
        DataType::Decimal(decimal) => {
            let digits = u32::from(decimal.precision()) - u32::from(decimal.scale());
            10_i128.checked_pow(digits)
        }
        DataType::Null
        | DataType::Boolean
        | DataType::Float
        | DataType::Double
        | DataType::String(_)
        | DataType::Char(_)
        | DataType::Varchar(_)
        | DataType::Binary
        | DataType::Date
        | DataType::Timestamp
        | DataType::TimestampNtz
        | DataType::TimestampNs
        | DataType::TimestampTzNs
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

fn interval_fits(from: &DataType, to: &DataType) -> bool {
    match (unit(from), unit(to)) {
        (None, Some((size, limit))) => whole_range(from)
            .and_then(|range| range.checked_mul(size))
            .is_some_and(|reach| reach <= limit + 1),
        (Some((size, limit)), None) => whole_range(to).is_some_and(|range| limit / size < range),
        (Some(_) | None, Some(_) | None) => false,
    }
}

#[cfg(test)]
mod tests;
