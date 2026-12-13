use repark_error::Condition;
use repark_function_api::{Bound, Expect, Fill, Refusal, ordinal, quoted_type};
use repark_types::{DataType, DayTimeField, YearMonthField};

use super::steps::{Side, bound, nullable_after};
use super::table::{Arith, Family, OperatorRow};
use crate::casts::{Context, can_cast};
use crate::coercion::implicit_type;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kernel {
    DateAdd,
    DateSub,
    DateAddDays,
    TimestampAdd { back: bool, negated: bool },
    DateAddMonths,
    TimestampAddMonths,
    DateAddCalendar,
    SubtractTimestamps,
    SubtractDates,
    MultiplyCalendar,
    MultiplyMonths,
    MultiplyTime,
    DivideCalendar,
    DivideMonths,
    DivideTime,
    TimeAdd { negated: bool },
    SubtractTimes,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Step {
    Normal,
    Kernel(Kernel, usize, usize),
    CastLeft(Target),
    CastRight(Target),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Target {
    Other,
    DayToSecond,
}

fn day_to_second() -> DataType {
    DataType::day_time(DayTimeField::Day, DayTimeField::Second).unwrap_or(DataType::Null)
}

fn year_to_month() -> DataType {
    DataType::year_month(YearMonthField::Year, YearMonthField::Month).unwrap_or(DataType::Null)
}

fn day_day(data_type: &DataType) -> bool {
    matches!(data_type, DataType::DayTimeInterval(range)
        if range.start() == DayTimeField::Day && range.end() == DayTimeField::Day)
}

fn dt(data_type: &DataType) -> bool {
    matches!(data_type, DataType::DayTimeInterval(_))
}

fn ym(data_type: &DataType) -> bool {
    matches!(data_type, DataType::YearMonthInterval(_))
}

fn ci(data_type: &DataType) -> bool {
    matches!(data_type, DataType::CalendarInterval)
}

fn ts(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Timestamp | DataType::TimestampNtz)
}

fn date(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Date)
}

fn null(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Null)
}

fn datetime(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Date | DataType::Timestamp | DataType::TimestampNtz | DataType::Time(_)
    )
}

fn time(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Time(_))
}

fn string(data_type: &DataType) -> bool {
    matches!(data_type, DataType::String(_))
}

fn plain_string(data_type: &DataType) -> bool {
    matches!(data_type, DataType::String(collation) if collation.is_utf8_binary())
}

fn add(l: &DataType, r: &DataType) -> Step {
    use Kernel::{
        DateAdd, DateAddCalendar, DateAddDays, DateAddMonths, TimestampAdd, TimestampAddMonths,
    };
    let forward = TimestampAdd {
        back: false,
        negated: false,
    };
    let back = TimestampAdd {
        back: true,
        negated: false,
    };
    match () {
        () if date(l) && day_day(r) => Step::Kernel(DateAddDays, 0, 1),
        () if date(l) && dt(r) => Step::Kernel(forward, 0, 1),
        () if day_day(l) && date(r) => Step::Kernel(DateAddDays, 1, 0),
        () if dt(l) && date(r) => Step::Kernel(forward, 1, 0),
        () if date(l) && ym(r) => Step::Kernel(DateAddMonths, 0, 1),
        () if ym(l) && date(r) => Step::Kernel(DateAddMonths, 1, 0),
        () if ts(l) && ym(r) => Step::Kernel(TimestampAddMonths, 0, 1),
        () if ym(l) && ts(r) => Step::Kernel(TimestampAddMonths, 1, 0),
        () if (ci(l) && ci(r)) || (dt(l) && dt(r)) => Step::Normal,
        () if null(l) && (ym(r) || dt(r)) => Step::CastLeft(Target::Other),
        () if (ym(l) || dt(l)) && null(r) => Step::CastRight(Target::Other),
        () if date(l) && ci(r) => Step::Kernel(DateAddCalendar, 0, 1),
        () if time(l) && dt(r) => Step::Kernel(Kernel::TimeAdd { negated: false }, 0, 1),
        () if datetime(l) && null(r) => Step::CastRight(Target::DayToSecond),
        () if dt(l) && time(r) => Step::Kernel(Kernel::TimeAdd { negated: false }, 1, 0),
        () if null(l) && datetime(r) => Step::CastLeft(Target::DayToSecond),
        () if ci(r) || dt(r) => Step::Kernel(back, 0, 1),
        () if ci(l) && date(r) => Step::Kernel(DateAddCalendar, 1, 0),
        () if ci(l) || dt(l) => Step::Kernel(back, 1, 0),
        () if date(l) && !plain_string(r) => Step::Kernel(DateAdd, 0, 1),
        () if date(r) && !plain_string(l) => Step::Kernel(DateAdd, 1, 0),
        () => Step::Normal,
    }
}

fn subtract(l: &DataType, r: &DataType) -> Step {
    use Kernel::{
        DateAddCalendar, DateAddDays, DateAddMonths, DateSub, SubtractDates, SubtractTimestamps,
        TimestampAdd, TimestampAddMonths,
    };
    let ansi_interval = |t: &DataType| ym(t) || dt(t);
    match () {
        () if date(l) && day_day(r) => Step::Kernel(DateAddDays, 0, 1),
        () if date(l) && dt(r) => Step::Kernel(
            TimestampAdd {
                back: false,
                negated: true,
            },
            0,
            1,
        ),
        () if date(l) && ym(r) => Step::Kernel(DateAddMonths, 0, 1),
        () if ts(l) && ym(r) => Step::Kernel(TimestampAddMonths, 0, 1),
        () if (ci(l) && ci(r)) || (dt(l) && dt(r)) => Step::Normal,
        () if null(l) && (ansi_interval(r) || datetime(r)) => Step::CastLeft(Target::Other),
        () if (ansi_interval(l) || datetime(l)) && null(r) => Step::CastRight(Target::Other),
        () if date(l) && ci(r) => Step::Kernel(DateAddCalendar, 0, 1),
        () if time(l) && dt(r) => Step::Kernel(Kernel::TimeAdd { negated: true }, 0, 1),
        () if ci(r) || dt(r) => Step::Kernel(
            TimestampAdd {
                back: true,
                negated: true,
            },
            0,
            1,
        ),
        () if ts(l) || ts(r) => Step::Kernel(SubtractTimestamps, 0, 1),
        () if date(r) => Step::Kernel(SubtractDates, 0, 1),
        () if date(l) && !plain_string(r) => Step::Kernel(DateSub, 0, 1),
        () if time(l) && time(r) => Step::Kernel(Kernel::SubtractTimes, 0, 1),
        () => Step::Normal,
    }
}

fn multiply(l: &DataType, r: &DataType) -> Step {
    use Kernel::{MultiplyCalendar, MultiplyMonths, MultiplyTime};
    match () {
        () if ci(l) => Step::Kernel(MultiplyCalendar, 0, 1),
        () if ci(r) => Step::Kernel(MultiplyCalendar, 1, 0),
        () if ym(l) => Step::Kernel(MultiplyMonths, 0, 1),
        () if ym(r) => Step::Kernel(MultiplyMonths, 1, 0),
        () if dt(l) => Step::Kernel(MultiplyTime, 0, 1),
        () if dt(r) => Step::Kernel(MultiplyTime, 1, 0),
        () => Step::Normal,
    }
}

fn divide(l: &DataType, _r: &DataType) -> Step {
    match () {
        () if ci(l) => Step::Kernel(Kernel::DivideCalendar, 0, 1),
        () if ym(l) => Step::Kernel(Kernel::DivideMonths, 0, 1),
        () if dt(l) => Step::Kernel(Kernel::DivideTime, 0, 1),
        () => Step::Normal,
    }
}

fn unexpected(index: usize, expect: &Expect, found: &DataType, sql: &str) -> Refusal {
    Refusal::new(
        Condition::DatatypeMismatchUnexpectedInputType,
        vec![
            ("sqlExpr", Fill::Text(format!("\"{sql}\""))),
            ("paramIndex", Fill::Text(ordinal(index))),
            ("requiredType", Fill::Text(expect.required_text())),
            ("inputSql", Fill::Argument(usize::MAX)),
            ("inputType", Fill::Text(quoted_type(&found.sql()))),
        ],
    )
}

pub const FIRST: &str = "\u{1}0\u{1}";
pub const SECOND: &str = "\u{1}1\u{1}";

fn slot(at: usize) -> &'static str {
    if at == 0 { FIRST } else { SECOND }
}

fn kernel_sql(kernel: Kernel, first: usize, second: usize) -> String {
    let (a, b) = (slot(first), slot(second));
    match kernel {
        Kernel::DateAdd => format!("date_add({a}, {b})"),
        Kernel::DateAddDays => format!("date_add({a}, extractansiintervaldays({b}))"),
        Kernel::DateSub => format!("date_sub({a}, {b})"),
        Kernel::TimestampAdd { negated: true, .. } | Kernel::TimeAdd { negated: true } => {
            format!("{a} + (- {b})")
        }
        Kernel::TimestampAdd { negated: false, .. }
        | Kernel::TimeAdd { negated: false }
        | Kernel::DateAddMonths
        | Kernel::TimestampAddMonths
        | Kernel::DateAddCalendar => format!("{a} + {b}"),
        Kernel::SubtractTimestamps | Kernel::SubtractDates => format!("({a} - {b})"),
        Kernel::SubtractTimes => format!("{a} - {b}"),
        Kernel::MultiplyCalendar => format!("multiply_interval({a}, {b})"),
        Kernel::MultiplyMonths | Kernel::MultiplyTime => format!("({a} * {b})"),
        Kernel::DivideCalendar => format!("divide_interval({a}, {b})"),
        Kernel::DivideMonths | Kernel::DivideTime => format!("({a} / {b})"),
    }
}

fn expects(kernel: Kernel) -> (Expect, Expect) {
    let days = Expect::OneOf(vec![
        Expect::Exact(DataType::Integer),
        Expect::Exact(DataType::Short),
        Expect::Exact(DataType::Byte),
    ]);
    let intervals = Expect::OneOf(vec![
        Expect::Exact(DataType::CalendarInterval),
        Expect::DayTimeInterval,
    ]);
    match kernel {
        Kernel::DateAdd | Kernel::DateSub => (Expect::Exact(DataType::Date), days),
        Kernel::DateAddDays => (Expect::Exact(DataType::Date), Expect::DayTimeInterval),
        Kernel::TimestampAdd { .. } => (Expect::AnyTimestamp, intervals),
        Kernel::DateAddMonths => (Expect::Exact(DataType::Date), Expect::YearMonthInterval),
        Kernel::TimestampAddMonths => (Expect::AnyTimestamp, Expect::YearMonthInterval),
        Kernel::DateAddCalendar => (
            Expect::Exact(DataType::Date),
            Expect::Exact(DataType::CalendarInterval),
        ),
        Kernel::SubtractTimestamps => (Expect::AnyTimestamp, Expect::AnyTimestamp),
        Kernel::SubtractDates => (Expect::Exact(DataType::Date), Expect::Exact(DataType::Date)),
        Kernel::MultiplyCalendar | Kernel::DivideCalendar => (
            Expect::Exact(DataType::CalendarInterval),
            Expect::Exact(DataType::Double),
        ),
        Kernel::MultiplyMonths | Kernel::DivideMonths => {
            (Expect::YearMonthInterval, Expect::Numeric)
        }
        Kernel::MultiplyTime | Kernel::DivideTime => (Expect::DayTimeInterval, Expect::Numeric),
        Kernel::TimeAdd { .. } => (Expect::Time, Expect::DayTimeInterval),
        Kernel::SubtractTimes => (Expect::Time, Expect::Time),
    }
}

fn result_of(kernel: Kernel, first: &DataType, original: &DataType) -> DataType {
    match kernel {
        Kernel::DateAdd
        | Kernel::DateSub
        | Kernel::DateAddDays
        | Kernel::DateAddMonths
        | Kernel::DateAddCalendar => DataType::Date,
        Kernel::TimestampAdd { back: true, .. } => original.clone(),
        Kernel::TimestampAdd { back: false, .. }
        | Kernel::TimestampAddMonths
        | Kernel::TimeAdd { .. } => first.clone(),
        Kernel::SubtractTimestamps | Kernel::MultiplyTime | Kernel::DivideTime => day_to_second(),
        Kernel::SubtractDates => {
            DataType::day_time(DayTimeField::Day, DayTimeField::Day).unwrap_or(DataType::Null)
        }
        Kernel::MultiplyCalendar | Kernel::DivideCalendar => DataType::CalendarInterval,
        Kernel::MultiplyMonths | Kernel::DivideMonths => year_to_month(),
        Kernel::SubtractTimes => {
            DataType::day_time(DayTimeField::Hour, DayTimeField::Second).unwrap_or(DataType::Null)
        }
    }
}

fn implicit(kernel: Kernel) -> bool {
    matches!(
        kernel,
        Kernel::SubtractDates
            | Kernel::MultiplyCalendar
            | Kernel::MultiplyMonths
            | Kernel::MultiplyTime
            | Kernel::DivideCalendar
            | Kernel::DivideMonths
            | Kernel::DivideTime
    )
}

fn promote(all: &mut [Side], arith: Arith, ansi: bool) -> bool {
    let [left, right] = all else {
        return false;
    };
    let (l, r) = (left.data_type.clone(), right.data_type.clone());
    if !(string(&l) || string(&r)) || (string(&l) && string(&r)) {
        return false;
    }
    let other = if string(&l) { &r } else { &l };
    if !(datetime(other) || ci(other) || dt(other) || ym(other)) {
        return false;
    }
    if ansi {
        let Some(target) = super::steps::wider_for_string(&l, &r) else {
            return false;
        };
        let changed = l != target || r != target;
        left.cast(&target);
        right.cast(&target);
        return changed;
    }
    let interval = |t: &DataType| ci(t) || dt(t) || ym(t);
    if !matches!(
        arith,
        Arith::Add | Arith::Subtract | Arith::Multiply | Arith::Divide
    ) {
        return false;
    }
    let mut changed = false;
    if string(&l) && !interval(&r) {
        left.cast(&DataType::Double);
        changed = true;
    }
    if string(&r) && !interval(&l) {
        right.cast(&DataType::Double);
        changed = true;
    }
    changed
}

fn prepare(kernel: Kernel, all: &mut [Side], first: usize, second: usize, ansi: bool) {
    match kernel {
        Kernel::TimestampAdd { .. } => {
            if let Some(start) = all.get_mut(first)
                && (string(&start.data_type) || date(&start.data_type))
            {
                start.cast(&DataType::Timestamp);
            }
        }
        Kernel::DateAdd | Kernel::DateSub => {
            if let Some(start) = all.get_mut(first)
                && (ts(&start.data_type) || string(&start.data_type))
            {
                start.cast(&DataType::Date);
            }
            if ansi
                && let Some(days) = all.get_mut(second)
                && string(&days.data_type)
            {
                days.cast(&DataType::Integer);
            }
        }
        Kernel::SubtractTimestamps => {
            let (l, r) = (all[first].data_type.clone(), all[second].data_type.clone());
            if date(&l) && ts(&r) {
                all[first].cast(&r);
            } else if ts(&l) && date(&r) {
                all[second].cast(&l);
            } else if ts(&l) && ts(&r) && l != r {
                all[first].cast(&DataType::TimestampNtz);
                all[second].cast(&DataType::TimestampNtz);
            } else if ansi && string(&l) && ts(&r) {
                all[first].cast(&r);
            } else if ansi && ts(&l) && string(&r) {
                all[second].cast(&l);
            }
        }
        Kernel::SubtractDates => {
            if ansi {
                for at in [first, second] {
                    if string(&all[at].data_type) {
                        all[at].cast(&DataType::Date);
                    }
                }
            }
        }
        Kernel::DateAddDays
        | Kernel::DateAddMonths
        | Kernel::TimestampAddMonths
        | Kernel::DateAddCalendar
        | Kernel::MultiplyCalendar
        | Kernel::MultiplyMonths
        | Kernel::MultiplyTime
        | Kernel::DivideCalendar
        | Kernel::DivideMonths
        | Kernel::DivideTime
        | Kernel::SubtractTimes
        | Kernel::TimeAdd { .. } => {}
    }
}

fn apply(
    kernel: Kernel,
    all: &mut [Side],
    first: usize,
    second: usize,
    ansi: bool,
) -> Result<Bound, Refusal> {
    let original = all[first].original.clone();
    prepare(kernel, all, first, second, ansi);
    if let Kernel::TimestampAdd {
        back: true,
        negated,
    } = kernel
        && null(&original)
    {
        let text = if negated {
            format!("{FIRST} - {SECOND}")
        } else {
            format!("NULL + {}", slot(second))
        };
        return Err(Refusal::new(
            Condition::DatatypeMismatchCastWithoutSuggestion,
            vec![
                ("sqlExpr", Fill::Text(format!("\"{text}\""))),
                (
                    "srcType",
                    Fill::Text(quoted_type(&DataType::Timestamp.sql())),
                ),
                ("targetType", Fill::Text(quoted_type(&original.sql()))),
            ],
        ));
    }
    let (want_first, want_second) = expects(kernel);
    for (position, (at, expect)) in [(first, &want_first), (second, &want_second)]
        .into_iter()
        .enumerate()
    {
        let found = all[at].data_type.clone();
        if expect.accepts(&found) {
            continue;
        }
        let converted = if implicit(kernel) {
            implicit_type(&found, expect, ansi)
        } else {
            None
        };
        let context = if ansi { Context::Ansi } else { Context::Legacy };
        match converted {
            Some(target) if expect.accepts(&target) && !can_cast(&found, &target, context) => {
                return Err(Refusal::new(
                    Condition::DatatypeMismatchCastWithoutSuggestion,
                    vec![
                        ("sqlExpr", Fill::Argument(at)),
                        ("srcType", Fill::Text(quoted_type(&found.sql()))),
                        ("targetType", Fill::Text(quoted_type(&target.sql()))),
                    ],
                )
                .with_conversions(super::steps::conversions(all)));
            }
            Some(target) if expect.accepts(&target) => all[at].cast(&target),
            Some(_) | None => {
                let mut refusal =
                    unexpected(position, expect, &found, &kernel_sql(kernel, first, second));
                if let Some((_, fill)) = refusal
                    .parameters
                    .iter_mut()
                    .find(|(name, _)| *name == "inputSql")
                {
                    *fill = Fill::Argument(at);
                }
                return Err(refusal.with_conversions(super::steps::conversions(all)));
            }
        }
    }
    let seconds = matches!(&all[second].data_type, DataType::DayTimeInterval(range) if range.end() == DayTimeField::Second);
    let data_type = if matches!(kernel, Kernel::TimeAdd { .. }) && seconds {
        DataType::time(6).unwrap_or(DataType::Null)
    } else {
        result_of(kernel, &all[first].data_type, &original)
    };
    let nullable = matches!(kernel, Kernel::TimeAdd { .. } | Kernel::SubtractTimes)
        || all.iter().any(nullable_after);
    Ok(bound(all, data_type, nullable))
}

pub fn always_fails(row: &OperatorRow, all: &[Side]) -> bool {
    let [left, right] = all else {
        return false;
    };
    let (l, r) = (&left.data_type, &right.data_type);
    match row.family {
        Family::Arithmetic(Arith::Multiply) => matches!(
            multiply(l, r),
            Step::Kernel(Kernel::MultiplyMonths | Kernel::MultiplyTime, _, _)
        ),
        Family::Arithmetic(Arith::Divide) => matches!(
            divide(l, r),
            Step::Kernel(Kernel::DivideMonths | Kernel::DivideTime, _, _)
        ),
        Family::Arithmetic(_) | Family::Bitwise | Family::Comparison | Family::Logic => false,
    }
}

pub fn spelled(row: &OperatorRow, all: &mut [Side], ansi: bool) -> Option<String> {
    let Family::Arithmetic(arith) = row.family else {
        return None;
    };
    for _ in 0..6 {
        let (l, r) = match all {
            [left, right] => (left.data_type.clone(), right.data_type.clone()),
            _ => return None,
        };
        let step = match arith {
            Arith::Add => add(&l, &r),
            Arith::Subtract => subtract(&l, &r),
            Arith::Multiply => multiply(&l, &r),
            Arith::Divide => divide(&l, &r),
            Arith::Remainder | Arith::IntegralDivide => Step::Normal,
        };
        match step {
            Step::Normal => {
                if !promote(all, arith, ansi) {
                    return None;
                }
            }
            Step::Kernel(kernel, first, second) => {
                let wrapped = arith == Arith::Subtract
                    && matches!(
                        kernel,
                        Kernel::TimestampAdd { .. }
                            | Kernel::TimeAdd { .. }
                            | Kernel::DateAddMonths
                            | Kernel::TimestampAddMonths
                            | Kernel::DateAddCalendar
                    );
                if wrapped {
                    return Some(format!("{FIRST} - {SECOND}"));
                }
                if arith == Arith::Subtract && kernel == Kernel::DateAddDays {
                    let (a, b) = (slot(first), slot(second));
                    return Some(format!("date_add({a}, (- extractansiintervaldays({b})))"));
                }
                return Some(kernel_sql(kernel, first, second));
            }
            Step::CastLeft(target) => {
                let to = match target {
                    Target::Other => r.clone(),
                    Target::DayToSecond => day_to_second(),
                };
                all[0].cast(&to);
            }
            Step::CastRight(target) => {
                let to = match target {
                    Target::Other => l.clone(),
                    Target::DayToSecond => day_to_second(),
                };
                all[1].cast(&to);
            }
        }
    }
    None
}

pub fn is_time_arithmetic(row: &OperatorRow, all: &mut [Side], ansi: bool) -> bool {
    let Family::Arithmetic(arith) = row.family else {
        return false;
    };
    if !matches!(arith, Arith::Add | Arith::Subtract) {
        return false;
    }
    for _ in 0..6 {
        let (l, r) = match all {
            [left, right] => (left.data_type.clone(), right.data_type.clone()),
            _ => return false,
        };
        let step = match arith {
            Arith::Add => add(&l, &r),
            Arith::Subtract => subtract(&l, &r),
            Arith::Multiply | Arith::Divide | Arith::Remainder | Arith::IntegralDivide => {
                Step::Normal
            }
        };
        match step {
            Step::Normal => {
                if !promote(all, arith, ansi) {
                    return false;
                }
                if all
                    .iter()
                    .zip([&l, &r])
                    .any(|(side, before)| !time(before) && time(&side.data_type))
                {
                    return true;
                }
            }
            Step::Kernel(kernel, _, _) => {
                return matches!(kernel, Kernel::TimeAdd { .. } | Kernel::SubtractTimes);
            }
            Step::CastLeft(target) => {
                let to = match target {
                    Target::Other => r.clone(),
                    Target::DayToSecond => day_to_second(),
                };
                all[0].cast(&to);
            }
            Step::CastRight(target) => {
                let to = match target {
                    Target::Other => l.clone(),
                    Target::DayToSecond => day_to_second(),
                };
                all[1].cast(&to);
            }
        }
    }
    false
}

pub fn rewrite(row: &OperatorRow, all: &mut [Side], ansi: bool) -> Option<Result<Bound, Refusal>> {
    let Family::Arithmetic(arith) = row.family else {
        return None;
    };
    for _ in 0..6 {
        let (l, r) = match all {
            [left, right] => (left.data_type.clone(), right.data_type.clone()),
            _ => return None,
        };
        let step = match arith {
            Arith::Add => add(&l, &r),
            Arith::Subtract => subtract(&l, &r),
            Arith::Multiply => multiply(&l, &r),
            Arith::Divide => divide(&l, &r),
            Arith::Remainder | Arith::IntegralDivide => Step::Normal,
        };
        match step {
            Step::Normal => {
                if !promote(all, arith, ansi) {
                    return None;
                }
            }
            Step::Kernel(kernel, first, second) => {
                return Some(apply(kernel, all, first, second, ansi));
            }
            Step::CastLeft(target) => {
                let to = match target {
                    Target::Other => r.clone(),
                    Target::DayToSecond => day_to_second(),
                };
                all[0].cast(&to);
            }
            Step::CastRight(target) => {
                let to = match target {
                    Target::Other => l.clone(),
                    Target::DayToSecond => day_to_second(),
                };
                all[1].cast(&to);
            }
        }
    }
    None
}
