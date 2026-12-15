use repark_error::Condition;
use repark_function_api::{
    Bound, Conversion, DataRule, Expect, Fill, Nullable, Output, Refusal, ResultType, RuleInput,
};
use repark_types::{DataType, DayTimeField, DecimalType, Scalar, YearMonthField};

use crate::build::each;
use crate::rules::internal;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Part {
    Year,
    Quarter,
    Month,
    Week,
    Day,
    DayOfWeek,
    DayOfWeekIso,
    DayOfYear,
    YearOfWeek,
    Hour,
    Minute,
    Second,
}

const NAMES: &[(&str, Part)] = &[
    ("YEAR", Part::Year),
    ("Y", Part::Year),
    ("YEARS", Part::Year),
    ("YR", Part::Year),
    ("YRS", Part::Year),
    ("YEAROFWEEK", Part::YearOfWeek),
    ("QUARTER", Part::Quarter),
    ("QTR", Part::Quarter),
    ("MONTH", Part::Month),
    ("MON", Part::Month),
    ("MONS", Part::Month),
    ("MONTHS", Part::Month),
    ("WEEK", Part::Week),
    ("W", Part::Week),
    ("WEEKS", Part::Week),
    ("DAY", Part::Day),
    ("D", Part::Day),
    ("DAYS", Part::Day),
    ("DAYOFWEEK", Part::DayOfWeek),
    ("DOW", Part::DayOfWeek),
    ("DAYOFWEEK_ISO", Part::DayOfWeekIso),
    ("DOW_ISO", Part::DayOfWeekIso),
    ("DOY", Part::DayOfYear),
    ("HOUR", Part::Hour),
    ("H", Part::Hour),
    ("HOURS", Part::Hour),
    ("HR", Part::Hour),
    ("HRS", Part::Hour),
    ("MINUTE", Part::Minute),
    ("M", Part::Minute),
    ("MIN", Part::Minute),
    ("MINS", Part::Minute),
    ("MINUTES", Part::Minute),
    ("SECOND", Part::Second),
    ("S", Part::Second),
    ("SEC", Part::Second),
    ("SECONDS", Part::Second),
    ("SECS", Part::Second),
];

fn not_yet(construct: &str) -> Refusal {
    Refusal::new(
        Condition::ReparkNotSupportedYet,
        vec![
            ("construct", Fill::Text(construct.to_string())),
            ("unit", Fill::Text("FN2".to_string())),
        ],
    )
}

fn seconds() -> Result<DataType, Refusal> {
    DecimalType::new(8, 6)
        .map(DataType::Decimal)
        .map_err(|_| internal("a decimal type"))
}

fn interval_part(part: Part, data_type: &DataType) -> Option<Result<DataType, Refusal>> {
    let byte = || Ok(DataType::Byte);
    match data_type {
        DataType::CalendarInterval => match part {
            Part::Year | Part::Day => Some(Ok(DataType::Integer)),
            Part::Month | Part::Hour | Part::Minute => Some(byte()),
            Part::Second => Some(seconds()),
            Part::Quarter
            | Part::Week
            | Part::DayOfWeek
            | Part::DayOfWeekIso
            | Part::DayOfYear
            | Part::YearOfWeek => None,
        },
        DataType::YearMonthInterval(range) => {
            let covers = |field: YearMonthField| range.start() <= field && field <= range.end();
            match part {
                Part::Year if covers(YearMonthField::Year) => Some(Ok(DataType::Integer)),
                Part::Month if covers(YearMonthField::Month) => Some(byte()),
                Part::Year
                | Part::Month
                | Part::Quarter
                | Part::Week
                | Part::Day
                | Part::DayOfWeek
                | Part::DayOfWeekIso
                | Part::DayOfYear
                | Part::YearOfWeek
                | Part::Hour
                | Part::Minute
                | Part::Second => None,
            }
        }
        DataType::DayTimeInterval(range) => {
            let covers = |field: DayTimeField| range.start() <= field && field <= range.end();
            match part {
                Part::Day if covers(DayTimeField::Day) => Some(Ok(DataType::Integer)),
                Part::Hour if covers(DayTimeField::Hour) => Some(byte()),
                Part::Minute if covers(DayTimeField::Minute) => Some(byte()),
                Part::Second if covers(DayTimeField::Second) => Some(seconds()),
                Part::Year
                | Part::Month
                | Part::Quarter
                | Part::Week
                | Part::Day
                | Part::DayOfWeek
                | Part::DayOfWeekIso
                | Part::DayOfYear
                | Part::YearOfWeek
                | Part::Hour
                | Part::Minute
                | Part::Second => None,
            }
        }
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
        | DataType::Array { .. }
        | DataType::Map { .. }
        | DataType::Struct(_)
        | DataType::Variant
        | DataType::Geometry(_)
        | DataType::Geography(_) => None,
    }
}

fn interval(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::CalendarInterval | DataType::YearMonthInterval(_) | DataType::DayTimeInterval(_)
    )
}

fn null_field() -> Bound {
    Bound {
        conversions: vec![
            Conversion::Cast(repark_function_api::Converted::null_literal(
                DataType::Double,
            )),
            Conversion::Keep,
        ],
        output: Output::Value {
            data_type: DataType::Double,
            nullable: true,
        },
    }
}

fn time_part(part: Part) -> Result<Bound, Refusal> {
    let result = match part {
        Part::Hour | Part::Minute => DataType::Integer,
        Part::Second => seconds()?,
        Part::Year
        | Part::Quarter
        | Part::Month
        | Part::Week
        | Part::Day
        | Part::DayOfWeek
        | Part::DayOfWeekIso
        | Part::DayOfYear
        | Part::YearOfWeek => {
            return Err(not_yet("an extract field of a TIME without cells"));
        }
    };
    Ok(Bound {
        conversions: vec![Conversion::Keep; 2],
        output: Output::Value {
            data_type: result,
            nullable: true,
        },
    })
}

pub(crate) fn date_part_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let [field, source] = input.arguments else {
        return Err(internal("a field and a source"));
    };
    if field.foldable
        && matches!(
            field.value,
            Some(Scalar::Null(
                DataType::Null | DataType::String(_) | DataType::Char(_) | DataType::Varchar(_)
            ))
        )
    {
        return Ok(null_field());
    }
    if field.foldable && field.value.is_none() {
        return Err(not_yet("a field that is foldable but not a literal"));
    }
    let Some(Scalar::String(text, _)) = field.value.as_ref().filter(|_| field.foldable) else {
        return Err(Refusal::new(
            Condition::NonFoldableArgument,
            vec![
                ("funcName", Fill::Function),
                ("paramName", Fill::Text("`field`".to_string())),
                ("paramType", Fill::Text("\"STRING\"".to_string())),
            ],
        ));
    };
    let upper = text.to_uppercase();
    let Some((_, part)) = NAMES.iter().find(|(name, _)| *name == upper) else {
        return Err(not_yet("an invalid extract field"));
    };
    if let DataType::Time(_) = source.data_type {
        return time_part(*part);
    }
    if interval(&source.data_type) {
        return match interval_part(*part, &source.data_type) {
            Some(result) => Ok(Bound {
                conversions: vec![Conversion::Keep; 2],
                output: Output::Value {
                    data_type: result?,
                    nullable: source.nullable,
                },
            }),
            None => Err(not_yet("an extract field the interval does not hold")),
        };
    }
    let (expect, result) = match part {
        Part::Hour | Part::Minute => (Expect::AnyTimestamp, DataType::Integer),
        Part::Second => (Expect::AnyTimestamp, seconds()?),
        Part::Year
        | Part::Quarter
        | Part::Month
        | Part::Week
        | Part::Day
        | Part::DayOfWeek
        | Part::DayOfWeekIso
        | Part::DayOfYear
        | Part::YearOfWeek => (Expect::Exact(DataType::Date), DataType::Integer),
    };
    let inner = [source.clone()];
    let bound = DataRule {
        arguments: each(vec![expect]),
        result: ResultType::Fixed(result),
        nullable: Nullable::Arguments,
    }
    .resolve(&RuleInput {
        arguments: &inner,
        mode: input.mode,
        coercion: input.coercion,
    })
    .map_err(|mut refusal| {
        for (_, fill) in &mut refusal.parameters {
            if let Fill::Argument(at) = fill {
                *at += 1;
            } else if matches!(fill, Fill::Call) {
                *fill = Fill::Text(format!("\"{}(\u{1}1\u{1})\"", inner_name(*part)));
            }
        }
        refusal.conversions.insert(0, Conversion::Keep);
        refusal
    })?;
    let mut conversions = vec![Conversion::Keep];
    conversions.extend(bound.conversions);
    Ok(Bound {
        conversions,
        output: bound.output,
    })
}

fn inner_name(part: Part) -> &'static str {
    match part {
        Part::Year => "year",
        Part::Quarter => "quarter",
        Part::Month => "month",
        Part::Week => "weekofyear",
        Part::Day => "dayofmonth",
        Part::DayOfWeek => "dayofweek",
        Part::DayOfWeekIso => "weekday",
        Part::DayOfYear => "dayofyear",
        Part::YearOfWeek => "yearofweek",
        Part::Hour => "hour",
        Part::Minute => "minute",
        Part::Second => "secondwithfraction",
    }
}

#[cfg(test)]
mod tests {
    use repark_error::Condition;
    use repark_function_api::{
        Argument, Coercion, CommonKind, Converted, Expect, Mode, Output, RuleInput, Site,
    };
    use repark_types::{CharLength, DataType, DayTimeField, DecimalType, Scalar, YearMonthField};

    use super::{NAMES, date_part_rule};

    struct Stub;

    impl Coercion for Stub {
        fn implicit(
            &self,
            from: &DataType,
            to: &Expect,
            _site: Site,
            _mode: &Mode,
        ) -> Option<Converted> {
            if matches!((from, to), (DataType::Date, Expect::AnyTimestamp)) {
                return Some(Converted::new(DataType::Timestamp, false));
            }
            if matches!(
                (from, to),
                (DataType::Timestamp, Expect::Exact(DataType::Date))
            ) {
                return Some(Converted::new(DataType::Date, false));
            }
            None
        }

        fn common(&self, types: &[DataType], _kind: CommonKind, _mode: &Mode) -> Option<DataType> {
            types.first().cloned()
        }

        fn may_be_null(&self, _from: &DataType, _to: &DataType, _mode: &Mode) -> bool {
            false
        }
    }

    fn resolve(field: Argument, source: Argument) -> Result<Output, repark_function_api::Refusal> {
        let mode = Mode::default();
        let arguments = [field, source];
        date_part_rule(&RuleInput {
            arguments: &arguments,
            mode: &mode,
            coercion: &Stub,
        })
        .map(|bound| bound.output)
    }

    #[test]
    fn every_spark_field_name_binds_on_timestamp_in_three_cases() {
        assert_eq!(NAMES.len(), 38);
        let source = Argument::column(DataType::Timestamp, false);
        for (name, _) in NAMES {
            for form in [(*name).to_string(), name.to_ascii_lowercase()] {
                let found = resolve(Argument::constant(Scalar::string(&form)), source.clone());
                assert!(found.is_ok(), "{form}: {found:?}");
            }
        }
    }

    #[test]
    fn unicode_root_uppercase_matches_spark_for_long_s_and_dotless_i() {
        let source = Argument::column(DataType::Timestamp, false);
        let sec = resolve(
            Argument::constant(Scalar::string("\u{017f}")),
            source.clone(),
        )
        .unwrap();
        assert_eq!(
            sec,
            Output::Value {
                data_type: DataType::Decimal(DecimalType::new(8, 6).unwrap()),
                nullable: false,
            }
        );
        let min = resolve(Argument::constant(Scalar::string("m\u{0131}n")), source).unwrap();
        assert_eq!(
            min,
            Output::Value {
                data_type: DataType::Integer,
                nullable: false,
            }
        );
    }

    #[test]
    fn typed_null_field_accepts_void_and_string_family_and_refuses_others() {
        let source = Argument::column(DataType::Timestamp, false);
        for allowed in [
            DataType::Null,
            DataType::string(),
            DataType::Char(CharLength::new(4).unwrap()),
            DataType::Varchar(CharLength::new(4).unwrap()),
        ] {
            let found = resolve(
                Argument::constant(Scalar::Null(allowed.clone())),
                source.clone(),
            );
            assert_eq!(
                found.unwrap(),
                Output::Value {
                    data_type: DataType::Double,
                    nullable: true,
                },
                "{allowed:?}"
            );
        }
        for rejected in [
            DataType::Integer,
            DataType::Decimal(DecimalType::new(10, 2).unwrap()),
            DataType::Date,
        ] {
            let err = resolve(
                Argument::constant(Scalar::Null(rejected.clone())),
                source.clone(),
            )
            .unwrap_err();
            assert_eq!(
                err.condition,
                Condition::NonFoldableArgument,
                "{rejected:?}"
            );
        }
    }

    #[test]
    fn refused_fields_fall_back_by_distinct_construct_names() {
        let ts = Argument::column(DataType::Timestamp, false);
        let time = Argument::column(DataType::time(6).unwrap(), false);
        let ym = Argument::column(
            DataType::year_month(YearMonthField::Year, YearMonthField::Year).unwrap(),
            false,
        );
        let dt = Argument::column(
            DataType::day_time(DayTimeField::Day, DayTimeField::Hour).unwrap(),
            false,
        );
        let cases = [
            ("epoch", ts.clone(), "an invalid extract field"),
            ("dayofyear", ts, "an invalid extract field"),
            ("qtr", time, "an extract field of a TIME without cells"),
            ("mon", ym, "an extract field the interval does not hold"),
            ("mins", dt, "an extract field the interval does not hold"),
        ];
        for (field, source, expected) in cases {
            let err = resolve(Argument::constant(Scalar::string(field)), source).unwrap_err();
            assert_eq!(err.condition, Condition::ReparkNotSupportedYet, "{field}");
            assert_eq!(
                err.parameters.first(),
                Some(&(
                    "construct",
                    repark_function_api::Fill::Text(expected.to_string())
                )),
                "{field}"
            );
        }
    }
}
