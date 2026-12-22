// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use std::sync::Arc;

use arrow_array::{ArrayRef, Date32Array, TimestampMicrosecondArray, TimestampNanosecondArray};
use chrono::{NaiveDate, NaiveDateTime};

use super::create_transform_function;
use super::test::TestProjectionFixture;
use crate::expr::{Predicate, PredicateOperator};
use crate::spec::{Datum, NestedField, PrimitiveType, Transform, Type};

const PRE_EPOCH_VALUES: [&str; 12] = [
    "1969-12-30 23:59:59.5",
    "1969-12-30 23:59:59.000001",
    "1969-12-30 23:59:59.999999",
    "1969-12-30 23:59:59",
    "1969-12-31 00:00:00",
    "1969-12-31 00:00:00.5",
    "1969-12-31 23:59:59.5",
    "1969-11-30 23:59:59.5",
    "1968-12-31 23:59:59.5",
    "1899-12-31 23:59:59.5",
    "1970-01-01 00:00:00",
    "1970-01-01 23:59:59.5",
];

fn micros(value: &str) -> i64 {
    NaiveDateTime::parse_from_str(value, "%Y-%m-%d %H:%M:%S%.f")
        .expect("timestamp text")
        .and_utc()
        .timestamp_micros()
}

fn calendar_day(value: &str) -> i32 {
    let date = NaiveDateTime::parse_from_str(value, "%Y-%m-%d %H:%M:%S%.f")
        .expect("timestamp text")
        .date();
    let epoch = NaiveDate::from_ymd_opt(1970, 1, 1).expect("epoch");
    i32::try_from((date - epoch).num_days()).expect("day fits i32")
}

fn day_of(array: ArrayRef) -> Vec<i32> {
    let days = create_transform_function(&Transform::Day)
        .expect("day transform")
        .transform(array)
        .expect("day of a timestamp array");
    days.as_any()
        .downcast_ref::<Date32Array>()
        .expect("day yields dates")
        .values()
        .to_vec()
}

fn day_literal(datum: Datum) -> Datum {
    create_transform_function(&Transform::Day)
        .expect("day transform")
        .transform_literal_result(&datum)
        .expect("day of a timestamp literal")
}

#[test]
fn test_day_floors_pre_epoch_timestamps_like_java() {
    let expected: Vec<i32> = PRE_EPOCH_VALUES.iter().map(|v| calendar_day(v)).collect();
    let values: Vec<i64> = PRE_EPOCH_VALUES.iter().map(|v| micros(v)).collect();
    let nanos: Vec<i64> = values.iter().map(|v| v * 1_000).collect();
    for array in [
        Arc::new(TimestampMicrosecondArray::from(values.clone())) as ArrayRef,
        Arc::new(TimestampMicrosecondArray::from(values.clone()).with_timezone("UTC")),
        Arc::new(TimestampNanosecondArray::from(nanos.clone())),
        Arc::new(TimestampNanosecondArray::from(nanos.clone()).with_timezone("UTC")),
    ] {
        assert_eq!(day_of(array), expected);
    }
    for ((value, micro), nano) in PRE_EPOCH_VALUES.iter().zip(&values).zip(&nanos) {
        let day = Datum::date(calendar_day(value));
        assert_eq!(day_literal(Datum::timestamp_micros(*micro)), day, "{value}");
        assert_eq!(
            day_literal(Datum::timestamptz_micros(*micro)),
            day,
            "{value}"
        );
        assert_eq!(day_literal(Datum::timestamp_nanos(*nano)), day, "{value}");
        assert_eq!(day_literal(Datum::timestamptz_nanos(*nano)), day, "{value}");
    }
}

#[test]
fn test_day_floors_year_one_and_the_i64_extremes() {
    let year_one = "0001-01-01 23:59:59.5";
    assert_eq!(
        day_literal(Datum::timestamptz_micros(micros(year_one))),
        Datum::date(calendar_day(year_one))
    );
    assert_eq!(
        day_literal(Datum::timestamp_micros(i64::MIN)),
        Datum::date(-106_751_992)
    );
    assert_eq!(
        day_literal(Datum::timestamp_micros(i64::MAX)),
        Datum::date(106_751_991)
    );
    assert_eq!(
        day_literal(Datum::timestamp_nanos(i64::MIN)),
        Datum::date(-106_752)
    );
}

fn sorted_set(predicate: &Predicate) -> (PredicateOperator, Vec<String>) {
    let Predicate::Set(expr) = predicate else {
        panic!("expected a set predicate, got {predicate}");
    };
    let mut values: Vec<String> = expr.literals().iter().map(ToString::to_string).collect();
    values.sort();
    (expr.op(), values)
}

fn timestamp_fixture(ty: PrimitiveType) -> TestProjectionFixture {
    TestProjectionFixture::new(
        Transform::Day,
        "name",
        NestedField::required(1, "value", Type::Primitive(ty)),
    )
}

fn literal_for(ty: &PrimitiveType, value: &str) -> Datum {
    match ty {
        PrimitiveType::Timestamp => Datum::timestamp_micros(micros(value)),
        PrimitiveType::Timestamptz => Datum::timestamptz_micros(micros(value)),
        PrimitiveType::TimestampNs => Datum::timestamp_nanos(micros(value) * 1_000),
        _ => Datum::timestamptz_nanos(micros(value) * 1_000),
    }
}

const TIMESTAMP_TYPES: [PrimitiveType; 4] = [
    PrimitiveType::Timestamp,
    PrimitiveType::Timestamptz,
    PrimitiveType::TimestampNs,
    PrimitiveType::TimestamptzNs,
];

#[test]
fn test_day_inclusive_projection_keeps_the_old_next_day_value() -> repark_iceberg_error::Result<()>
{
    let value = "1969-12-30 23:59:59.5";
    for ty in TIMESTAMP_TYPES {
        let fixture = timestamp_fixture(ty.clone());
        let literal = literal_for(&ty, value);
        for op in [PredicateOperator::LessThan, PredicateOperator::LessThanOrEq] {
            fixture.assert_projection(
                &fixture.binary_predicate(op, literal.clone()),
                Some("name <= 1969-12-31"),
            )?;
        }
        for op in [
            PredicateOperator::GreaterThan,
            PredicateOperator::GreaterThanOrEq,
        ] {
            fixture.assert_projection(
                &fixture.binary_predicate(op, literal.clone()),
                Some("name >= 1969-12-30"),
            )?;
        }
        let eq = Transform::Day
            .project(
                "name",
                &fixture.binary_predicate(PredicateOperator::Eq, literal.clone()),
            )?
            .expect("equality projects");
        assert_eq!(
            sorted_set(&eq),
            (PredicateOperator::In, vec![
                "1969-12-30".to_string(),
                "1969-12-31".to_string()
            ]),
            "{ty}"
        );
        let set = Transform::Day
            .project(
                "name",
                &fixture.set_predicate(PredicateOperator::In, vec![
                    literal.clone(),
                    literal_for(&ty, "1970-01-02 00:00:00"),
                ]),
            )?
            .expect("IN projects");
        assert_eq!(
            sorted_set(&set),
            (PredicateOperator::In, vec![
                "1969-12-30".to_string(),
                "1969-12-31".to_string(),
                "1970-01-02".to_string()
            ]),
            "{ty}"
        );
    }
    Ok(())
}

#[test]
fn test_day_projection_over_date_is_not_widened() -> repark_iceberg_error::Result<()> {
    let fixture = timestamp_fixture(PrimitiveType::Date);
    let day = Datum::date(-2);
    fixture.assert_projection(
        &fixture.binary_predicate(PredicateOperator::Eq, day.clone()),
        Some("name = 1969-12-30"),
    )?;
    fixture.assert_projection(
        &fixture.binary_predicate(PredicateOperator::LessThanOrEq, day.clone()),
        Some("name <= 1969-12-30"),
    )?;
    let strict = Transform::Day.strict_project(
        "name",
        &fixture.binary_predicate(PredicateOperator::GreaterThanOrEq, day),
    )?;
    assert_eq!(strict.expect("strict >=").to_string(), "name > 1969-12-29");
    Ok(())
}

fn strict(
    ty: &PrimitiveType,
    op: PredicateOperator,
    value: &str,
) -> repark_iceberg_error::Result<Option<Predicate>> {
    let fixture = timestamp_fixture(ty.clone());
    Transform::Day.strict_project(
        "name",
        &fixture.binary_predicate(op, literal_for(ty, value)),
    )
}

#[test]
fn test_day_strict_projection_excludes_the_old_next_day_value() -> repark_iceberg_error::Result<()>
{
    for ty in TIMESTAMP_TYPES {
        let projected = strict(
            &ty,
            PredicateOperator::GreaterThanOrEq,
            "1969-12-31 00:00:00",
        )?;
        assert_eq!(
            projected.expect("strict >=").to_string(),
            "name > 1969-12-31",
            "{ty}"
        );
        let projected = strict(&ty, PredicateOperator::GreaterThan, "1969-12-30 23:59:59.5")?;
        assert_eq!(
            projected.expect("strict >").to_string(),
            "name > 1969-12-31",
            "{ty}"
        );
        let projected = strict(&ty, PredicateOperator::GreaterThan, "1970-01-01 00:00:00")?;
        assert_eq!(
            projected.expect("strict > at 0").to_string(),
            "name > 1970-01-02",
            "{ty}"
        );
        let projected = strict(&ty, PredicateOperator::GreaterThan, "1970-01-05 00:00:00")?;
        assert_eq!(
            projected.expect("strict > later").to_string(),
            "name > 1970-01-05",
            "{ty}"
        );
        let projected = strict(&ty, PredicateOperator::LessThan, "1969-12-30 23:59:59.5")?;
        assert_eq!(
            projected.expect("strict <").to_string(),
            "name < 1969-12-30",
            "{ty}"
        );
        assert!(strict(&ty, PredicateOperator::Eq, "1969-12-30 23:59:59.5")?.is_none());
        let projected =
            strict(&ty, PredicateOperator::NotEq, "1969-12-30 23:59:59.5")?.expect("strict !=");
        assert_eq!(
            sorted_set(&projected),
            (PredicateOperator::NotIn, vec![
                "1969-12-30".to_string(),
                "1969-12-31".to_string()
            ]),
            "{ty}"
        );
        let fixture = timestamp_fixture(ty.clone());
        let projected = Transform::Day
            .strict_project(
                "name",
                &fixture.set_predicate(PredicateOperator::NotIn, vec![
                    literal_for(&ty, "1969-12-30 23:59:59.5"),
                    literal_for(&ty, "1970-01-03 00:00:00"),
                ]),
            )?
            .expect("strict NOT IN");
        assert_eq!(
            sorted_set(&projected),
            (PredicateOperator::NotIn, vec![
                "1969-12-30".to_string(),
                "1969-12-31".to_string(),
                "1970-01-03".to_string()
            ]),
            "{ty}"
        );
    }
    Ok(())
}
