use std::collections::{BTreeMap, BTreeSet};

use repark_error::Condition;
use repark_types::{DataType, Scalar};

use super::{answers, load};
use crate::stored::{Column, Context, Entry, Kind, Order};

fn variant(data_type: &DataType) -> &'static str {
    match data_type {
        DataType::Null => "null",
        DataType::Boolean => "boolean",
        DataType::Byte => "byte",
        DataType::Short => "short",
        DataType::Integer => "int",
        DataType::Long => "long",
        DataType::Float => "float",
        DataType::Double => "double",
        DataType::Decimal(_) => "decimal",
        DataType::String(_) => "string",
        DataType::Char(_) => "char",
        DataType::Varchar(_) => "varchar",
        DataType::Binary => "binary",
        DataType::Date => "date",
        DataType::Timestamp => "timestamp",
        DataType::TimestampNtz => "timestamp_ntz",
        DataType::TimestampNs => "timestamp_ns",
        DataType::TimestampTzNs => "timestamptz_ns",
        DataType::Time(_) => "time",
        DataType::CalendarInterval => "calendar_interval",
        DataType::YearMonthInterval(_) => "year_month",
        DataType::DayTimeInterval(_) => "day_time",
        DataType::Array { .. } => "array",
        DataType::Map { .. } => "map",
        DataType::Struct(_) => "struct",
        DataType::Variant => "variant",
        DataType::Geometry(_) => "geometry",
        DataType::Geography(_) => "geography",
    }
}

const EVERY_TYPE: usize = 26;

const PRINTED_UNLIKE_SPARK: [&str; 3] =
    ["rows.char_varchar", "rows.nested_char", "rows.session_zone"];

fn collect(data_type: &DataType, nested: bool, seen: &mut BTreeSet<String>) {
    let name = variant(data_type);
    seen.insert(name.to_string());
    if nested {
        seen.insert(format!("nested {name}"));
    }
    match data_type {
        DataType::Array { element, .. } => collect(element, true, seen),
        DataType::Map { key, value, .. } => {
            collect(key, true, seen);
            collect(value, true, seen);
        }
        DataType::Struct(fields) => {
            for field in fields {
                collect(field.data_type(), true, seen);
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
        | DataType::CalendarInterval
        | DataType::YearMonthInterval(_)
        | DataType::DayTimeInterval(_)
        | DataType::Variant
        | DataType::Geometry(_)
        | DataType::Geography(_) => {}
    }
}

fn assert_printed_as_spark(id: &str, column: &Column) {
    let data_type = column.data_type();
    assert_eq!(
        data_type.simple_string(),
        column.simple_string(),
        "{id} {}",
        column.name()
    );
    assert_eq!(
        data_type.catalog_string(),
        column.catalog_string(),
        "{id} {}",
        column.name()
    );
    assert_eq!(data_type.sql(), column.sql(), "{id} {}", column.name());
}

#[test]
fn query_rows_read_back_as_typed_values_printed_as_spark_printed_them() {
    let mut seen = BTreeSet::new();
    let mut unlike = BTreeMap::new();
    let mut queries = 0;
    for answer in answers("rows") {
        if answer.is_refused() {
            continue;
        }
        queries += 1;
        let rows = answer.rows().unwrap();
        for column in rows.columns() {
            assert_printed_as_spark(answer.id(), column);
            collect(column.data_type(), false, &mut seen);
        }
        for row in rows.rows() {
            let whole = row.as_struct(rows.columns()).unwrap();
            if whole.sql() != row.literal() {
                unlike.insert(
                    answer.id().to_string(),
                    (whole.sql(), row.literal().to_string()),
                );
            }
            for (value, column) in row.values().iter().zip(rows.columns()) {
                assert!(
                    value.data_type().equals_exact(column.data_type()) || value.is_null(),
                    "{}",
                    answer.id()
                );
            }
        }
    }
    assert!(queries >= 40, "{queries} answered queries");
    let unlike_cells: Vec<&str> = unlike.keys().map(String::as_str).collect();
    assert_eq!(unlike_cells, PRINTED_UNLIKE_SPARK, "{unlike:#?}");
    let top: Vec<&String> = seen
        .iter()
        .filter(|name| !name.starts_with("nested "))
        .collect();
    assert_eq!(top.len(), EVERY_TYPE, "{top:?}");
    for nested in [
        "array",
        "map",
        "struct",
        "string",
        "char",
        "varchar",
        "day_time",
        "year_month",
        "time",
    ] {
        assert!(
            seen.contains(&format!("nested {nested}")),
            "no nested {nested}: {seen:?}"
        );
    }
}

#[test]
fn analysis_alone_gives_columns_or_a_condition_with_its_place() {
    let set = answers("analysis");
    assert_eq!(set.len(), 40);
    let mut refused = 0;
    for answer in &set {
        assert_eq!(answer.request().kind(), Kind::Columns);
        if answer.is_refused() {
            refused += 1;
            let error = answer.error().unwrap();
            assert!(error.condition_name().is_some(), "{}", answer.id());
            assert!(
                !error.parameters().is_empty() || error.template().is_some(),
                "{}",
                answer.id()
            );
            assert!(error.context().is_some(), "{} has no place", answer.id());
            assert!(answer.columns().is_err());
        } else {
            for column in answer.columns().unwrap() {
                assert_printed_as_spark(answer.id(), column);
            }
        }
    }
    assert!(refused >= 8, "{refused} refused");
}

#[test]
fn a_refusal_reads_as_a_repark_error_condition_with_its_parameters_and_place() {
    let set = load("grid");
    let error = set
        .get("grid.c2.del.exists.talias.full")
        .unwrap()
        .error()
        .unwrap();
    assert_eq!(
        error.condition(),
        Some(Condition::UnresolvedColumnWithSuggestion)
    );
    assert_eq!(error.sql_state(), Some("42703"));
    assert_eq!(
        error.parameter("objectName"),
        Some("`ice`.`ns`.`t_20013`.`k`")
    );
    assert_eq!(error.fragment(), Some("ice.ns.t_20013.k"));
    assert!(matches!(
        error.context(),
        Some(Context::Fragment { line: 1, .. })
    ));
    let engine = error.engine_error().unwrap();
    assert_eq!(engine.message(), error.message());
}

#[test]
fn verdicts_hold_spark_trees_or_its_parse_errors() {
    let mut accepted = 0;
    for answer in answers("verdicts") {
        let entry = answer.request().entry();
        assert!(matches!(entry, Some(Entry::Statement | Entry::Expression)));
        if answer.is_refused() {
            let error = answer.error().unwrap();
            assert!(
                error
                    .java_class()
                    .unwrap_or_default()
                    .ends_with("ParseException"),
                "{}",
                answer.id()
            );
            assert!(error.condition_name().is_some(), "{}", answer.id());
        } else {
            assert!(!answer.tree().unwrap().is_empty());
            accepted += 1;
        }
    }
    assert!(accepted >= 20, "{accepted}");
}

#[test]
fn printed_types_and_literals_equal_what_spark_printed() {
    let mut checked = 0;
    for answer in answers("printed") {
        if answer.is_refused() {
            assert!(answer.error().unwrap().condition_name().is_some());
            continue;
        }
        let printed = if answer.request().entry() == Some(Entry::Type) {
            answer.printed_type().unwrap()
        } else {
            let literal = answer.printed_literal().unwrap();
            assert_eq!(literal.value().sql(), literal.literal(), "{}", answer.id());
            literal.printed_type()
        };
        let data_type = printed.data_type();
        assert_eq!(
            data_type.simple_string(),
            printed.simple_string(),
            "{}",
            answer.id()
        );
        assert_eq!(
            data_type.catalog_string(),
            printed.catalog_string(),
            "{}",
            answer.id()
        );
        assert_eq!(data_type.sql(), printed.sql(), "{}", answer.id());
        assert_eq!(
            data_type.type_name(),
            printed.type_name(),
            "{}",
            answer.id()
        );
        checked += 1;
    }
    assert!(checked >= 45, "{checked}");
}

#[test]
fn a_row_change_keeps_the_table_after_it_and_the_refusal() {
    for set in ["grid", "tables"] {
        for answer in answers(set) {
            let rows = answer.rows().unwrap();
            assert_eq!(rows.order(), Order::Sorted, "{}", answer.id());
            for row in rows.rows() {
                assert_eq!(row.as_struct(rows.columns()).unwrap().sql(), row.literal());
            }
        }
    }
    let tables = load("tables");
    let refused = tables.get("table.merge_cardinality_refused").unwrap();
    assert!(
        refused
            .error()
            .unwrap()
            .condition_name()
            .unwrap()
            .starts_with("MERGE_CARDINALITY_VIOLATION")
    );
    assert_eq!(refused.rows().unwrap().rows().len(), 3);
}

#[test]
fn facts_hold_a_setting_value_or_its_refusal() {
    let set = load("facts");
    let ansi = set
        .get("fact.spark.sql.ansi.enabled")
        .unwrap()
        .facts()
        .unwrap();
    assert_eq!(ansi, [("value".to_string(), "true".to_string())]);
    assert!(set.get("fact.spark.sql.no.such.key").unwrap().is_refused());
}

#[test]
fn rows_compare_in_order_only_when_spark_kept_it() {
    let set = load("rows");
    let kept = set.get("rows.order_kept").unwrap().rows().unwrap();
    assert_eq!(kept.order(), Order::Kept);
    let values: Vec<Vec<Scalar>> = kept
        .rows()
        .iter()
        .map(|row| row.values().to_vec())
        .collect();
    assert!(values[0][0].is_identical(&Scalar::Integer(3)));
    kept.matches(&values).unwrap();
    let mut reversed = values.clone();
    reversed.reverse();
    assert!(kept.matches(&reversed).is_err());
    let free = set.get("rows.order_free").unwrap().rows().unwrap();
    assert_eq!(free.order(), Order::Sorted);
    let mut shuffled: Vec<Vec<Scalar>> = free
        .rows()
        .iter()
        .map(|row| row.values().to_vec())
        .collect();
    shuffled.rotate_left(1);
    free.matches(&shuffled).unwrap();
}

#[test]
fn signed_zero_and_nan_are_kept_apart() {
    let set = load("rows");
    let rows = set.get("rows.double_edges").unwrap().rows().unwrap();
    let values = rows.rows()[0].values().to_vec();
    let Scalar::Double(negative) = values[3] else {
        panic!("{:?}", values[3])
    };
    let Scalar::Double(positive) = values[4] else {
        panic!("{:?}", values[4])
    };
    assert!(negative.is_sign_negative() && negative == 0.0);
    assert!(positive.is_sign_positive() && positive == 0.0);
    let mut swapped = values.clone();
    swapped.swap(3, 4);
    assert!(rows.matches(&[swapped]).is_err());
    assert!(matches!(values[0], Scalar::Double(nan) if nan.is_nan()));
}

#[test]
fn a_binding_answer_holds_each_name_as_spark_bound_it() {
    let set = load("binding");
    let star = set.get("b.ci.0121").unwrap();
    assert_eq!(star.request().kind(), Kind::Binding);
    let binding = star.binding().unwrap();
    assert_eq!(binding.columns().len(), 10);
    assert_eq!(binding.bound().len(), 10);
    assert_eq!(binding.bound()[5], "(col 5)");
    assert_eq!(star.columns().unwrap().len(), 10);
    let path = set.get("b.ci.0004").unwrap().binding().unwrap();
    assert_eq!(path.bound(), ["(field (field (col 5) 1) 0)"]);
    assert_eq!(path.columns()[0].name(), "z");
    let map = set.get("b.ci.0008").unwrap().binding().unwrap();
    assert_eq!(map.bound(), ["(value (col 6) (lit 'x'))"]);
    let filtered = set.get("g.ci.9291").unwrap().binding().unwrap();
    assert_eq!(filtered.filters(), ["(GreaterThan (col 1) (lit 1))"]);
    let refused = set.get("b.ci.0012").unwrap();
    assert_eq!(
        refused.error().unwrap().condition(),
        Some(Condition::FieldNotFound)
    );
    assert!(refused.binding().is_err());
}
