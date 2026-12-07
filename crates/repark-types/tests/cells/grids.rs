use repark_error::{Condition, Error};
use repark_types::{
    ArrayValue, Collation, DataType, DayTimeValue, Field, MapValue, ParseOptions, Scalar,
    StructValue, YearMonthValue, parse_data_type, parse_ddl, parse_table_schema,
};

use crate::support::{Table, report};

const READER: &str = include_str!("../fixtures/reader_grid.tsv");
const LETTERS: &str = include_str!("../fixtures/identifier_letters.tsv");
const COLLATED: &str = include_str!("../fixtures/collated.tsv");
const NAMED: &str = include_str!("../fixtures/named_struct.tsv");
const STRINGS: &str = include_str!("../fixtures/string_equality.tsv");
const PAIRS: &str = include_str!("../fixtures/case_pairs.tsv");
const INTERVALS: &str = include_str!("../fixtures/interval_parts.tsv");

fn condition_text(error: &Error) -> String {
    match error.condition() {
        Condition::ReparkTypeIntegerOutOfRange => "PY:NumberFormatException".to_string(),
        other => other.name().to_string(),
    }
}

fn read(form: &str, text: &str) -> Result<DataType, Error> {
    let options = ParseOptions::default();
    match form {
        "data_type" => parse_data_type(text, options),
        "table_schema" => parse_table_schema(text, options).map(|s| s.to_struct()),
        _ => parse_ddl(text, options),
    }
}

fn shown(result: &Result<DataType, Error>) -> String {
    match result {
        Ok(t) => format!("{}\u{1f}{}", t.sql(), t.catalog_string()),
        Err(e) => condition_text(e),
    }
}

#[test]
fn reader_grid_equals_spark_on_every_cell() {
    let table = Table::parse(READER);
    let mut failures = Vec::new();
    for row in &table.rows {
        let text = table.cell(row, "input");
        let ours = shown(&read(table.cell(row, "form"), text));
        if ours != table.cell(row, "result") {
            failures.push(format!(
                "{} {} {} {text:?} ours {ours} spark {}",
                table.cell(row, "id"),
                table.cell(row, "finding"),
                table.cell(row, "form"),
                table.cell(row, "result")
            ));
        }
    }
    report("reader grid", table.rows.len(), &failures);
}

#[test]
fn identifier_letters_equal_spark_on_every_cell() {
    let table = Table::parse(LETTERS);
    let mut failures = Vec::new();
    for row in &table.rows {
        let code: u32 = table.cell(row, "code").parse().expect("code point");
        let letter = char::from_u32(code).expect("char");
        let ours = shown(&read("data_type", &format!("struct<a{letter}:int>")));
        if ours != table.cell(row, "result") {
            failures.push(format!(
                "{} {code:x} ours {ours} spark {}",
                table.cell(row, "id"),
                table.cell(row, "result")
            ));
        }
    }
    report("identifier letters", table.rows.len(), &failures);
}

fn collation(name: &str) -> Collation {
    let parts: Vec<String> = name.split('.').map(str::to_string).collect();
    Collation::from_qualified(&parts).expect("collation")
}

fn collated_value(shape: &str, text: &str, collation: Collation) -> Scalar {
    let string = DataType::String(collation);
    let one = Scalar::String(text.to_string(), collation);
    let field = |data_type: DataType| vec![Field::new("f", data_type, true)];
    let array = |values: Vec<Scalar>| {
        Scalar::Array(ArrayValue::new(string.clone(), true, values).expect("array"))
    };
    match shape {
        "plain" => one,
        "array" => array(vec![one]),
        "array2" => array(vec![one, Scalar::String("z".to_string(), collation)]),
        "map_key" => Scalar::Map(
            MapValue::new(
                string,
                DataType::Integer,
                true,
                vec![(one, Scalar::Integer(1))],
            )
            .expect("map"),
        ),
        "map_value" => Scalar::Map(
            MapValue::new(
                DataType::Integer,
                string,
                true,
                vec![(Scalar::Integer(1), one)],
            )
            .expect("map"),
        ),
        "struct" => Scalar::Struct(StructValue::new(field(string), vec![one]).expect("struct")),
        "nested" => {
            let inner = array(vec![one]);
            let inner_type = DataType::array(string, true);
            let row = Scalar::Struct(
                StructValue::new(field(inner_type.clone()), vec![inner]).expect("struct"),
            );
            let row_type = DataType::Struct(field(inner_type));
            Scalar::Array(ArrayValue::new(row_type, true, vec![row]).expect("array"))
        }
        _ => Scalar::Null(string),
    }
}

#[test]
fn collated_literals_equal_spark_on_every_cell() {
    let table = Table::parse(COLLATED);
    let mut failures = Vec::new();
    for row in &table.rows {
        let collation = collation(table.cell(row, "collation"));
        let value = collated_value(table.cell(row, "shape"), table.cell(row, "text"), collation);
        if value.sql() != table.cell(row, "literal") {
            failures.push(format!(
                "{} ours {} spark {}",
                table.cell(row, "id"),
                value.sql(),
                table.cell(row, "literal")
            ));
        }
    }
    report("collated literals", table.rows.len(), &failures);
}

fn named_value(shape: &str, name: &str) -> Scalar {
    let one = |name: &str, value: Scalar| {
        let field = Field::new(name, value.data_type(), true);
        Scalar::Struct(StructValue::new(vec![field], vec![value]).expect("struct"))
    };
    match shape {
        "int" => one(name, Scalar::Integer(1)),
        "string" => one(name, Scalar::string("v'w")),
        "two" => {
            let fields = vec![
                Field::new(name, DataType::Integer, true),
                Field::new("z", DataType::Integer, true),
            ];
            let values = vec![Scalar::Integer(1), Scalar::Integer(2)];
            Scalar::Struct(StructValue::new(fields, values).expect("struct"))
        }
        "nested" => one("o", one(name, Scalar::Integer(1))),
        _ => {
            let inner = one(name, Scalar::Integer(1));
            Scalar::Array(ArrayValue::new(inner.data_type(), true, vec![inner]).expect("array"))
        }
    }
}

#[test]
fn named_struct_literals_equal_spark_on_every_cell() {
    let table = Table::parse(NAMED);
    let mut failures = Vec::new();
    for row in &table.rows {
        let value = named_value(table.cell(row, "shape"), table.cell(row, "name"));
        if value.sql() != table.cell(row, "literal") {
            failures.push(format!(
                "{} ours {} spark {}",
                table.cell(row, "id"),
                value.sql(),
                table.cell(row, "literal")
            ));
        }
    }
    report("named struct literals", table.rows.len(), &failures);
}

fn decided(collation: Collation) -> bool {
    let name = collation.name();
    name.starts_with("UTF8_BINARY") || name.starts_with("UTF8_LCASE")
}

#[test]
fn string_equality_equals_spark_or_says_it_cannot_decide() {
    let table = Table::parse(STRINGS);
    let mut failures = Vec::new();
    let mut undecided = 0;
    for row in &table.rows {
        let collation = collation(table.cell(row, "collation"));
        let side = |name: &str| match table.cell(row, name) {
            "NULL" => Scalar::Null(DataType::String(collation)),
            text => Scalar::String(text.to_string(), collation),
        };
        let expected = table.cell(row, "result");
        let ours = match table.cell(row, "op") {
            "=" => side("left")
                .equals_sql(&side("right"))
                .map(|v| v.map_or("NULL".to_string(), |b| b.to_string())),
            "<=>" => side("left")
                .equals_null_safe(&side("right"))
                .map(|b| b.to_string()),
            _ => {
                let keys: Vec<&str> = table.cell(row, "right").split(',').collect();
                let entries = keys
                    .iter()
                    .enumerate()
                    .map(|(i, k)| {
                        let index = i32::try_from(i).expect("index");
                        (
                            Scalar::String((*k).to_string(), collation),
                            Scalar::Integer(index),
                        )
                    })
                    .collect();
                let map = MapValue::new(
                    DataType::String(collation),
                    DataType::Integer,
                    true,
                    entries,
                );
                match map {
                    Ok(_) => Ok("built".to_string()),
                    Err(e) if e.condition() == Condition::ReparkScalarOutOfRange => {
                        Ok("duplicate".to_string())
                    }
                    Err(e) => Err(e),
                }
            }
        };
        let spark = match (table.cell(row, "op"), expected) {
            ("map", text) if text.starts_with('[') => "built".to_string(),
            ("map", _) => "duplicate".to_string(),
            (_, text) => text.to_string(),
        };
        match ours {
            Ok(answer) if answer == spark => {}
            Err(e)
                if !decided(collation)
                    && e.condition() == Condition::ReparkCollationEqualityUndecided =>
            {
                undecided += 1;
            }
            other => failures.push(format!(
                "{} {} ours {other:?} spark {spark}",
                table.cell(row, "id"),
                collation.name()
            )),
        }
    }
    assert!(undecided > 0);
    report("string equality", table.rows.len(), &failures);
}

#[test]
fn case_insensitive_names_equal_spark_on_every_pair() {
    let table = Table::parse(PAIRS);
    let mut failures = Vec::new();
    for row in &table.rows {
        let field = |name: &str| {
            DataType::Struct(vec![Field::new(
                table.cell(row, name),
                DataType::Integer,
                true,
            )])
        };
        let (left, right) = (field("left"), field("right"));
        let ours = (
            left.equals_ignore_case_and_nullability(&right).to_string(),
            left.same_type(&right, false).to_string(),
        );
        let spark = (
            table
                .cell(row, "equalsIgnoreCaseAndNullability")
                .to_string(),
            table.cell(row, "sameType").to_string(),
        );
        if ours != spark {
            failures.push(format!(
                "{} {:?} {:?} ours {ours:?} spark {spark:?}",
                table.cell(row, "id"),
                table.cell(row, "left"),
                table.cell(row, "right")
            ));
        }
    }
    report("case pairs", table.rows.len(), &failures);
}

fn seconds(part: &str) -> Option<u64> {
    let (whole, fraction) = part.split_once('.').unwrap_or((part, ""));
    let fraction = format!("{fraction:0<6}");
    Some(whole.parse::<u64>().ok()? * 1_000_000 + fraction.parse::<u64>().ok()?)
}

fn day_time_parts(body: &str, end: usize) -> Option<[u64; 4]> {
    let (days, time) = match body.split_once(' ') {
        Some((d, t)) => (Some(d), Some(t)),
        None if end == 0 => (Some(body), None),
        None => (None, Some(body)),
    };
    let mut values = [0u64; 4];
    if let Some(days) = days {
        values[0] = days.parse().ok()?;
    }
    if let Some(time) = time {
        let anchor = end.max(1);
        let parts: Vec<&str> = time.split(':').collect();
        if parts.len() > anchor {
            return None;
        }
        for (back, part) in parts.iter().rev().enumerate() {
            let slot = anchor - back;
            values[slot] = if slot == 3 {
                seconds(part)?
            } else {
                part.parse().ok()?
            };
        }
    }
    Some(values)
}

fn interval_from_text(expr: &str) -> Option<Result<Scalar, Error>> {
    let rest = expr.strip_prefix("INTERVAL '")?;
    let (body, units) = rest.split_once("' ")?;
    let data_type = parse_data_type(&format!("INTERVAL {units}"), ParseOptions::default()).ok()?;
    let (negative, body) = match body.strip_prefix('-') {
        Some(b) => (true, b),
        None => (false, body),
    };
    match data_type {
        DataType::YearMonthInterval(range) => {
            let parts: Vec<&str> = body.split('-').collect();
            let number = |p: &str| p.parse::<u64>().ok();
            let (years, months) = match parts.as_slice() {
                [one] if units == "MONTH" => (0, number(one)?),
                [one] => (number(one)?, 0),
                [y, m] => (number(y)?, number(m)?),
                _ => return None,
            };
            Some(
                YearMonthValue::from_parts(negative, years, months, range)
                    .map(Scalar::YearMonthInterval),
            )
        }
        DataType::DayTimeInterval(range) => {
            let end = ["day", "hour", "minute", "second"]
                .iter()
                .position(|f| *f == range.end().word())?;
            let values = day_time_parts(body, end)?;
            Some(DayTimeValue::from_parts(negative, values, range).map(Scalar::DayTimeInterval))
        }
        _ => None,
    }
}

#[test]
fn interval_values_from_parts_are_refused_where_spark_refuses_the_literal() {
    let table = Table::parse(INTERVALS);
    let mut failures = Vec::new();
    for row in &table.rows {
        let expr = table.cell(row, "expr");
        let ours = interval_from_text(expr);
        let agrees = match (table.cell(row, "status"), &ours) {
            ("ok", Some(Ok(value))) => value.sql() == table.cell(row, "literal"),
            ("error", Some(Err(_)) | None) => true,
            _ => false,
        };
        if !agrees {
            failures.push(format!(
                "{} {expr}: ours {ours:?} spark {}",
                table.cell(row, "id"),
                table.cell(row, "literal")
            ));
        }
    }
    report("interval parts", table.rows.len(), &failures);
}
