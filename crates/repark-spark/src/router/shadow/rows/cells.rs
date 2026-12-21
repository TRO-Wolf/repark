use std::cmp::Ordering;

use datafusion::arrow::array::{Array, ArrayRef, RecordBatch};
use datafusion::common::ScalarValue;
use datafusion::error::Result;

const DOUBLE: f64 = 1e-9;
const SINGLE: f64 = 1e-6;
const FLOOR: f64 = 1e-15;

#[derive(Clone, Debug, PartialEq)]
pub(super) enum Cell {
    Null,
    Bool(bool),
    Int(i128),
    Exact(i128, i8),
    Float(f64, bool),
    Text(String),
    Bytes(Vec<u8>),
    Instant(i128),
    Day(i64),
    Many(Vec<Cell>),
    Pairs(Vec<(Cell, Cell)>),
    Other(String),
}

pub(super) type Row = Vec<Cell>;

pub(super) fn first_difference(old: &[Row], new: &[Row]) -> Option<(usize, String)> {
    old.iter()
        .zip(new)
        .enumerate()
        .find_map(|(at, (left, right))| {
            if left.len() != right.len() {
                return Some((at, "row width".to_string()));
            }
            left.iter()
                .zip(right)
                .find_map(|(left, right)| differ(left, right))
                .map(|reason| (at, reason))
        })
}

pub(super) fn cells(batches: &[RecordBatch]) -> Result<Vec<Row>> {
    let mut rows = Vec::new();
    for batch in batches {
        for at in 0..batch.num_rows() {
            let row = batch
                .columns()
                .iter()
                .map(|column| {
                    ScalarValue::try_from_array(column, at).and_then(|value| cell(&value))
                })
                .collect::<Result<Row>>()?;
            rows.push(row);
        }
    }
    Ok(rows)
}

fn many(array: &ArrayRef) -> Result<Cell> {
    (0..array.len())
        .map(|at| ScalarValue::try_from_array(array, at).and_then(|value| cell(&value)))
        .collect::<Result<Vec<Cell>>>()
        .map(Cell::Many)
}

pub(super) fn exact(mut value: i128, mut scale: i8) -> Cell {
    while scale > 0 && value % 10 == 0 {
        value /= 10;
        scale -= 1;
    }
    while scale < 0 {
        let Some(grown) = value.checked_mul(10) else {
            break;
        };
        value = grown;
        scale += 1;
    }
    if scale == 0 {
        Cell::Int(value)
    } else {
        Cell::Exact(value, scale)
    }
}

fn cell(value: &ScalarValue) -> Result<Cell> {
    if value.is_null() {
        return Ok(Cell::Null);
    }
    Ok(match value {
        ScalarValue::Boolean(Some(held)) => Cell::Bool(*held),
        ScalarValue::Float16(Some(held)) => Cell::Float(f64::from(held.to_f32()), true),
        ScalarValue::Float32(Some(held)) => Cell::Float(f64::from(*held), true),
        ScalarValue::Float64(Some(held)) => Cell::Float(*held, false),
        ScalarValue::Decimal32(Some(held), _, scale) => exact(i128::from(*held), *scale),
        ScalarValue::Decimal64(Some(held), _, scale) => exact(i128::from(*held), *scale),
        ScalarValue::Decimal128(Some(held), _, scale) => exact(*held, *scale),
        ScalarValue::Int8(Some(held)) => Cell::Int(i128::from(*held)),
        ScalarValue::Int16(Some(held)) => Cell::Int(i128::from(*held)),
        ScalarValue::Int32(Some(held)) => Cell::Int(i128::from(*held)),
        ScalarValue::Int64(Some(held)) => Cell::Int(i128::from(*held)),
        ScalarValue::UInt8(Some(held)) => Cell::Int(i128::from(*held)),
        ScalarValue::UInt16(Some(held)) => Cell::Int(i128::from(*held)),
        ScalarValue::UInt32(Some(held)) => Cell::Int(i128::from(*held)),
        ScalarValue::UInt64(Some(held)) => Cell::Int(i128::from(*held)),
        ScalarValue::Utf8(Some(held))
        | ScalarValue::Utf8View(Some(held))
        | ScalarValue::LargeUtf8(Some(held)) => Cell::Text(held.clone()),
        ScalarValue::Binary(Some(held))
        | ScalarValue::BinaryView(Some(held))
        | ScalarValue::LargeBinary(Some(held))
        | ScalarValue::FixedSizeBinary(_, Some(held)) => Cell::Bytes(held.clone()),
        ScalarValue::List(held) => many(&held.value(0))?,
        ScalarValue::LargeList(held) => many(&held.value(0))?,
        ScalarValue::FixedSizeList(held) => many(&held.value(0))?,
        ScalarValue::ListView(held) => many(&held.value(0))?,
        ScalarValue::LargeListView(held) => many(&held.value(0))?,
        ScalarValue::Struct(held) => Cell::Many(
            held.columns()
                .iter()
                .map(|column| ScalarValue::try_from_array(column, 0).and_then(|value| cell(&value)))
                .collect::<Result<Vec<Cell>>>()?,
        ),
        ScalarValue::Map(held) => {
            let entries = held.value(0);
            let mut pairs = Vec::with_capacity(entries.len());
            for at in 0..entries.len() {
                let key = cell(&ScalarValue::try_from_array(entries.column(0), at)?)?;
                let value = cell(&ScalarValue::try_from_array(entries.column(1), at)?)?;
                pairs.push((key, value));
            }
            Cell::Pairs(pairs)
        }
        ScalarValue::Date32(Some(held)) => Cell::Day(i64::from(*held)),
        ScalarValue::Date64(Some(held)) => Cell::Day(held.div_euclid(86_400_000)),
        ScalarValue::TimestampSecond(Some(held), _) => {
            Cell::Instant(i128::from(*held) * 1_000_000_000)
        }
        ScalarValue::TimestampMillisecond(Some(held), _) => {
            Cell::Instant(i128::from(*held) * 1_000_000)
        }
        ScalarValue::TimestampMicrosecond(Some(held), _) => {
            Cell::Instant(i128::from(*held) * 1_000)
        }
        ScalarValue::TimestampNanosecond(Some(held), _) => Cell::Instant(i128::from(*held)),
        ScalarValue::Dictionary(_, inner) | ScalarValue::RunEndEncoded(_, _, inner) => cell(inner)?,
        other => Cell::Other(other.to_string()),
    })
}

fn kind(value: &Cell) -> u8 {
    match value {
        Cell::Null => 0,
        Cell::Bool(_) => 1,
        Cell::Int(_) | Cell::Exact(..) | Cell::Float(..) => 2,
        Cell::Text(_) => 3,
        Cell::Bytes(_) => 4,
        Cell::Instant(_) => 5,
        Cell::Day(_) => 6,
        Cell::Many(_) => 7,
        Cell::Pairs(_) => 8,
        Cell::Other(_) => 9,
    }
}

fn name(value: &Cell) -> &'static str {
    match value {
        Cell::Null => "null",
        Cell::Bool(_) => "boolean",
        Cell::Int(_) | Cell::Exact(..) => "number",
        Cell::Float(..) => "float",
        Cell::Text(_) => "text",
        Cell::Bytes(_) => "binary",
        Cell::Instant(_) => "timestamp",
        Cell::Day(_) => "date",
        Cell::Many(_) => "nested",
        Cell::Pairs(_) => "map",
        Cell::Other(_) => "other",
    }
}

fn number(value: &Cell) -> f64 {
    match value {
        Cell::Int(held) => scaled(*held, 0),
        Cell::Exact(held, scale) => scaled(*held, *scale),
        Cell::Float(held, _) => *held,
        _ => f64::NAN,
    }
}

fn scaled(value: i128, scale: i8) -> f64 {
    format!("{value}e{}", -i32::from(scale))
        .parse()
        .unwrap_or(f64::NAN)
}

fn exactly(value: &Cell) -> (i128, i8) {
    match value {
        Cell::Int(held) => (*held, 0),
        Cell::Exact(held, scale) => (*held, *scale),
        _ => (0, 0),
    }
}

fn settle(value: f64) -> f64 {
    if value.is_nan() { f64::NAN } else { value }
}

fn order(left: &Cell, right: &Cell) -> Ordering {
    match (left, right) {
        (Cell::Bool(left), Cell::Bool(right)) => left.cmp(right),
        (Cell::Int(left), Cell::Int(right)) | (Cell::Instant(left), Cell::Instant(right)) => {
            left.cmp(right)
        }
        (Cell::Text(left), Cell::Text(right)) | (Cell::Other(left), Cell::Other(right)) => {
            left.cmp(right)
        }
        (Cell::Bytes(left), Cell::Bytes(right)) => left.cmp(right),
        (Cell::Day(left), Cell::Day(right)) => left.cmp(right),
        (Cell::Many(left), Cell::Many(right)) => listed(left, right),
        (Cell::Pairs(left), Cell::Pairs(right)) => left
            .iter()
            .zip(right)
            .map(|((lk, lv), (rk, rv))| order(lk, rk).then_with(|| order(lv, rv)))
            .find(|found| *found != Ordering::Equal)
            .unwrap_or_else(|| left.len().cmp(&right.len())),
        _ if kind(left) == 2 && kind(right) == 2 => settle(number(left))
            .total_cmp(&settle(number(right)))
            .then_with(|| exactly(left).cmp(&exactly(right))),
        _ => kind(left).cmp(&kind(right)),
    }
}

pub(super) fn listed(left: &[Cell], right: &[Cell]) -> Ordering {
    left.iter()
        .zip(right)
        .map(|(left, right)| order(left, right))
        .find(|found| *found != Ordering::Equal)
        .unwrap_or_else(|| left.len().cmp(&right.len()))
}

fn nested(same_length: bool, inner: Option<String>) -> Option<String> {
    if !same_length {
        return Some("nested length".to_string());
    }
    inner.map(|reason| {
        if reason.starts_with("nested") {
            reason
        } else {
            format!("nested {reason}")
        }
    })
}

fn numbers(left: &Cell, right: &Cell) -> Option<String> {
    let floats = (
        matches!(left, Cell::Float(..)),
        matches!(right, Cell::Float(..)),
    );
    if floats == (false, false) {
        return (exactly(left) != exactly(right)).then(|| "number".to_string());
    }
    let (one, two) = (number(left), number(right));
    if (one.is_nan() && two.is_nan()) || settle(one).total_cmp(&settle(two)) == Ordering::Equal {
        return None;
    }
    if one == 0.0 && two == 0.0 {
        return Some("float zero sign".to_string());
    }
    if !one.is_finite() || !two.is_finite() {
        return Some("float special".to_string());
    }
    let single = matches!(left, Cell::Float(_, true))
        || matches!(right, Cell::Float(_, true))
        || floats != (true, true);
    let tolerance = if single { SINGLE } else { DOUBLE };
    let gap = (one - two).abs();
    (gap > FLOOR && gap > tolerance * one.abs().max(two.abs()))
        .then(|| "float beyond tolerance".to_string())
}

pub(super) fn differ(left: &Cell, right: &Cell) -> Option<String> {
    match (left, right) {
        (Cell::Null, Cell::Null) => None,
        (Cell::Null, _) => Some("old null new value".to_string()),
        (_, Cell::Null) => Some("old value new null".to_string()),
        (Cell::Many(one), Cell::Many(two)) => nested(
            one.len() == two.len(),
            one.iter().zip(two).find_map(|(one, two)| differ(one, two)),
        ),
        (Cell::Pairs(one), Cell::Pairs(two)) => nested(
            one.len() == two.len(),
            one.iter()
                .zip(two)
                .find_map(|((lk, lv), (rk, rv))| differ(lk, rk).or_else(|| differ(lv, rv))),
        ),
        _ if kind(left) == 2 && kind(right) == 2 => numbers(left, right),
        _ if kind(left) != kind(right) => Some(format!("kind {} vs {}", name(left), name(right))),
        _ => (order(left, right) != Ordering::Equal).then(|| name(left).to_string()),
    }
}
