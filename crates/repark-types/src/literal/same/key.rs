use std::collections::HashSet;
use std::fmt::Write as _;

use repark_error::{Condition, Error};

use super::super::{MapValue, Scalar, jdk_float, text};
use crate::collate::Collation;
use crate::failure::{refuse, text_too_long};
use crate::logical::DataType;

pub(in crate::literal) struct SortedKeys {
    pub(in crate::literal) keys: Vec<(Vec<u8>, usize)>,
    pub(in crate::literal) open: Option<Collation>,
}

fn put_len(out: &mut Vec<u8>, len: usize) {
    out.extend_from_slice(&u64::try_from(len).unwrap_or(u64::MAX).to_le_bytes());
}

fn put_text(out: &mut Vec<u8>, text: &str) {
    put_len(out, text.len());
    out.extend_from_slice(text.as_bytes());
}

fn string_key(out: &mut Vec<u8>, text: &str, collation: Collation) -> Option<Collation> {
    let trimmed = if collation.rtrim() {
        text.trim_end_matches(' ')
    } else {
        text
    };
    if collation.is_lcase() {
        put_text(out, &crate::fold::lowercase_key(trimmed));
        return None;
    }
    put_text(out, trimmed);
    (!collation.is_binary_base()).then_some(collation)
}

fn encode(value: &Scalar, exact_floats: bool) -> (Vec<u8>, Option<Collation>) {
    let mut out = Vec::new();
    let mut open = None;
    let mut pending = vec![value];
    while let Some(node) = pending.pop() {
        let (tag, number): (u8, i128) = match node {
            Scalar::Null(_) => (0, 0),
            Scalar::Boolean(v) => (1, i128::from(*v)),
            Scalar::Byte(v) => (2, i128::from(*v)),
            Scalar::Short(v) => (2, i128::from(*v)),
            Scalar::Integer(v) | Scalar::Date(v) => (2, i128::from(*v)),
            Scalar::Long(v) | Scalar::Timestamp(v) | Scalar::TimestampNtz(v) => (2, i128::from(*v)),
            Scalar::Float(v) if exact_floats => (3, i128::from(v.to_bits())),
            Scalar::Double(v) if exact_floats => (3, i128::from(v.to_bits())),
            Scalar::Float(v) => (3, i128::from(super::f32_key(*v))),
            Scalar::Double(v) => (3, i128::from(super::f64_key(*v))),
            Scalar::Decimal(v) => (4, v.unscaled),
            Scalar::Time(v) => (5, i128::from(v.nanos)),
            Scalar::YearMonthInterval(v) => (6, i128::from(v.months)),
            Scalar::DayTimeInterval(v) => (7, i128::from(v.micros)),
            Scalar::CalendarInterval(v) => {
                out.push(8);
                out.extend_from_slice(&v.months.to_le_bytes());
                out.extend_from_slice(&v.days.to_le_bytes());
                out.extend_from_slice(&v.micros.to_le_bytes());
                continue;
            }
            Scalar::String(v, collation) => {
                out.push(9);
                if let Some(found) = string_key(&mut out, v, *collation) {
                    open.get_or_insert(found);
                }
                continue;
            }
            Scalar::Char(v) => {
                out.push(10);
                put_text(&mut out, v.content());
                continue;
            }
            Scalar::Binary(v) => {
                out.push(11);
                put_len(&mut out, v.len());
                out.extend_from_slice(v);
                continue;
            }
            Scalar::Array(v) => {
                out.push(12);
                put_len(&mut out, v.elements.len());
                pending.extend(v.elements.iter().rev());
                continue;
            }
            Scalar::Struct(v) => {
                out.push(13);
                put_len(&mut out, v.values.len());
                pending.extend(v.values.iter().rev());
                continue;
            }
            Scalar::Map(v) => {
                out.push(14);
                put_len(&mut out, v.entries.len());
                for (key, item) in v.entries.iter().rev() {
                    pending.push(item);
                    pending.push(key);
                }
                continue;
            }
        };
        out.push(tag);
        out.extend_from_slice(&number.to_le_bytes());
    }
    (out, open)
}

pub(in crate::literal) fn exact_key(value: &Scalar) -> Vec<u8> {
    encode(value, true).0
}

pub(in crate::literal) fn sorted_keys(map: &MapValue) -> SortedKeys {
    let mut open = None;
    let mut keys: Vec<(Vec<u8>, usize)> = map
        .entries
        .iter()
        .enumerate()
        .map(|(index, (key, _))| {
            let (bytes, found) = encode(key, false);
            if let Some(found) = found {
                open.get_or_insert(found);
            }
            (bytes, index)
        })
        .collect();
    keys.sort_unstable();
    SortedKeys { keys, open }
}

enum Piece<'a> {
    Text(&'static str),
    Value(&'a Scalar),
}

fn calendar_text(months: i32, days: i32, micros: i64) -> String {
    if months == 0 && days == 0 && micros == 0 {
        return "0 seconds".to_string();
    }
    let mut out = String::new();
    let mut unit = |value: i64, name: &str| {
        if value != 0 {
            let _ = write!(out, "{value} {name} ");
        }
    };
    unit(i64::from(months / 12), "years");
    unit(i64::from(months % 12), "months");
    unit(i64::from(days), "days");
    unit(micros / 3_600_000_000, "hours");
    let rest = micros % 3_600_000_000;
    unit(rest / 60_000_000, "minutes");
    let seconds = rest % 60_000_000;
    if seconds != 0 {
        let plain = text::decimal_text(i128::from(seconds), 6);
        let trimmed = if plain.contains('.') {
            plain.trim_end_matches('0').trim_end_matches('.')
        } else {
            plain.as_str()
        };
        out.push_str(trimmed);
        out.push_str(" seconds ");
    }
    out.pop();
    out
}

pub(in crate::literal) fn key_text(value: &Scalar) -> Result<String, Error> {
    let mut out = String::new();
    let mut pending = vec![Piece::Value(value)];
    while let Some(piece) = pending.pop() {
        let node = match piece {
            Piece::Text(part) => {
                out.push_str(part);
                continue;
            }
            Piece::Value(node) => node,
        };
        let children: Vec<&Scalar> = match node {
            Scalar::Array(v) => v.elements.iter().collect(),
            Scalar::Struct(v) => v.values.iter().collect(),
            Scalar::Map(v) => v.entries.iter().flat_map(|(k, x)| [k, x]).collect(),
            Scalar::Null(_) => {
                out.push_str("null");
                continue;
            }
            Scalar::Boolean(v) => {
                out.push_str(&v.to_string());
                continue;
            }
            Scalar::Byte(v) => {
                out.push_str(&v.to_string());
                continue;
            }
            Scalar::Short(v) => {
                out.push_str(&v.to_string());
                continue;
            }
            Scalar::Integer(v) | Scalar::Date(v) => {
                out.push_str(&v.to_string());
                continue;
            }
            Scalar::Long(v) | Scalar::Timestamp(v) | Scalar::TimestampNtz(v) => {
                out.push_str(&v.to_string());
                continue;
            }
            Scalar::Float(v) => {
                out.push_str(&jdk_float::float_text(*v));
                continue;
            }
            Scalar::Double(v) => {
                out.push_str(&jdk_float::double_text(*v));
                continue;
            }
            Scalar::Decimal(v) => {
                out.push_str(&text::decimal_text(v.unscaled, v.data_type.scale()));
                continue;
            }
            Scalar::String(v, _) => {
                out.push_str(v);
                continue;
            }
            Scalar::Char(v) => {
                let bytes = out.len().saturating_add(v.padded_bytes());
                if bytes > repark_error::text::MAX_TEXT_BYTES {
                    return Err(text_too_long(&DataType::Char(v.length()).sql(), bytes));
                }
                out.push_str(&v.text()?);
                continue;
            }
            Scalar::Binary(v) => {
                let _ = write!(out, "[B@{}", v.len());
                continue;
            }
            Scalar::Time(v) => {
                out.push_str(&v.nanos.to_string());
                continue;
            }
            Scalar::CalendarInterval(v) => {
                out.push_str(&calendar_text(v.months, v.days, v.micros));
                continue;
            }
            Scalar::YearMonthInterval(v) => {
                out.push_str(&v.months.to_string());
                continue;
            }
            Scalar::DayTimeInterval(v) => {
                out.push_str(&v.micros.to_string());
                continue;
            }
        };
        pending.push(Piece::Text("]"));
        for (index, child) in children.into_iter().enumerate().rev() {
            pending.push(Piece::Value(child));
            if index > 0 {
                pending.push(Piece::Text(","));
            }
        }
        pending.push(Piece::Text("["));
    }
    Ok(out)
}

pub(in crate::literal) fn check_keys(entries: &[(Scalar, Scalar)]) -> Result<(), Error> {
    let mut seen: HashSet<Vec<u8>> = HashSet::with_capacity(entries.len());
    for (key, _) in entries {
        if key.is_null() {
            return Err(refuse(Condition::NullMapKey, &[]));
        }
        let (bytes, _) = encode(key, false);
        if !seen.insert(bytes) {
            return Err(refuse(
                Condition::DuplicatedMapKey,
                &[
                    ("key", key_text(key)?),
                    (
                        "mapKeyDedupPolicy",
                        "\"spark.sql.mapKeyDedupPolicy\"".to_string(),
                    ),
                ],
            ));
        }
    }
    Ok(())
}
