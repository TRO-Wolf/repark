use repark_analyzer::{Collating, CollationOrigin, Operand, Strength};
use repark_error::stack::{Depth, descend};
use repark_error::{Condition, Error};
use repark_function_api::{Origin, quoted_type};
use repark_types::{Collation, DataType};

use crate::common::Merge;

pub struct CollatingRow {
    pub function: &'static str,
    pub cells: &'static [&'static str],
}

pub const COLLATING: &[CollatingRow] = &[
    CollatingRow {
        function: "=",
        cells: &[
            "coll.eq_explicit:1,2",
            "coll.eq_both_explicit:1,2",
            "coll.x_eq:0",
        ],
    },
    CollatingRow {
        function: "<=>",
        cells: &["op.eqnullsafe:15,16", "coll.x_nseq:0"],
    },
    CollatingRow {
        function: "<",
        cells: &["op.lt:15,16", "coll.x_lt:0"],
    },
    CollatingRow {
        function: "<=",
        cells: &["tri.between:7,0,8", "coll.x_le:0"],
    },
    CollatingRow {
        function: ">",
        cells: &["op.gt:15,16", "coll.x_gt:0"],
    },
    CollatingRow {
        function: ">=",
        cells: &["tri.between:7,8,7", "coll.x_ge:0"],
    },
    CollatingRow {
        function: "in",
        cells: &["coll.in_explicit:1,0", "coll.x_in:0"],
    },
    CollatingRow {
        function: "concat",
        cells: &["coll.concat_explicit:0,3", "coll.x_concat:0"],
    },
];

fn collations(data_type: &DataType, found: &mut Vec<Collation>) {
    let mut pending = vec![data_type];
    while let Some(current) = pending.pop() {
        match current {
            DataType::String(collation) => {
                if !found.contains(collation) {
                    found.push(*collation);
                }
            }
            DataType::Array { element, .. } => pending.push(element),
            DataType::Map { .. }
            | DataType::Struct(_)
            | DataType::Null
            | DataType::Boolean
            | DataType::Byte
            | DataType::Short
            | DataType::Integer
            | DataType::Long
            | DataType::Float
            | DataType::Double
            | DataType::Decimal(_)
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
}

fn merges(left: &DataType, right: &DataType) -> bool {
    let mut pending = vec![(left, right)];
    while let Some(pair) = pending.pop() {
        match pair {
            (DataType::String(_), DataType::String(_)) => {}
            (DataType::Array { element: a, .. }, DataType::Array { element: b, .. }) => {
                pending.push((a, b));
            }
            (
                DataType::Map {
                    key: ka, value: va, ..
                },
                DataType::Map {
                    key: kb, value: vb, ..
                },
            ) => {
                pending.push((ka, kb));
                pending.push((va, vb));
            }
            (DataType::Array { element, .. }, other) | (other, DataType::Array { element, .. }) => {
                pending.push((element, other));
            }
            (DataType::Struct(a), DataType::Struct(b)) => {
                if a.len() != b.len() {
                    return false;
                }
                pending.extend(
                    a.iter()
                        .zip(b)
                        .map(|(fa, fb)| (fa.data_type(), fb.data_type())),
                );
            }
            (a, b) => {
                if a != b {
                    return false;
                }
            }
        }
    }
    true
}

fn alike(left: &DataType, right: &DataType, merge: Merge) -> bool {
    let mut pending = vec![(left, right)];
    while let Some(pair) = pending.pop() {
        match pair {
            (DataType::String(_), DataType::String(_)) => {}
            (DataType::Array { element: a, .. }, DataType::Array { element: b, .. }) => {
                pending.push((a, b));
            }
            (
                DataType::Map {
                    key: ka, value: va, ..
                },
                DataType::Map {
                    key: kb, value: vb, ..
                },
            ) => {
                pending.push((ka, kb));
                pending.push((va, vb));
            }
            (DataType::Struct(a), DataType::Struct(b)) => {
                if a.len() != b.len()
                    || a.iter()
                        .zip(b)
                        .any(|(fa, fb)| !merge.same_name(fa.name(), fb.name()))
                {
                    return false;
                }
                pending.extend(
                    a.iter()
                        .zip(b)
                        .map(|(fa, fb)| (fa.data_type(), fb.data_type())),
                );
            }
            (a, b) => {
                if a != b {
                    return false;
                }
            }
        }
    }
    true
}

fn holders(types: &[DataType]) -> Vec<&DataType> {
    types.iter().filter(|found| holds_string(found)).collect()
}

fn all_merge(holders: &[&DataType]) -> bool {
    holders
        .split_first()
        .is_none_or(|(first, rest)| rest.iter().all(|other| merges(first, other)))
}

#[must_use]
pub fn indeterminate(values: &[DataType], merge: Merge) -> Option<bool> {
    let (first, rest) = values.split_first()?;
    let met = values.iter().all(holds_string) && conflicts(values);
    met.then(|| rest.iter().all(|other| alike(first, other, merge)))
}

const SENTINEL: &str = "UNICODE_CI_AI_RTRIM";

fn string_leaves(data_type: &DataType) -> usize {
    let mut pending = vec![data_type];
    let mut found = 0;
    while let Some(current) = pending.pop() {
        match current {
            DataType::String(_) => found += 1,
            DataType::Array { element, .. } => pending.push(element),
            DataType::Map { key, value, .. } => {
                pending.push(key);
                pending.push(value);
            }
            DataType::Struct(fields) => {
                pending.extend(fields.iter().map(repark_types::Field::data_type));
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
    found
}

fn recollated_at(data_type: &DataType, collation: Collation, depth: Depth) -> DataType {
    let inner = |found: &DataType| descend(depth, |next| recollated_at(found, collation, next));
    match data_type {
        DataType::String(_) => DataType::String(collation),
        DataType::Array {
            element,
            contains_null,
        } => DataType::array(inner(element), *contains_null),
        DataType::Map {
            key,
            value,
            value_contains_null,
        } => DataType::map(inner(key), inner(value), *value_contains_null),
        DataType::Struct(fields) => DataType::Struct(
            fields
                .iter()
                .map(|field| {
                    repark_types::Field::new(
                        field.name(),
                        inner(field.data_type()),
                        field.nullable(),
                    )
                    .with_metadata_of(field)
                })
                .collect(),
        ),
        DataType::Null
        | DataType::Boolean
        | DataType::Byte
        | DataType::Short
        | DataType::Integer
        | DataType::Long
        | DataType::Float
        | DataType::Double
        | DataType::Decimal(_)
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
        | DataType::Geography(_) => data_type.clone(),
    }
}

#[must_use]
pub fn indeterminate_sql(data_type: &DataType) -> String {
    let Ok(sentinel) = Collation::from_name(SENTINEL) else {
        return data_type.sql();
    };
    let printed = recollated_at(data_type, sentinel, Depth::START).sql();
    let marker = DataType::String(sentinel).sql();
    if printed.matches(marker.as_str()).count() == string_leaves(data_type) {
        printed.replace(marker.as_str(), "STRING COLLATE NULL")
    } else {
        data_type.sql()
    }
}

#[must_use]
pub fn conflicts(types: &[DataType]) -> bool {
    if !all_merge(&holders(types)) {
        return false;
    }
    let mut seen: Vec<Collation> = Vec::new();
    let mut sides = 0;
    for data_type in types {
        let mut found = Vec::new();
        collations(data_type, &mut found);
        if !found.is_empty() {
            sides += 1;
        }
        for collation in found {
            if !seen.contains(&collation) {
                seen.push(collation);
            }
        }
    }
    sides > 1 && seen.len() > 1
}

#[must_use]
pub fn conflict(left: &DataType, right: &DataType) -> bool {
    let mut on_left = Vec::new();
    collations(left, &mut on_left);
    let mut on_right = Vec::new();
    collations(right, &mut on_right);
    !on_left.is_empty()
        && !on_right.is_empty()
        && on_right.iter().any(|found| !on_left.contains(found))
}

fn error(condition: Condition, parameters: &[(&str, String)]) -> Error {
    Error::new(
        condition,
        parameters
            .iter()
            .map(|(name, value)| (*name, value.clone())),
    )
    .unwrap_or_else(Error::from)
}

fn collation_of(data_type: &DataType) -> Option<Collation> {
    let mut current = data_type;
    loop {
        match current {
            DataType::String(collation) => return Some(*collation),
            DataType::Array { element, .. } => current = element,
            DataType::Null
            | DataType::Boolean
            | DataType::Byte
            | DataType::Short
            | DataType::Integer
            | DataType::Long
            | DataType::Float
            | DataType::Double
            | DataType::Decimal(_)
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
            | DataType::Map { .. }
            | DataType::Struct(_)
            | DataType::Variant
            | DataType::Geometry(_)
            | DataType::Geography(_) => return None,
        }
    }
}

fn with_collation(data_type: &DataType, collation: Collation) -> DataType {
    let mut nulls = Vec::new();
    let mut current = data_type;
    while let DataType::Array {
        element,
        contains_null,
    } = current
    {
        nulls.push(*contains_null);
        current = element;
    }
    let mut built = if matches!(current, DataType::String(_)) {
        DataType::String(collation)
    } else {
        current.clone()
    };
    for contains_null in nulls.into_iter().rev() {
        built = DataType::array(built, contains_null);
    }
    built
}

fn holds_string(data_type: &DataType) -> bool {
    let mut pending = vec![data_type];
    while let Some(current) = pending.pop() {
        match current {
            DataType::String(_) => return true,
            DataType::Array { element, .. } => pending.push(element),
            DataType::Map { key, value, .. } => {
                pending.push(key);
                pending.push(value);
            }
            DataType::Struct(fields) => {
                pending.extend(fields.iter().map(repark_types::Field::data_type));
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
    false
}

fn applies(site: Collating<'_>) -> bool {
    match site {
        Collating::Case => true,
        Collating::Call(function) => {
            matches!(function.origin(), Origin::Builtin)
                && COLLATING.iter().any(|row| row.function == function.name())
        }
    }
}

fn has_non_utf8_binary(data_type: &DataType) -> bool {
    let mut pending = vec![data_type];
    while let Some(current) = pending.pop() {
        match current {
            DataType::String(collation) if *collation != Collation::utf8_binary() => return true,
            DataType::Array { element, .. } => pending.push(element),
            DataType::Map { key, value, .. } => {
                pending.push(key);
                pending.push(value);
            }
            DataType::Struct(fields) => {
                pending.extend(fields.iter().map(repark_types::Field::data_type));
            }
            DataType::String(_)
            | DataType::Null
            | DataType::Boolean
            | DataType::Byte
            | DataType::Short
            | DataType::Integer
            | DataType::Long
            | DataType::Float
            | DataType::Double
            | DataType::Decimal(_)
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
    false
}

pub fn collated_with_origins(
    site: Collating<'_>,
    strengths: &[Strength],
    origins: &[Option<CollationOrigin>],
    types: &[DataType],
) -> Result<Vec<Option<DataType>>, Error> {
    let none = vec![None; types.len()];
    if !applies(site) {
        return Ok(none);
    }
    if matches!(site, Collating::Case) && types.iter().any(|found| !holds_string(found)) {
        return Ok(none);
    }
    if !types.iter().any(has_non_utf8_binary) {
        return Ok(none);
    }
    let mut winner: Option<CollationOrigin> = None;
    for (at, data_type) in types.iter().enumerate() {
        let Some(collation) = collation_of(data_type) else {
            continue;
        };
        let origin = origins.get(at).copied().flatten().unwrap_or_else(|| {
            match strengths.get(at).copied().unwrap_or(Strength::Default) {
                Strength::Default => CollationOrigin::Default(collation),
                Strength::Implicit => CollationOrigin::Implicit(collation),
                Strength::Explicit => CollationOrigin::Explicit(collation),
            }
        });
        winner = Some(match winner {
            Some(prev) => prev.merge(origin),
            None => origin,
        });
    }
    let target = match winner {
        None => return Ok(none),
        Some(CollationOrigin::Conflict(left, right)) => {
            let listed = format!(
                "{}, {}",
                quoted_type(&DataType::String(left).sql()),
                quoted_type(&DataType::String(right).sql())
            );
            return Err(error(
                Condition::CollationMismatchExplicit,
                &[("explicitTypes", listed)],
            ));
        }
        Some(CollationOrigin::Indeterminate) => {
            if conflicts(types) {
                return Ok(none);
            }
            return Err(error(
                Condition::ReparkNotSupportedYet,
                &[
                    (
                        "construct",
                        "a string of indeterminate collation".to_string(),
                    ),
                    ("unit", "FWG1".to_string()),
                ],
            ));
        }
        Some(
            CollationOrigin::Explicit(collation)
            | CollationOrigin::Implicit(collation)
            | CollationOrigin::Default(collation),
        ) => collation,
    };
    Ok(types
        .iter()
        .map(|data_type| match collation_of(data_type) {
            Some(found) if found != target => Some(with_collation(data_type, target)),
            Some(_) | None => None,
        })
        .collect())
}

pub fn collated(
    site: Collating<'_>,
    strengths: &[Strength],
    types: &[DataType],
) -> Result<Vec<Option<DataType>>, Error> {
    let none = vec![None; types.len()];
    if !applies(site) {
        return Ok(none);
    }
    if matches!(site, Collating::Case) && types.iter().any(|found| !holds_string(found)) {
        return Ok(none);
    }
    let found: Vec<Option<(Strength, Collation)>> = types
        .iter()
        .enumerate()
        .map(|(at, data_type)| {
            collation_of(data_type).map(|collation| {
                let strength = strengths.get(at).copied().unwrap_or(Strength::Default);
                (strength, collation)
            })
        })
        .collect();
    let distinct = |wanted: Strength| {
        let mut seen: Vec<Collation> = Vec::new();
        for (strength, collation) in found.iter().flatten() {
            if *strength == wanted && !seen.contains(collation) {
                seen.push(*collation);
            }
        }
        seen
    };
    let explicit = distinct(Strength::Explicit);
    if explicit.len() > 1 {
        let listed: Vec<String> = explicit
            .iter()
            .map(|collation| quoted_type(&DataType::String(*collation).sql()))
            .collect();
        return Err(error(
            Condition::CollationMismatchExplicit,
            &[("explicitTypes", listed.join(", "))],
        ));
    }
    let target = match (explicit.as_slice(), distinct(Strength::Implicit).as_slice()) {
        ([only], _) | ([], [only]) => *only,
        ([], [] | [_, _, ..]) | ([_, _, ..], _) => return Ok(none),
    };
    Ok(types
        .iter()
        .zip(&found)
        .map(|(data_type, collation)| match collation {
            Some((_, found)) if *found != target => Some(with_collation(data_type, target)),
            Some(_) | None => None,
        })
        .collect())
}

pub fn collate(input: &Operand<'_>, name: &str) -> Result<DataType, Error> {
    let collation = Collation::from_name(name)?;
    if matches!(input.data_type, DataType::String(_)) {
        return Ok(DataType::String(collation));
    }
    if matches!(input.data_type, DataType::Null) {
        return Err(error(
            Condition::ReparkNotSupportedYet,
            &[
                ("construct", "COLLATE over NULL".to_string()),
                ("unit", "A2".to_string()),
            ],
        ));
    }
    Err(error(
        Condition::DatatypeMismatchUnexpectedInputType,
        &[
            ("paramIndex", "first".to_string()),
            ("requiredType", "\"STRING\"".to_string()),
            ("inputSql", format!("\"{}\"", input.sql)),
            ("inputType", quoted_type(&input.data_type.sql())),
            ("sqlExpr", format!("\"collate({}, {name})\"", input.sql)),
        ],
    ))
}
