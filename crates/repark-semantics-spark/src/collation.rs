use repark_analyzer::{Collating, Operand, Strength};
use repark_error::{Condition, Error};
use repark_function_api::{Origin, quoted_type};
use repark_types::{Collation, DataType};

pub struct CollatingRow {
    pub function: &'static str,
    pub cells: &'static [&'static str],
}

pub const COLLATING: &[CollatingRow] = &[
    CollatingRow {
        function: "=",
        cells: &["coll.eq_explicit:1,2", "coll.eq_both_explicit:1,2"],
    },
    CollatingRow {
        function: "<=>",
        cells: &["op.eqnullsafe:15,16"],
    },
    CollatingRow {
        function: "<",
        cells: &["op.lt:15,16"],
    },
    CollatingRow {
        function: "<=",
        cells: &["tri.between:7,0,8"],
    },
    CollatingRow {
        function: ">",
        cells: &["op.gt:15,16"],
    },
    CollatingRow {
        function: ">=",
        cells: &["tri.between:7,8,7"],
    },
    CollatingRow {
        function: "in",
        cells: &["coll.in_explicit:1,0"],
    },
    CollatingRow {
        function: "concat",
        cells: &["coll.concat_explicit:0,3"],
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

#[must_use]
pub fn conflicts(types: &[DataType]) -> bool {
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
    if let DataType::String(collation) = data_type {
        return Some(*collation);
    }
    if let DataType::Array { element, .. } = data_type {
        return collation_of(element);
    }
    None
}

fn with_collation(data_type: &DataType, collation: Collation) -> DataType {
    if let DataType::Array {
        element,
        contains_null,
    } = data_type
    {
        return DataType::array(with_collation(element, collation), *contains_null);
    }
    if matches!(data_type, DataType::String(_)) {
        return DataType::String(collation);
    }
    data_type.clone()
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

pub fn collated(
    site: Collating<'_>,
    strengths: &[Strength],
    types: &[DataType],
) -> Result<Vec<Option<DataType>>, Error> {
    let none = vec![None; types.len()];
    if !applies(site) {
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
            (
                "sqlExpr",
                format!("\"collate({}, {})\"", input.sql, collation.name()),
            ),
        ],
    ))
}
