use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType as ArrowType, Field as ArrowField};
use datafusion::common::DFSchema;
use datafusion::logical_expr::{AggregateUDF, Cast as CastTo, Expr as Built, ExprSchemable};
use repark_function_api::{FunctionId, Origin, Output, ResolvedSignature};
use repark_plan_logical::{Call, Expr};
use repark_types::DataType;

use crate::exprs::function_name;
use crate::translate::{Step, Stop};
use crate::types;

const LISTED: &str = "array";

pub(crate) const WIDENED: [(&str, DataType, DataType); 24] = [
    ("sum", DataType::Byte, DataType::Long),
    ("sum", DataType::Short, DataType::Long),
    ("sum", DataType::Integer, DataType::Long),
    ("sum", DataType::Float, DataType::Double),
    ("avg", DataType::Byte, DataType::Double),
    ("avg", DataType::Short, DataType::Double),
    ("avg", DataType::Integer, DataType::Double),
    ("avg", DataType::Long, DataType::Double),
    ("avg", DataType::Float, DataType::Double),
    ("regr_count", DataType::Byte, DataType::Double),
    ("regr_count", DataType::Short, DataType::Double),
    ("regr_count", DataType::Integer, DataType::Double),
    ("regr_count", DataType::Long, DataType::Double),
    ("regr_count", DataType::Float, DataType::Double),
    ("regr_avgx", DataType::Byte, DataType::Double),
    ("regr_avgx", DataType::Short, DataType::Double),
    ("regr_avgx", DataType::Integer, DataType::Double),
    ("regr_avgx", DataType::Long, DataType::Double),
    ("regr_avgx", DataType::Float, DataType::Double),
    ("regr_avgy", DataType::Byte, DataType::Double),
    ("regr_avgy", DataType::Short, DataType::Double),
    ("regr_avgy", DataType::Integer, DataType::Double),
    ("regr_avgy", DataType::Long, DataType::Double),
    ("regr_avgy", DataType::Float, DataType::Double),
];

pub(crate) const COMBINED: [(&str, bool); 11] = [
    ("coalesce", true),
    ("nvl", true),
    ("if", true),
    ("nullif", false),
    ("greatest", true),
    ("least", true),
    ("concat", true),
    ("array_union", true),
    ("array_intersect", false),
    ("array_except", false),
    ("map_concat", true),
];

pub(crate) const DECLARED: [&str; 10] = [
    "typeof",
    "timestamp_seconds",
    "timestamp_millis",
    "timestamp_micros",
    "to_timestamp",
    "to_timestamp_ltz",
    "to_timestamp_ntz",
    "to_date",
    "unix_timestamp",
    "to_unix_timestamp",
];

pub(crate) fn declares(id: &FunctionId) -> bool {
    id.origin() == Origin::Builtin && DECLARED.contains(&id.name())
}

pub(crate) fn combined(id: &FunctionId) -> Option<bool> {
    if id.origin() != Origin::Builtin {
        return None;
    }
    COMBINED
        .iter()
        .find(|(name, _)| *name == id.name())
        .map(|(_, merged)| *merged)
}

pub(crate) fn widened(id: &FunctionId, from: &DataType) -> Option<DataType> {
    if id.origin() != Origin::Builtin {
        return None;
    }
    WIDENED
        .iter()
        .find(|(name, seen, _)| *name == id.name() && seen == from)
        .map(|(_, _, to)| to.clone())
}

fn exact(from: &DataType, to: &DataType) -> bool {
    match from {
        DataType::Byte | DataType::Short | DataType::Integer => {
            [DataType::Long, DataType::Double].contains(to)
        }
        DataType::Float => *to == DataType::Double,
        DataType::Null
        | DataType::Boolean
        | DataType::Long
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
        | DataType::Array { .. }
        | DataType::Map { .. }
        | DataType::Struct(_)
        | DataType::Variant
        | DataType::Geometry(_)
        | DataType::Geography(_) => false,
    }
}

fn inexact(id: &FunctionId, from: &DataType) -> bool {
    widened(id, from).is_some_and(|to| !exact(from, &to))
}

pub(crate) fn widen(
    udaf: &AggregateUDF,
    signature: &ResolvedSignature,
    bound: &[Expr],
    distinct: bool,
    arguments: Vec<Built>,
) -> Step<Vec<Built>> {
    let id = signature.id();
    if distinct && bound.iter().any(|value| inexact(id, &value.data_type())) {
        return Ok(arguments);
    }
    let mut cast = false;
    let mut fed = Vec::with_capacity(arguments.len());
    let mut built = Vec::with_capacity(arguments.len());
    for (argument, value) in arguments.into_iter().zip(bound) {
        let from = value.data_type();
        if let Some(target) = widened(id, &from).as_ref().and_then(types::arrow) {
            cast = true;
            fed.push(Some(target.clone()));
            built.push(Built::Cast(CastTo::new(Box::new(argument), target)));
        } else {
            fed.push(types::arrow(&from));
            built.push(argument);
        }
    }
    if !cast {
        return Ok(built);
    }
    let refused = || Stop::not(format!("{} of a widened argument", function_name(id)));
    let Output::Value { data_type, .. } = signature.output() else {
        return Err(refused());
    };
    let fields = fed
        .into_iter()
        .map(|seen| seen.map(|data_type| Arc::new(ArrowField::new("", data_type, true))))
        .collect::<Option<Vec<_>>>()
        .ok_or_else(refused)?;
    let returned = udaf.return_field(&fields).map_err(|_| refused())?;
    if !types::same(returned.data_type(), data_type) {
        return Err(refused());
    }
    Ok(built)
}

pub(crate) fn elements(call: &Call, arguments: Vec<Built>) -> Step<Vec<Built>> {
    let id = call.signature.id();
    let Output::Value {
        data_type: DataType::Array { element, .. },
        ..
    } = call.signature.output()
    else {
        return Ok(arguments);
    };
    if id.origin() != Origin::Builtin || id.name() != LISTED || !types::of_lists(element) {
        return Ok(arguments);
    }
    let Some(target) = types::arrow(element) else {
        return Ok(arguments);
    };
    if !mixed(&arguments) {
        return Ok(arguments);
    }
    let mut built = Vec::with_capacity(arguments.len());
    for (argument, value) in arguments.into_iter().zip(&call.arguments) {
        let from = value.data_type();
        if from == DataType::Null {
            built.push(argument);
            continue;
        }
        if !types::represented(&from, element) {
            return Err(Stop::not(format!(
                "{} of an element of another type",
                function_name(id)
            )));
        }
        built.push(Built::Cast(CastTo::new(Box::new(argument), target.clone())));
    }
    Ok(built)
}

fn mixed(arguments: &[Built]) -> bool {
    let empty = DFSchema::empty();
    let mut found = Vec::with_capacity(arguments.len());
    for argument in arguments {
        let Ok(data_type) = argument.get_type(&empty) else {
            return false;
        };
        if data_type != ArrowType::Null {
            found.push(data_type);
        }
    }
    found.windows(2).any(|pair| pair[0] != pair[1])
}

#[cfg(test)]
mod tests;
