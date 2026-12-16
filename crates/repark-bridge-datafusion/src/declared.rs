use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef};
use datafusion::arrow::compute::{CastOptions, cast_with_options};
use datafusion::arrow::datatypes::{DataType as ArrowType, FieldRef, Fields, TimeUnit};
use datafusion::common::config::ConfigOptions;
use datafusion::common::{Result, ScalarValue, exec_err};
use datafusion::logical_expr::interval_arithmetic::Interval;
use datafusion::logical_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion::logical_expr::sort_properties::{ExprProperties, SortProperties};
use datafusion::logical_expr::{
    ColumnarValue, Documentation, Expr, ExpressionPlacement, ReturnFieldArgs, ScalarFunctionArgs,
    ScalarUDF, ScalarUDFImpl, Signature, StructFieldMapping,
};
use repark_function_api::{Origin, Output};
use repark_plan_logical::{Call, Expr as Bound};

use crate::casts;
use crate::types;

pub(crate) const DECLARED: [&str; 3] = ["named_struct", "array", "map"];

pub(crate) fn constructs(call: &Call) -> bool {
    let id = call.signature.id();
    id.origin() == Origin::Builtin && DECLARED.contains(&id.name())
}

pub(crate) fn declared(call: &Call, udf: Arc<ScalarUDF>) -> Arc<ScalarUDF> {
    let flag = casts::declares(call.signature.id());
    if !flag && !constructs(call) {
        return udf;
    }
    let Output::Value {
        data_type,
        nullable,
    } = call.signature.output()
    else {
        return udf;
    };
    let Some(bound) = types::arrow(data_type).filter(|bound| !nanos(bound)) else {
        return udf;
    };
    if flag && call.arguments.iter().any(holds_nanos) {
        return udf;
    }
    Arc::new(ScalarUDF::new_from_impl(Declared {
        inner: udf,
        bound,
        nullable: flag.then_some(*nullable),
        held: false,
    }))
}

fn holds_nanos(argument: &Bound) -> bool {
    types::arrow(&argument.data_type()).is_none_or(|data_type| nanos(&data_type))
}

pub(crate) fn listed(call: &Call, list: &Arc<ScalarUDF>) -> (Arc<ScalarUDF>, Arc<ScalarUDF>) {
    let plain = || (Arc::clone(list), Arc::clone(list));
    if !constructs(call) {
        return plain();
    }
    let Output::Value { data_type, .. } = call.signature.output() else {
        return plain();
    };
    let Some(ArrowType::Map(entries, _)) = types::arrow(data_type).filter(|bound| !nanos(bound))
    else {
        return plain();
    };
    let ArrowType::Struct(pair) = entries.data_type() else {
        return plain();
    };
    let [key, value] = &pair.iter().cloned().collect::<Vec<FieldRef>>()[..] else {
        return plain();
    };
    let side = |field: &FieldRef| {
        Arc::new(ScalarUDF::new_from_impl(Declared {
            inner: Arc::clone(list),
            bound: ArrowType::List(Arc::clone(field)),
            nullable: None,
            held: false,
        }))
    };
    (side(key), side(value))
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct Declared {
    inner: Arc<ScalarUDF>,
    bound: ArrowType,
    nullable: Option<bool>,
    held: bool,
}

impl Declared {
    fn holding(&self, held: bool) -> Declared {
        Declared {
            inner: Arc::clone(&self.inner),
            bound: self.bound.clone(),
            nullable: self.nullable,
            held,
        }
    }

    fn field(&self, today: FieldRef) -> FieldRef {
        let Some(data_type) = flagged(today.data_type(), &self.bound) else {
            return today;
        };
        let nullable = self.nullable.unwrap_or(today.is_nullable());
        if &data_type == today.data_type() && nullable == today.is_nullable() {
            return today;
        }
        Arc::new(
            today
                .as_ref()
                .clone()
                .with_data_type(data_type)
                .with_nullable(nullable),
        )
    }

    fn aligned(&self, mut args: ScalarFunctionArgs) -> Result<ScalarFunctionArgs> {
        let ArrowType::List(item) = &self.bound else {
            return Ok(args);
        };
        for (value, field) in args.args.iter_mut().zip(args.arg_fields.iter_mut()) {
            let Some(target) = flagged(&value.data_type(), item.data_type()) else {
                continue;
            };
            if target == value.data_type() {
                continue;
            }
            *value = match value {
                ColumnarValue::Array(array) => ColumnarValue::Array(retype(array, &target)?),
                ColumnarValue::Scalar(scalar) => ColumnarValue::Scalar(
                    ScalarValue::try_from_array(&retype(&scalar.to_array()?, &target)?, 0)?,
                ),
            };
            *field = Arc::new(field.as_ref().clone().with_data_type(target));
        }
        Ok(args)
    }

    fn retyped(&self, array: ArrayRef) -> Result<ArrayRef> {
        if !composite(&self.bound) {
            return Ok(array);
        }
        let Some(target) = flagged(array.data_type(), &self.bound) else {
            return Ok(array);
        };
        retype(&array, &target)
    }
}

fn retype(array: &ArrayRef, target: &ArrowType) -> Result<ArrayRef> {
    let array = if target == array.data_type() {
        Arc::clone(array)
    } else {
        let options = CastOptions {
            safe: false,
            ..CastOptions::default()
        };
        cast_with_options(array, target, &options)?
    };
    array.to_data().validate_full()?;
    Ok(array)
}

pub(crate) fn flagged(found: &ArrowType, bound: &ArrowType) -> Option<ArrowType> {
    if let (ArrowType::List(item), ArrowType::List(expected)) = (found, bound) {
        return Some(ArrowType::List(nested(item, expected)?));
    }
    if let (ArrowType::Map(entries, sorted), ArrowType::Map(expected, _)) = (found, bound) {
        return Some(ArrowType::Map(nested(entries, expected)?, *sorted));
    }
    if let (ArrowType::Struct(fields), ArrowType::Struct(expected)) = (found, bound) {
        if fields.len() != expected.len() {
            return None;
        }
        return fields
            .iter()
            .zip(expected.iter())
            .map(|(field, expected)| {
                if field.name() == expected.name() {
                    nested(field, expected)
                } else {
                    None
                }
            })
            .collect::<Option<Fields>>()
            .map(ArrowType::Struct);
    }
    if composite(found) || composite(bound) {
        return None;
    }
    let found_type = types::logical(found)?;
    let bound_type = types::logical(bound)?;
    (types::plain(&found_type) == types::plain(&bound_type)).then(|| found.clone())
}

fn nested(found: &FieldRef, bound: &FieldRef) -> Option<FieldRef> {
    let data_type = flagged(found.data_type(), bound.data_type())?;
    Some(Arc::new(
        found
            .as_ref()
            .clone()
            .with_data_type(data_type)
            .with_nullable(bound.is_nullable()),
    ))
}

pub(crate) fn nanos(data_type: &ArrowType) -> bool {
    let mut pending = vec![data_type];
    while let Some(current) = pending.pop() {
        if matches!(current, ArrowType::Timestamp(TimeUnit::Nanosecond, _)) {
            return true;
        }
        if let ArrowType::List(item)
        | ArrowType::LargeList(item)
        | ArrowType::ListView(item)
        | ArrowType::LargeListView(item)
        | ArrowType::FixedSizeList(item, _)
        | ArrowType::Map(item, _) = current
        {
            pending.push(item.data_type());
        } else if let ArrowType::Struct(fields) = current {
            pending.extend(fields.iter().map(|field| field.data_type()));
        } else if let ArrowType::Union(fields, _) = current {
            pending.extend(fields.iter().map(|(_, field)| field.data_type()));
        } else if let ArrowType::Dictionary(_, values) = current {
            pending.push(values);
        } else if let ArrowType::RunEndEncoded(_, values) = current {
            pending.push(values.data_type());
        }
    }
    false
}

pub(crate) fn composite(data_type: &ArrowType) -> bool {
    matches!(
        data_type,
        ArrowType::List(_)
            | ArrowType::LargeList(_)
            | ArrowType::FixedSizeList(..)
            | ArrowType::ListView(_)
            | ArrowType::LargeListView(_)
            | ArrowType::Map(..)
            | ArrowType::Struct(_)
            | ArrowType::Union(..)
            | ArrowType::Dictionary(..)
            | ArrowType::RunEndEncoded(..)
    )
}

impl ScalarUDFImpl for Declared {
    fn name(&self) -> &str {
        self.inner.inner().name()
    }

    fn aliases(&self) -> &[String] {
        self.inner.inner().aliases()
    }

    fn schema_name(&self, args: &[Expr]) -> Result<String> {
        self.inner.inner().schema_name(args)
    }

    fn signature(&self) -> &Signature {
        self.inner.inner().signature()
    }

    fn return_type(&self, arg_types: &[ArrowType]) -> Result<ArrowType> {
        let today = self.inner.inner().return_type(arg_types)?;
        Ok(match flagged(&today, &self.bound) {
            Some(data_type) => data_type,
            None => today,
        })
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let field = self.field(self.inner.inner().return_field_from_args(args)?);
        if self.held && !field.is_nullable() {
            return Ok(Arc::new(field.as_ref().clone().with_nullable(true)));
        }
        Ok(field)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let required = !args.return_field.is_nullable();
        let args = self.aligned(args)?;
        let scalars: Vec<Option<&ScalarValue>> = args
            .args
            .iter()
            .map(|argument| match argument {
                ColumnarValue::Scalar(value) => Some(value),
                ColumnarValue::Array(_) => None,
            })
            .collect();
        let today = self.inner.inner().return_field_from_args(ReturnFieldArgs {
            arg_fields: &args.arg_fields,
            scalar_arguments: &scalars,
        })?;
        let answer = self.inner.inner().invoke_with_args(ScalarFunctionArgs {
            return_field: today,
            ..args
        })?;
        let answer = match answer {
            ColumnarValue::Array(array) => ColumnarValue::Array(self.retyped(array)?),
            ColumnarValue::Scalar(value) => ColumnarValue::Scalar(ScalarValue::try_from_array(
                &self.retyped(value.to_array()?)?,
                0,
            )?),
        };
        let missing = match &answer {
            ColumnarValue::Array(array) => array.logical_null_count() > 0,
            ColumnarValue::Scalar(value) => value.is_null(),
        };
        if required && missing {
            return exec_err!(
                "{} returned NULL where the bound plan declares its result not null",
                self.name()
            );
        }
        Ok(answer)
    }

    fn with_updated_config(&self, config: &ConfigOptions) -> Option<ScalarUDF> {
        let inner = self.inner.inner().with_updated_config(config)?;
        Some(ScalarUDF::new_from_impl(Declared {
            inner: Arc::new(inner),
            bound: self.bound.clone(),
            nullable: self.nullable,
            held: self.held,
        }))
    }

    fn simplify(&self, args: Vec<Expr>, info: &SimplifyContext) -> Result<ExprSimplifyResult> {
        self.inner.inner().simplify(args, info)
    }

    fn short_circuits(&self) -> bool {
        self.inner.inner().short_circuits()
    }

    fn evaluate_bounds(&self, input: &[&Interval]) -> Result<Interval> {
        self.inner.inner().evaluate_bounds(input)
    }

    fn propagate_constraints(
        &self,
        interval: &Interval,
        inputs: &[&Interval],
    ) -> Result<Option<Vec<Interval>>> {
        self.inner.inner().propagate_constraints(interval, inputs)
    }

    fn struct_field_mapping(
        &self,
        literal_args: &[Option<ScalarValue>],
    ) -> Option<StructFieldMapping> {
        self.inner.inner().struct_field_mapping(literal_args)
    }

    fn output_ordering(&self, inputs: &[ExprProperties]) -> Result<SortProperties> {
        self.inner.inner().output_ordering(inputs)
    }

    fn preserves_lex_ordering(&self, inputs: &[ExprProperties]) -> Result<bool> {
        self.inner.inner().preserves_lex_ordering(inputs)
    }

    fn coerce_types(&self, arg_types: &[ArrowType]) -> Result<Vec<ArrowType>> {
        self.inner.inner().coerce_types(arg_types)
    }

    fn documentation(&self) -> Option<&Documentation> {
        self.inner.inner().documentation()
    }

    fn placement(&self, args: &[ExpressionPlacement]) -> ExpressionPlacement {
        self.inner.inner().placement(args)
    }
}

mod hold;

pub(crate) use hold::hold;

#[cfg(test)]
mod flag_tests;
#[cfg(test)]
mod hold_tests;
#[cfg(test)]
mod tests;
