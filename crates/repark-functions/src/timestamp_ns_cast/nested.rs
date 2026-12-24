use std::fmt::Display;
use std::sync::{Arc, LazyLock};

use datafusion::arrow::array::{
    Array, ArrayRef, ArrowPrimitiveType, AsArray, FixedSizeListArray, GenericListArray, MapArray,
    OffsetSizeTrait, PrimitiveArray, PrimitiveBuilder, StructArray,
};
use datafusion::arrow::compute::{CastOptions, cast_with_options};
use datafusion::arrow::datatypes::{
    ArrowNativeType, DataType, Date32Type, Date64Type, Field, FieldRef, Fields, TimeUnit,
    TimestampMicrosecondType, TimestampMillisecondType, TimestampSecondType,
};
use datafusion::common::tree_node::Transformed;
use datafusion::common::{DFSchema, DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::{
    ColumnarValue, Expr, ExprSchemable, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF,
    ScalarUDFImpl, Signature, Volatility, lit,
};
use repark_common::udf_names::{NESTED_TIMESTAMP_NS_CAST_NAME, NESTED_TIMESTAMP_NS_TRY_CAST_NAME};

use super::{NANOS_PER_DAY, nanos_per_tick, overflow_error};
use crate::ansi::spark_ansi_enabled_from_options;

#[cfg(test)]
mod tests;

const NANOS_PER_MILLI: i64 = 1_000_000;

static NESTED_CAST: LazyLock<Arc<ScalarUDF>> =
    LazyLock::new(|| Arc::new(ScalarUDF::from(NestedTimestampNsCast::new(false))));
static NESTED_TRY_CAST: LazyLock<Arc<ScalarUDF>> =
    LazyLock::new(|| Arc::new(ScalarUDF::from(NestedTimestampNsCast::new(true))));

#[must_use]
pub fn nested_timestamp_ns_cast_udf(safe: bool) -> Arc<ScalarUDF> {
    if safe {
        Arc::clone(&NESTED_TRY_CAST)
    } else {
        Arc::clone(&NESTED_CAST)
    }
}

pub(super) fn guard(expr: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
    let (inner, target, safe) = match &expr {
        Expr::Cast(cast) => (cast.expr.as_ref(), cast.field.data_type().clone(), false),
        Expr::TryCast(cast) => (cast.expr.as_ref(), cast.field.data_type().clone(), true),
        Expr::ScalarFunction(function) => match (function.args.first(), expr.get_type(schema)) {
            (Some(value), Ok(target)) => (value, target, false),
            _ => return Ok(Transformed::no(expr)),
        },
        _ => return Ok(Transformed::no(expr)),
    };
    let Ok(source) = inner.get_type(schema) else {
        return Ok(Transformed::no(expr));
    };
    if !reaches_nanoseconds(&source, &target, false) {
        return Ok(Transformed::no(expr));
    }
    let shape = lit(ScalarValue::try_from(&target)?);
    Ok(Transformed::yes(Expr::ScalarFunction(
        ScalarFunction::new_udf(
            nested_timestamp_ns_cast_udf(safe),
            vec![inner.clone(), shape],
        ),
    )))
}

const fn is_coarser_source(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Date32
            | DataType::Date64
            | DataType::Timestamp(
                TimeUnit::Second | TimeUnit::Millisecond | TimeUnit::Microsecond,
                _
            )
    )
}

fn list_field(data_type: &DataType) -> Option<&FieldRef> {
    match data_type {
        DataType::List(field) | DataType::LargeList(field) | DataType::FixedSizeList(field, _) => {
            Some(field)
        }
        _ => None,
    }
}

fn paired_fields<'a>(from: &'a Fields, to: &'a Fields) -> Vec<(usize, &'a FieldRef)> {
    let in_order = from.len() == to.len()
        && from
            .iter()
            .zip(to.iter())
            .all(|(left, right)| left.name() == right.name());
    let by_name = !in_order
        && to
            .iter()
            .all(|field| from.iter().any(|peer| peer.name() == field.name()));
    to.iter()
        .enumerate()
        .filter_map(|(position, field)| {
            let index = if by_name {
                from.iter().position(|peer| peer.name() == field.name())?
            } else {
                position
            };
            (index < from.len()).then_some((index, field))
        })
        .collect()
}

fn reaches_nanoseconds(source: &DataType, target: &DataType, nested: bool) -> bool {
    match (source, target) {
        (source, DataType::Timestamp(TimeUnit::Nanosecond, _)) if is_coarser_source(source) => {
            nested
        }
        (DataType::Struct(from), DataType::Struct(to)) => {
            paired_fields(from, to).into_iter().any(|(index, field)| {
                from.get(index).is_some_and(|peer| {
                    reaches_nanoseconds(peer.data_type(), field.data_type(), true)
                })
            })
        }
        (DataType::Map(from, _), DataType::Map(to, _)) => {
            reaches_nanoseconds(from.data_type(), to.data_type(), true)
        }
        _ => match (list_field(source), list_field(target)) {
            (Some(from), Some(to)) => reaches_nanoseconds(from.data_type(), to.data_type(), true),
            _ => false,
        },
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct NestedTimestampNsCast {
    safe: bool,
    signature: Signature,
}

impl NestedTimestampNsCast {
    fn new(safe: bool) -> Self {
        Self {
            safe,
            signature: Signature::any(2, Volatility::Volatile),
        }
    }

    fn convert(&self, array: &ArrayRef, target: &DataType, raise: bool) -> Result<ArrayRef> {
        let visible: Vec<bool> = (0..array.len()).map(|row| array.is_valid(row)).collect();
        let guarded = Guard { raise };
        let sanitized = guarded
            .sanitize(array, target, &visible, true)?
            .unwrap_or_else(|| Arc::clone(array));
        let options = CastOptions {
            safe: self.safe,
            ..CastOptions::default()
        };
        Ok(cast_with_options(sanitized.as_ref(), target, &options)?)
    }
}

impl ScalarUDFImpl for NestedTimestampNsCast {
    fn name(&self) -> &str {
        if self.safe {
            NESTED_TIMESTAMP_NS_TRY_CAST_NAME
        } else {
            NESTED_TIMESTAMP_NS_CAST_NAME
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        arg_types.get(1).cloned().ok_or_else(|| self.arity())
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs<'_>) -> Result<FieldRef> {
        let (Some(value), Some(shape)) = (args.arg_fields.first(), args.arg_fields.get(1)) else {
            return Err(self.arity());
        };
        Ok(Arc::new(Field::new(
            self.name(),
            shape.data_type().clone(),
            self.safe || value.is_nullable(),
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let raise = !self.safe && spark_ansi_enabled_from_options(args.config_options.as_ref());
        let target = args.return_field.data_type();
        match args.args.first() {
            Some(ColumnarValue::Array(array)) => {
                Ok(ColumnarValue::Array(self.convert(array, target, raise)?))
            }
            Some(ColumnarValue::Scalar(scalar)) => {
                let converted = self.convert(&scalar.to_array()?, target, raise)?;
                Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                    &converted, 0,
                )?))
            }
            None => Err(self.arity()),
        }
    }
}

impl NestedTimestampNsCast {
    fn arity(&self) -> DataFusionError {
        DataFusionError::Plan(format!(
            "'{}' expects a value and the shape it is cast to",
            self.name()
        ))
    }
}

struct Guard {
    raise: bool,
}

impl Guard {
    fn sanitize(
        &self,
        array: &ArrayRef,
        target: &DataType,
        visible: &[bool],
        nullable: bool,
    ) -> Result<Option<ArrayRef>> {
        match (array.data_type(), target) {
            (source, DataType::Timestamp(TimeUnit::Nanosecond, zone))
                if is_coarser_source(source) =>
            {
                self.leaf(array, visible, nullable, zone.is_some())
            }
            (DataType::List(_), _) => self.list::<i32>(array, target, visible),
            (DataType::LargeList(_), _) => self.list::<i64>(array, target, visible),
            (DataType::FixedSizeList(_, _), _) => self.fixed_list(array, target, visible),
            (DataType::Struct(_), DataType::Struct(_)) => self.structure(array, target, visible),
            (DataType::Map(_, _), DataType::Map(_, _)) => self.map(array, target, visible),
            _ => Ok(None),
        }
    }

    fn leaf(
        &self,
        array: &ArrayRef,
        visible: &[bool],
        nullable: bool,
        zoned: bool,
    ) -> Result<Option<ArrayRef>> {
        let source = match array.data_type() {
            DataType::Timestamp(_, Some(_)) => "TIMESTAMP",
            DataType::Timestamp(_, None) => "TIMESTAMP_NTZ",
            _ => "DATE",
        };
        let checked = Checked {
            raise: self.raise,
            visible,
            nullable,
            source,
            zoned,
        };
        match array.data_type() {
            DataType::Date32 => checked.rebuild(array.as_primitive::<Date32Type>(), |days| {
                i64::from(days).checked_mul(NANOS_PER_DAY).is_some()
            }),
            DataType::Date64 => checked.rebuild(array.as_primitive::<Date64Type>(), |millis| {
                millis.checked_mul(NANOS_PER_MILLI).is_some()
            }),
            DataType::Timestamp(unit, _) => {
                let per_tick = nanos_per_tick(*unit);
                let fits = move |ticks: i64| ticks.checked_mul(per_tick).is_some();
                match unit {
                    TimeUnit::Second => {
                        checked.rebuild(array.as_primitive::<TimestampSecondType>(), fits)
                    }
                    TimeUnit::Millisecond => {
                        checked.rebuild(array.as_primitive::<TimestampMillisecondType>(), fits)
                    }
                    TimeUnit::Microsecond => {
                        checked.rebuild(array.as_primitive::<TimestampMicrosecondType>(), fits)
                    }
                    TimeUnit::Nanosecond => Ok(None),
                }
            }
            _ => Ok(None),
        }
    }

    fn list<O: OffsetSizeTrait>(
        &self,
        array: &ArrayRef,
        target: &DataType,
        visible: &[bool],
    ) -> Result<Option<ArrayRef>> {
        let (Some(field), Some(target_field)) = (list_field(array.data_type()), list_field(target))
        else {
            return Ok(None);
        };
        let list = array.as_list::<O>();
        let mut shown = vec![false; list.values().len()];
        for (row, window) in list.offsets().windows(2).enumerate() {
            let [start, end] = window else {
                continue;
            };
            if visible.get(row).copied().unwrap_or(false) && list.is_valid(row) {
                let span = start.as_usize()..end.as_usize();
                shown
                    .get_mut(span)
                    .into_iter()
                    .flatten()
                    .for_each(|slot| *slot = true);
            }
        }
        let Some(values) = self.sanitize(
            list.values(),
            target_field.data_type(),
            &shown,
            target_field.is_nullable(),
        )?
        else {
            return Ok(None);
        };
        let field = carried(field, &values);
        Ok(Some(Arc::new(GenericListArray::<O>::try_new(
            field,
            list.offsets().clone(),
            values,
            list.nulls().cloned(),
        )?)))
    }

    fn fixed_list(
        &self,
        array: &ArrayRef,
        target: &DataType,
        visible: &[bool],
    ) -> Result<Option<ArrayRef>> {
        let (DataType::FixedSizeList(field, size), Some(target_field)) =
            (array.data_type(), list_field(target))
        else {
            return Ok(None);
        };
        let list = array.as_fixed_size_list();
        let width = usize::try_from(*size).unwrap_or(0);
        let shown: Vec<bool> = (0..list.values().len())
            .map(|slot| {
                let row = slot.checked_div(width).unwrap_or(0);
                visible.get(row).copied().unwrap_or(false) && list.is_valid(row)
            })
            .collect();
        let Some(values) = self.sanitize(
            list.values(),
            target_field.data_type(),
            &shown,
            target_field.is_nullable(),
        )?
        else {
            return Ok(None);
        };
        Ok(Some(Arc::new(FixedSizeListArray::try_new(
            carried(field, &values),
            *size,
            values,
            list.nulls().cloned(),
        )?)))
    }

    fn structure(
        &self,
        array: &ArrayRef,
        target: &DataType,
        visible: &[bool],
    ) -> Result<Option<ArrayRef>> {
        let DataType::Struct(to) = target else {
            return Ok(None);
        };
        let structs = array.as_struct();
        let from = structs.fields();
        let shown: Vec<bool> = (0..structs.len())
            .map(|row| visible.get(row).copied().unwrap_or(false) && structs.is_valid(row))
            .collect();
        let mut columns = structs.columns().to_vec();
        let mut fields: Vec<FieldRef> = from.iter().cloned().collect();
        let mut moved = false;
        for (index, target_field) in paired_fields(from, to) {
            let Some(column) = structs.columns().get(index) else {
                continue;
            };
            let sanitized = self.sanitize(
                column,
                target_field.data_type(),
                &shown,
                target_field.is_nullable(),
            )?;
            if let (Some(sanitized), Some(slot), Some(field)) =
                (sanitized, columns.get_mut(index), fields.get_mut(index))
            {
                *field = carried(field, &sanitized);
                *slot = sanitized;
                moved = true;
            }
        }
        if !moved {
            return Ok(None);
        }
        Ok(Some(Arc::new(StructArray::try_new(
            Fields::from(fields),
            columns,
            structs.nulls().cloned(),
        )?)))
    }

    fn map(
        &self,
        array: &ArrayRef,
        target: &DataType,
        visible: &[bool],
    ) -> Result<Option<ArrayRef>> {
        let (DataType::Map(field, sorted), DataType::Map(target_entries, _)) =
            (array.data_type(), target)
        else {
            return Ok(None);
        };
        let map = array.as_map();
        let mut shown = vec![false; map.entries().len()];
        for (row, window) in map.offsets().windows(2).enumerate() {
            let [start, end] = window else {
                continue;
            };
            if visible.get(row).copied().unwrap_or(false) && map.is_valid(row) {
                let span = start.as_usize()..end.as_usize();
                shown
                    .get_mut(span)
                    .into_iter()
                    .flatten()
                    .for_each(|slot| *slot = true);
            }
        }
        let entries: ArrayRef = Arc::new(map.entries().clone());
        let Some(entries) = self.sanitize(&entries, target_entries.data_type(), &shown, false)?
        else {
            return Ok(None);
        };
        let field = Arc::new(
            field
                .as_ref()
                .clone()
                .with_data_type(entries.data_type().clone()),
        );
        Ok(Some(Arc::new(MapArray::try_new(
            field,
            map.offsets().clone(),
            entries.as_struct().clone(),
            map.nulls().cloned(),
            *sorted,
        )?)))
    }
}

fn carried(field: &FieldRef, values: &ArrayRef) -> FieldRef {
    Arc::new(
        field
            .as_ref()
            .clone()
            .with_data_type(values.data_type().clone())
            .with_nullable(field.is_nullable() || values.null_count() > 0),
    )
}

struct Checked<'a> {
    raise: bool,
    visible: &'a [bool],
    nullable: bool,
    source: &'static str,
    zoned: bool,
}

impl Checked<'_> {
    fn rebuild<T: ArrowPrimitiveType>(
        &self,
        values: &PrimitiveArray<T>,
        fits: impl Fn(T::Native) -> bool,
    ) -> Result<Option<ArrayRef>>
    where
        T::Native: Display,
    {
        if values.values().iter().all(|value| fits(*value)) {
            return Ok(None);
        }
        let mut builder = PrimitiveBuilder::<T>::with_capacity(values.len())
            .with_data_type(values.data_type().clone());
        for (row, value) in values.values().iter().copied().enumerate() {
            if values.is_null(row) {
                builder.append_null();
            } else if fits(value) {
                builder.append_value(value);
            } else if self.visible.get(row).copied().unwrap_or(false) {
                if self.raise || !self.nullable {
                    return Err(overflow_error(value, self.source, self.zoned));
                }
                builder.append_null();
            } else if self.nullable {
                builder.append_null();
            } else {
                builder.append_value(T::Native::default());
            }
        }
        Ok(Some(Arc::new(builder.finish())))
    }
}
