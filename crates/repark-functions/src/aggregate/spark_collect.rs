use std::collections::HashSet;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, BooleanArray, ListArray, PrimitiveArray, new_empty_array,
};
use arrow::buffer::OffsetBuffer;
use arrow::compute::kernels::zip::zip;
use arrow::compute::{concat, filter, is_not_null};
use arrow::datatypes::{ArrowPrimitiveType, DataType, Field, FieldRef, Float32Type, Float64Type};
use datafusion::common::utils::SingleRowListArrayBuilder;
use datafusion::common::{Result, ScalarValue};
use datafusion::functions_aggregate::array_agg::{DistinctArrayAggAccumulator, array_agg_udaf};
use datafusion::logical_expr::function::{
    AccumulatorArgs, AggregateFunctionSimplification, StateFieldsArgs,
};
use datafusion::logical_expr::utils::{AggregateOrderSensitivity, format_state_name};
use datafusion::logical_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, EmitTo, GroupsAccumulator, ReversedUDAF,
    Signature, Volatility,
};

#[must_use]
pub fn spark_kernels() -> Vec<Arc<AggregateUDF>> {
    vec![
        collect_list_udaf(),
        array_agg_udaf_spark(),
        collect_set_udaf(),
        super::spark_extreme::min_spark_udaf(),
        super::spark_extreme::max_spark_udaf(),
        super::spark_pearson::corr_spark_udaf(),
        super::spark_pearson::regr_r2_spark_udaf(),
    ]
}

#[must_use]
pub fn collect_list_udaf() -> Arc<AggregateUDF> {
    Arc::new(AggregateUDF::new_from_impl(SparkCollectList::new(
        "collect_list",
        array_agg_udaf(),
    )))
}

#[must_use]
pub fn array_agg_udaf_spark() -> Arc<AggregateUDF> {
    Arc::new(AggregateUDF::new_from_impl(SparkCollectList::new(
        "array_agg",
        array_agg_udaf(),
    )))
}

#[must_use]
pub fn collect_set_udaf() -> Arc<AggregateUDF> {
    Arc::new(AggregateUDF::new_from_impl(SparkCollectSet::new()))
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct SparkCollectList {
    name: &'static str,
    inner: Arc<AggregateUDF>,
}

impl SparkCollectList {
    fn new(name: &'static str, inner: Arc<AggregateUDF>) -> Self {
        Self { name, inner }
    }
}

impl AggregateUDFImpl for SparkCollectList {
    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> &Signature {
        self.inner.signature()
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        self.inner.return_type(arg_types)
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        self.inner.state_fields(args)
    }

    fn accumulator(&self, acc_args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let element = acc_args.expr_fields[0].data_type().clone();
        let args = AccumulatorArgs {
            ignore_nulls: true,
            ..acc_args
        };
        Ok(Box::new(EmptyWhenNull {
            inner: self.inner.accumulator(args)?,
            element,
        }))
    }

    fn order_sensitivity(&self) -> AggregateOrderSensitivity {
        self.inner.inner().order_sensitivity()
    }

    fn with_beneficial_ordering(
        self: Arc<Self>,
        beneficial_ordering: bool,
    ) -> Result<Option<Arc<dyn AggregateUDFImpl>>> {
        let ordered =
            Arc::clone(self.inner.inner()).with_beneficial_ordering(beneficial_ordering)?;
        Ok(ordered.map(|inner| {
            Arc::new(Self::new(
                self.name,
                Arc::new(AggregateUDF::new_from_shared_impl(inner)),
            )) as Arc<dyn AggregateUDFImpl>
        }))
    }

    fn reverse_expr(&self) -> ReversedUDAF {
        ReversedUDAF::Reversed(Arc::new(AggregateUDF::new_from_impl(Self::new(
            self.name,
            array_agg_udaf(),
        ))))
    }

    fn supports_null_handling_clause(&self) -> bool {
        self.name != "collect_list" && self.inner.inner().supports_null_handling_clause()
    }

    fn groups_accumulator_supported(&self, args: AccumulatorArgs) -> bool {
        self.inner.groups_accumulator_supported(AccumulatorArgs {
            ignore_nulls: true,
            ..args
        })
    }

    fn create_groups_accumulator(
        &self,
        args: AccumulatorArgs,
    ) -> Result<Box<dyn GroupsAccumulator>> {
        Ok(Box::new(EmptyListGroups {
            inner: self.inner.create_groups_accumulator(AccumulatorArgs {
                ignore_nulls: true,
                ..args
            })?,
        }))
    }

    fn create_sliding_accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        match args.return_field.data_type() {
            DataType::List(field) if !args.is_distinct && args.order_bys.is_empty() => {
                Ok(Box::new(FrameList {
                    field: Arc::clone(field),
                    window: new_empty_array(field.data_type()),
                }))
            }
            _ => self.accumulator(args),
        }
    }

    fn default_value(&self, data_type: &DataType) -> Result<ScalarValue> {
        empty_list_value(data_type)
    }
}

#[derive(Debug)]
struct FrameList {
    field: FieldRef,
    window: ArrayRef,
}

impl Accumulator for FrameList {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let entering = match values[0].logical_nulls() {
            Some(nulls) if nulls.null_count() > 0 => {
                filter(&values[0], &BooleanArray::new(nulls.inner().clone(), None))?
            }
            _ => Arc::clone(&values[0]),
        };
        if !entering.is_empty() {
            self.window = concat(&[self.window.as_ref(), entering.as_ref()])?;
        }
        Ok(())
    }

    fn retract_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let leaving = (values[0].len() - values[0].logical_null_count()).min(self.window.len());
        self.window = self.window.slice(leaving, self.window.len() - leaving);
        Ok(())
    }

    fn supports_retract_batch(&self) -> bool {
        true
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        datafusion::common::internal_err!(
            "a window frame of {} values takes no partial state ({} columns)",
            self.window.len(),
            states.len()
        )
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![self.evaluate()?])
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        Ok(ScalarValue::List(Arc::new(ListArray::try_new(
            Arc::clone(&self.field),
            OffsetBuffer::from_lengths([self.window.len()]),
            Arc::clone(&self.window),
            None,
        )?)))
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self) + self.window.get_array_memory_size()
    }
}

fn empty_list_value(data_type: &DataType) -> Result<ScalarValue> {
    match data_type {
        DataType::List(field) => Ok(ScalarValue::List(Arc::new(ListArray::new(
            Arc::clone(field),
            OffsetBuffer::new_zeroed(1),
            new_empty_array(field.data_type()),
            None,
        )))),
        other => ScalarValue::try_from(other),
    }
}

fn non_null_lists(lists: ArrayRef) -> Result<ArrayRef> {
    let DataType::List(field) = lists.data_type() else {
        return Ok(lists);
    };
    if lists.null_count() == 0 {
        return Ok(lists);
    }
    let empty: ArrayRef = Arc::new(ListArray::new(
        Arc::clone(field),
        OffsetBuffer::new_zeroed(lists.len()),
        new_empty_array(field.data_type()),
        None,
    ));
    Ok(zip(&is_not_null(&lists)?, &lists, &empty)?)
}

struct EmptyListGroups {
    inner: Box<dyn GroupsAccumulator>,
}

impl GroupsAccumulator for EmptyListGroups {
    fn update_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        opt_filter: Option<&BooleanArray>,
        total_num_groups: usize,
    ) -> Result<()> {
        self.inner
            .update_batch(values, group_indices, opt_filter, total_num_groups)
    }

    fn evaluate(&mut self, emit_to: EmitTo) -> Result<ArrayRef> {
        non_null_lists(self.inner.evaluate(emit_to)?)
    }

    fn state(&mut self, emit_to: EmitTo) -> Result<Vec<ArrayRef>> {
        self.inner.state(emit_to)
    }

    fn merge_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        opt_filter: Option<&BooleanArray>,
        total_num_groups: usize,
    ) -> Result<()> {
        self.inner
            .merge_batch(values, group_indices, opt_filter, total_num_groups)
    }

    fn convert_to_state(
        &self,
        values: &[ArrayRef],
        opt_filter: Option<&BooleanArray>,
    ) -> Result<Vec<ArrayRef>> {
        self.inner.convert_to_state(values, opt_filter)
    }

    fn supports_convert_to_state(&self) -> bool {
        self.inner.supports_convert_to_state()
    }

    fn size(&self) -> usize {
        self.inner.size() + std::mem::size_of_val(self)
    }
}

trait ListInner: std::fmt::Debug + Send + Sync + 'static {
    fn held(&self) -> &dyn Accumulator;
    fn held_mut(&mut self) -> &mut dyn Accumulator;
}

impl ListInner for Box<dyn Accumulator> {
    fn held(&self) -> &dyn Accumulator {
        self.as_ref()
    }

    fn held_mut(&mut self) -> &mut dyn Accumulator {
        self.as_mut()
    }
}

impl ListInner for DistinctArrayAggAccumulator {
    fn held(&self) -> &dyn Accumulator {
        self
    }

    fn held_mut(&mut self) -> &mut dyn Accumulator {
        self
    }
}

#[derive(Debug)]
struct EmptyWhenNull<A: ListInner> {
    inner: A,
    element: DataType,
}

fn empty_list(element: &DataType) -> ScalarValue {
    SingleRowListArrayBuilder::new(new_empty_array(element)).build_list_scalar()
}

impl<A: ListInner> Accumulator for EmptyWhenNull<A> {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        self.inner.held_mut().update_batch(values)
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        self.inner.held_mut().merge_batch(states)
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        self.inner.held_mut().state()
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        let value = self.inner.held_mut().evaluate()?;
        if value.is_null() {
            Ok(empty_list(&self.element))
        } else {
            Ok(value)
        }
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self) - std::mem::size_of_val(&self.inner) + self.inner.held().size()
    }

    fn retract_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        self.inner.held_mut().retract_batch(values)
    }

    fn supports_retract_batch(&self) -> bool {
        self.inner.held().supports_retract_batch()
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct SparkCollectSet {
    signature: Signature,
}

impl SparkCollectSet {
    fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl AggregateUDFImpl for SparkCollectSet {
    fn name(&self) -> &'static str {
        "collect_set"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::List(Arc::new(Field::new_list_field(
            arg_types[0].clone(),
            true,
        ))))
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        Ok(vec![
            Field::new_list(
                format_state_name(args.name, "collect_set"),
                Field::new_list_field(args.input_fields[0].data_type().clone(), true),
                true,
            )
            .into(),
        ])
    }

    fn accumulator(&self, acc_args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let element = acc_args.expr_fields[0].data_type().clone();
        match element {
            DataType::Float64 => Ok(Box::new(FloatSet::<Float64Type>::new())),
            DataType::Float32 => Ok(Box::new(FloatSet::<Float32Type>::new())),
            _ => Ok(Box::new(EmptyWhenNull {
                inner: DistinctArrayAggAccumulator::try_new(&element, None, true)?,
                element,
            })),
        }
    }

    fn simplify(&self) -> Option<AggregateFunctionSimplification> {
        Some(super::spark_extreme::drop_distinct())
    }

    fn default_value(&self, data_type: &DataType) -> Result<ScalarValue> {
        empty_list_value(data_type)
    }
}

trait SetKey: Copy {
    fn set_key(self) -> Option<u64>;
}

impl SetKey for f64 {
    fn set_key(self) -> Option<u64> {
        if self.is_nan() {
            None
        } else if self == 0.0 {
            Some(0)
        } else {
            Some(self.to_bits())
        }
    }
}

impl SetKey for f32 {
    fn set_key(self) -> Option<u64> {
        if self.is_nan() {
            None
        } else if self == 0.0 {
            Some(0)
        } else {
            Some(u64::from(self.to_bits()))
        }
    }
}

#[derive(Debug)]
struct FloatSet<T: ArrowPrimitiveType + std::fmt::Debug> {
    values: Vec<T::Native>,
    seen: HashSet<u64>,
}

impl<T: ArrowPrimitiveType + std::fmt::Debug> FloatSet<T>
where
    T::Native: SetKey,
{
    fn new() -> Self {
        Self {
            values: Vec::new(),
            seen: HashSet::new(),
        }
    }

    fn insert(&mut self, value: T::Native) {
        match value.set_key() {
            None => self.values.push(value),
            Some(key) => {
                if self.seen.insert(key) {
                    self.values.push(value);
                }
            }
        }
    }

    fn insert_array(&mut self, array: &ArrayRef) {
        for value in array.as_primitive::<T>().iter().flatten() {
            self.insert(value);
        }
    }
}

impl<T: ArrowPrimitiveType + std::fmt::Debug> Accumulator for FloatSet<T>
where
    T::Native: SetKey,
{
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        self.insert_array(&values[0]);
        Ok(())
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let lists = states[0].as_list::<i32>();
        for index in 0..lists.len() {
            if lists.is_valid(index) {
                self.insert_array(&lists.value(index));
            }
        }
        Ok(())
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![self.evaluate()?])
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        let array: PrimitiveArray<T> =
            PrimitiveArray::from_iter_values(self.values.iter().copied());
        Ok(SingleRowListArrayBuilder::new(Arc::new(array)).build_list_scalar())
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self)
            + self.values.capacity() * std::mem::size_of::<T::Native>()
            + self.seen.capacity() * std::mem::size_of::<u64>()
    }
}
