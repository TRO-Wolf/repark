use std::cmp::Ordering;
use std::collections::VecDeque;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, BooleanArray, PrimitiveArray};
use arrow::compute::cast;
use arrow::datatypes::{ArrowPrimitiveType, DataType, FieldRef, Float32Type, Float64Type};
use datafusion::common::{Result, ScalarValue};
use datafusion::functions_aggregate::min_max::{max_udaf, min_udaf};
use datafusion::logical_expr::expr::{AggregateFunction, AggregateFunctionParams};
use datafusion::logical_expr::function::{
    AccumulatorArgs, AggregateFunctionSimplification, StateFieldsArgs,
};
use datafusion::logical_expr::utils::AggregateOrderSensitivity;
use datafusion::logical_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, EmitTo, Expr, GroupsAccumulator, ReversedUDAF,
    SetMonotonicity, Signature, StatisticsArgs,
};

use crate::avg_groups::filtered_nulls;

#[must_use]
pub fn min_spark_udaf() -> Arc<AggregateUDF> {
    Arc::new(AggregateUDF::new_from_impl(SparkExtreme {
        kind: Kind::Min,
        inner: min_udaf(),
    }))
}

#[must_use]
pub fn max_spark_udaf() -> Arc<AggregateUDF> {
    Arc::new(AggregateUDF::new_from_impl(SparkExtreme {
        kind: Kind::Max,
        inner: max_udaf(),
    }))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Kind {
    Min,
    Max,
}

impl Kind {
    fn wanted(self) -> Ordering {
        match self {
            Self::Min => Ordering::Less,
            Self::Max => Ordering::Greater,
        }
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct SparkExtreme {
    kind: Kind,
    inner: Arc<AggregateUDF>,
}

fn is_float(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Float32 | DataType::Float64)
}

pub(super) fn drop_distinct() -> AggregateFunctionSimplification {
    Box::new(|function: AggregateFunction, _| {
        Ok(Expr::AggregateFunction(AggregateFunction {
            params: AggregateFunctionParams {
                distinct: false,
                ..function.params
            },
            ..function
        }))
    })
}

impl AggregateUDFImpl for SparkExtreme {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn aliases(&self) -> &[String] {
        self.inner.aliases()
    }

    fn signature(&self) -> &Signature {
        self.inner.signature()
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        self.inner.return_type(arg_types)
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        self.inner.coerce_types(arg_types)
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        self.inner.state_fields(args)
    }

    fn accumulator(&self, acc_args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        match acc_args.return_field.data_type() {
            DataType::Float64 => Ok(Box::new(FloatExtreme::<Float64Type>::new(
                self.kind,
                DataType::Float64,
            ))),
            DataType::Float32 => Ok(Box::new(FloatExtreme::<Float32Type>::new(
                self.kind,
                DataType::Float32,
            ))),
            _ => self.inner.accumulator(acc_args),
        }
    }

    fn groups_accumulator_supported(&self, args: AccumulatorArgs) -> bool {
        is_float(args.return_field.data_type()) || self.inner.groups_accumulator_supported(args)
    }

    fn create_groups_accumulator(
        &self,
        args: AccumulatorArgs,
    ) -> Result<Box<dyn GroupsAccumulator>> {
        match args.return_field.data_type() {
            DataType::Float64 => Ok(Box::new(FloatExtremeGroups::<Float64Type>::new(
                self.kind,
                DataType::Float64,
            ))),
            DataType::Float32 => Ok(Box::new(FloatExtremeGroups::<Float32Type>::new(
                self.kind,
                DataType::Float32,
            ))),
            _ => self.inner.create_groups_accumulator(args),
        }
    }

    fn create_sliding_accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        match args.return_field.data_type() {
            DataType::Float64 => Ok(Box::new(FloatExtremeFrame::<Float64Type>::new(
                self.kind,
                DataType::Float64,
            ))),
            DataType::Float32 => Ok(Box::new(FloatExtremeFrame::<Float32Type>::new(
                self.kind,
                DataType::Float32,
            ))),
            data_type => {
                let data_type = data_type.clone();
                Ok(Box::new(CountedFrame {
                    inner: self.inner.create_sliding_accumulator(args)?,
                    live: 0,
                    data_type,
                }))
            }
        }
    }

    fn simplify(&self) -> Option<AggregateFunctionSimplification> {
        Some(drop_distinct())
    }

    fn is_descending(&self) -> Option<bool> {
        None
    }

    fn value_from_stats(&self, statistics_args: &StatisticsArgs) -> Option<ScalarValue> {
        if is_float(statistics_args.return_type) {
            None
        } else {
            self.inner.inner().value_from_stats(statistics_args)
        }
    }

    fn order_sensitivity(&self) -> AggregateOrderSensitivity {
        self.inner.inner().order_sensitivity()
    }

    fn reverse_expr(&self) -> ReversedUDAF {
        ReversedUDAF::NotSupported
    }

    fn set_monotonicity(&self, data_type: &DataType) -> SetMonotonicity {
        self.inner.inner().set_monotonicity(data_type)
    }
}

pub(super) trait SparkFloat: Copy + PartialEq + PartialOrd {
    fn nan(self) -> bool;
    fn canonical(self) -> Self;
}

impl SparkFloat for f64 {
    fn nan(self) -> bool {
        self.is_nan()
    }

    fn canonical(self) -> Self {
        if self.is_nan() { Self::NAN } else { self }
    }
}

impl SparkFloat for f32 {
    fn nan(self) -> bool {
        self.is_nan()
    }

    fn canonical(self) -> Self {
        if self.is_nan() { Self::NAN } else { self }
    }
}

fn spark_order<F: SparkFloat>(left: F, right: F) -> Ordering {
    if left == right {
        return Ordering::Equal;
    }
    match (left.nan(), right.nan()) {
        (true, true) => Ordering::Equal,
        (false, true) => Ordering::Less,
        (false, false) if left < right => Ordering::Less,
        _ => Ordering::Greater,
    }
}

fn typed(array: &ArrayRef, data_type: &DataType) -> Result<ArrayRef> {
    if array.data_type() == data_type {
        Ok(Arc::clone(array))
    } else {
        Ok(cast(array, data_type)?)
    }
}

#[derive(Debug)]
struct FloatExtreme<T: ArrowPrimitiveType + std::fmt::Debug> {
    kind: Kind,
    data_type: DataType,
    current: Option<T::Native>,
}

impl<T: ArrowPrimitiveType + std::fmt::Debug> FloatExtreme<T>
where
    T::Native: SparkFloat,
{
    fn new(kind: Kind, data_type: DataType) -> Self {
        Self {
            kind,
            data_type,
            current: None,
        }
    }

    fn absorb(&mut self, array: &ArrayRef) -> Result<()> {
        let array = typed(array, &self.data_type)?;
        for value in array.as_primitive::<T>().iter().flatten() {
            match self.current {
                Some(current) if spark_order(value, current) != self.kind.wanted() => {}
                _ => self.current = Some(value),
            }
        }
        Ok(())
    }
}

impl<T: ArrowPrimitiveType + std::fmt::Debug> Accumulator for FloatExtreme<T>
where
    T::Native: SparkFloat,
{
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        self.absorb(&values[0])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        self.absorb(&states[0])
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![ScalarValue::new_primitive::<T>(
            self.current,
            &self.data_type,
        )?])
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        ScalarValue::new_primitive::<T>(self.current.map(SparkFloat::canonical), &self.data_type)
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self)
    }
}

#[derive(Debug)]
struct FloatExtremeGroups<T: ArrowPrimitiveType + std::fmt::Debug> {
    kind: Kind,
    data_type: DataType,
    values: Vec<Option<T::Native>>,
}

impl<T: ArrowPrimitiveType + std::fmt::Debug> FloatExtremeGroups<T>
where
    T::Native: SparkFloat,
{
    fn new(kind: Kind, data_type: DataType) -> Self {
        Self {
            kind,
            data_type,
            values: Vec::new(),
        }
    }

    fn absorb(
        &mut self,
        values: &ArrayRef,
        group_indices: &[usize],
        opt_filter: Option<&BooleanArray>,
        total_num_groups: usize,
    ) -> Result<()> {
        self.values.resize(total_num_groups, None);
        let array = typed(values, &self.data_type)?;
        let array = array.as_primitive::<T>();
        let numbers = array.values();
        match filtered_nulls(opt_filter, array) {
            Some(valid) => {
                for row in valid.valid_indices() {
                    self.offer(group_indices[row], numbers[row]);
                }
            }
            None => {
                for (group, value) in group_indices.iter().copied().zip(numbers.iter().copied()) {
                    self.offer(group, value);
                }
            }
        }
        Ok(())
    }

    fn offer(&mut self, group: usize, value: T::Native) {
        match self.values[group] {
            Some(current) if spark_order(value, current) != self.kind.wanted() => {}
            _ => self.values[group] = Some(value),
        }
    }

    fn emit(&mut self, emit_to: EmitTo, leave: fn(T::Native) -> T::Native) -> ArrayRef {
        let taken = emit_to.take_needed(&mut self.values);
        Arc::new(
            taken
                .into_iter()
                .map(|value| value.map(leave))
                .collect::<PrimitiveArray<T>>()
                .with_data_type(self.data_type.clone()),
        )
    }
}

impl<T: ArrowPrimitiveType + std::fmt::Debug> GroupsAccumulator for FloatExtremeGroups<T>
where
    T::Native: SparkFloat,
{
    fn update_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        opt_filter: Option<&BooleanArray>,
        total_num_groups: usize,
    ) -> Result<()> {
        self.absorb(&values[0], group_indices, opt_filter, total_num_groups)
    }

    fn evaluate(&mut self, emit_to: EmitTo) -> Result<ArrayRef> {
        Ok(self.emit(emit_to, SparkFloat::canonical))
    }

    fn state(&mut self, emit_to: EmitTo) -> Result<Vec<ArrayRef>> {
        Ok(vec![self.emit(emit_to, |value| value)])
    }

    fn merge_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        opt_filter: Option<&BooleanArray>,
        total_num_groups: usize,
    ) -> Result<()> {
        self.absorb(&values[0], group_indices, opt_filter, total_num_groups)
    }

    fn convert_to_state(
        &self,
        values: &[ArrayRef],
        opt_filter: Option<&BooleanArray>,
    ) -> Result<Vec<ArrayRef>> {
        let array = typed(&values[0], &self.data_type)?;
        let array = array.as_primitive::<T>();
        Ok(vec![Arc::new(
            PrimitiveArray::<T>::new(array.values().clone(), filtered_nulls(opt_filter, array))
                .with_data_type(self.data_type.clone()),
        )])
    }

    fn supports_convert_to_state(&self) -> bool {
        true
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self)
            + self.values.capacity() * std::mem::size_of::<Option<T::Native>>()
    }
}

#[derive(Debug)]
struct FloatExtremeFrame<T: ArrowPrimitiveType + std::fmt::Debug> {
    kind: Kind,
    data_type: DataType,
    window: VecDeque<(u64, T::Native)>,
    pushed: u64,
    popped: u64,
}

impl<T: ArrowPrimitiveType + std::fmt::Debug> FloatExtremeFrame<T>
where
    T::Native: SparkFloat,
{
    fn new(kind: Kind, data_type: DataType) -> Self {
        Self {
            kind,
            data_type,
            window: VecDeque::new(),
            pushed: 0,
            popped: 0,
        }
    }
}

impl<T: ArrowPrimitiveType + std::fmt::Debug> Accumulator for FloatExtremeFrame<T>
where
    T::Native: SparkFloat,
{
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let array = typed(&values[0], &self.data_type)?;
        for value in array.as_primitive::<T>().iter().flatten() {
            while self
                .window
                .back()
                .is_some_and(|(_, last)| spark_order(value, *last) == self.kind.wanted())
            {
                self.window.pop_back();
            }
            self.window.push_back((self.pushed, value));
            self.pushed += 1;
        }
        Ok(())
    }

    fn retract_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let array = typed(&values[0], &self.data_type)?;
        let leaving = array.len() - array.logical_null_count();
        self.popped += leaving as u64;
        while self
            .window
            .front()
            .is_some_and(|(index, _)| *index < self.popped)
        {
            self.window.pop_front();
        }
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
        Ok(vec![ScalarValue::new_primitive::<T>(
            self.window.front().map(|(_, value)| *value),
            &self.data_type,
        )?])
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        ScalarValue::new_primitive::<T>(
            self.window.front().map(|(_, value)| value.canonical()),
            &self.data_type,
        )
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self)
            + self.window.capacity() * std::mem::size_of::<(u64, T::Native)>()
    }
}

#[derive(Debug)]
struct CountedFrame {
    inner: Box<dyn Accumulator>,
    live: usize,
    data_type: DataType,
}

fn present(values: &[ArrayRef]) -> usize {
    values
        .first()
        .map_or(0, |array| array.len() - array.logical_null_count())
}

impl Accumulator for CountedFrame {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        self.live += present(values);
        self.inner.update_batch(values)
    }

    fn retract_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        self.live = self.live.saturating_sub(present(values));
        self.inner.retract_batch(values)
    }

    fn supports_retract_batch(&self) -> bool {
        self.inner.supports_retract_batch()
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        self.inner.merge_batch(states)
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        self.inner.state()
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        if self.live == 0 {
            ScalarValue::try_from(&self.data_type)
        } else {
            self.inner.evaluate()
        }
    }

    fn size(&self) -> usize {
        self.inner.size() + std::mem::size_of_val(self)
    }
}
