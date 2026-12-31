use std::cmp::Ordering;
use std::collections::VecDeque;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, BooleanArray, BooleanBufferBuilder, PrimitiveArray};
use arrow::buffer::NullBuffer;
use arrow::compute::cast;
use arrow::datatypes::{ArrowPrimitiveType, DataType, FieldRef, Float32Type, Float64Type};
use datafusion::common::{Result, ScalarValue};
use datafusion::functions_aggregate::min_max::{max_udaf, min_udaf};
use datafusion::logical_expr::expr::{AggregateFunction, AggregateFunctionParams};
use datafusion::logical_expr::function::{
    AccumulatorArgs, AggregateFunctionSimplification, StateFieldsArgs,
};
use datafusion::logical_expr::simplify::SimplifyContext;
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
        reversed: false,
    }))
}

#[must_use]
pub fn max_spark_udaf() -> Arc<AggregateUDF> {
    Arc::new(AggregateUDF::new_from_impl(SparkExtreme {
        kind: Kind::Max,
        inner: max_udaf(),
        reversed: false,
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

    fn replaces<F: SparkFloat>(self, reversed: bool, value: F, held: F) -> bool {
        match spark_order(value, held) {
            Ordering::Equal => reversed,
            order => order == self.wanted(),
        }
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct SparkExtreme {
    kind: Kind,
    inner: Arc<AggregateUDF>,
    reversed: bool,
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
                self.reversed,
                DataType::Float64,
            ))),
            DataType::Float32 => Ok(Box::new(FloatExtreme::<Float32Type>::new(
                self.kind,
                self.reversed,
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
                self.reversed,
                DataType::Float64,
            ))),
            DataType::Float32 => Ok(Box::new(FloatExtremeGroups::<Float32Type>::new(
                self.kind,
                self.reversed,
                DataType::Float32,
            ))),
            _ => self.inner.create_groups_accumulator(args),
        }
    }

    fn create_sliding_accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        match args.return_field.data_type() {
            DataType::Float64 => Ok(Box::new(FloatExtremeFrame::<Float64Type>::new(
                self.kind,
                self.reversed,
                DataType::Float64,
            ))),
            DataType::Float32 => Ok(Box::new(FloatExtremeFrame::<Float32Type>::new(
                self.kind,
                self.reversed,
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
        let engine = Arc::clone(&self.inner);
        Some(Box::new(
            move |function: AggregateFunction, context: &SimplifyContext| {
                let plain = function.params.args.iter().all(|argument| {
                    context
                        .get_data_type(argument)
                        .is_ok_and(|data_type| !is_float(&data_type))
                });
                Ok(Expr::AggregateFunction(AggregateFunction {
                    func: if plain {
                        Arc::clone(&engine)
                    } else {
                        function.func
                    },
                    params: AggregateFunctionParams {
                        distinct: false,
                        ..function.params
                    },
                }))
            },
        ))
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
        ReversedUDAF::Reversed(Arc::new(AggregateUDF::new_from_impl(Self {
            kind: self.kind,
            inner: Arc::clone(&self.inner),
            reversed: !self.reversed,
        })))
    }

    fn set_monotonicity(&self, data_type: &DataType) -> SetMonotonicity {
        self.inner.inner().set_monotonicity(data_type)
    }
}

pub(super) trait SparkFloat: Copy + PartialEq + PartialOrd {
    const LOWEST: Self;
    const HIGHEST: Self;
    fn nan(self) -> bool;
    fn canonical(self) -> Self;
    fn scalar(value: Option<Self>) -> ScalarValue;
}

impl SparkFloat for f64 {
    const LOWEST: Self = Self::NEG_INFINITY;
    const HIGHEST: Self = Self::NAN;

    fn nan(self) -> bool {
        self.is_nan()
    }

    fn canonical(self) -> Self {
        if self.is_nan() { Self::NAN } else { self }
    }

    fn scalar(value: Option<Self>) -> ScalarValue {
        ScalarValue::Float64(value)
    }
}

impl SparkFloat for f32 {
    const LOWEST: Self = Self::NEG_INFINITY;
    const HIGHEST: Self = Self::NAN;

    fn nan(self) -> bool {
        self.is_nan()
    }

    fn canonical(self) -> Self {
        if self.is_nan() { Self::NAN } else { self }
    }

    fn scalar(value: Option<Self>) -> ScalarValue {
        ScalarValue::Float32(value)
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

fn above<F: SparkFloat>(value: F, held: F) -> bool {
    value > held || (value.nan() && !held.nan())
}

fn below<F: SparkFloat>(value: F, held: F) -> bool {
    value < held || (held.nan() && !value.nan())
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
    reversed: bool,
    data_type: DataType,
    current: Option<T::Native>,
}

impl<T: ArrowPrimitiveType + std::fmt::Debug> FloatExtreme<T>
where
    T::Native: SparkFloat,
{
    fn new(kind: Kind, reversed: bool, data_type: DataType) -> Self {
        Self {
            kind,
            reversed,
            data_type,
            current: None,
        }
    }

    fn absorb(&mut self, array: &ArrayRef) -> Result<()> {
        let array = typed(array, &self.data_type)?;
        let array = array.as_primitive::<T>();
        if array.values().iter().any(|value| value.nan()) {
            let (kind, reversed) = (self.kind, self.reversed);
            self.fold(array, |value, current| {
                kind.replaces(reversed, value, current)
            });
            return Ok(());
        }
        match (self.kind, self.reversed) {
            (Kind::Min, false) => self.fold(array, |value, held| value < held || held.nan()),
            (Kind::Max, false) => self.fold(array, |value, held| value > held),
            (Kind::Min, true) => self.fold(array, |value, held| value <= held || held.nan()),
            (Kind::Max, true) => self.fold(array, |value, held| value >= held),
        }
        Ok(())
    }

    fn fold(&mut self, array: &PrimitiveArray<T>, better: impl Fn(T::Native, T::Native) -> bool) {
        for value in array.iter().flatten() {
            match self.current {
                Some(current) if !better(value, current) => {}
                _ => self.current = Some(value),
            }
        }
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
        Ok(vec![<T::Native as SparkFloat>::scalar(self.current)])
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        Ok(<T::Native as SparkFloat>::scalar(
            self.current.map(SparkFloat::canonical),
        ))
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self)
    }
}

struct FloatExtremeGroups<T: ArrowPrimitiveType> {
    kind: Kind,
    reversed: bool,
    data_type: DataType,
    values: Vec<T::Native>,
    seen: BooleanBufferBuilder,
}

impl<T: ArrowPrimitiveType + Send> FloatExtremeGroups<T>
where
    T::Native: SparkFloat,
{
    fn new(kind: Kind, reversed: bool, data_type: DataType) -> Self {
        Self {
            kind,
            reversed,
            data_type,
            values: Vec::new(),
            seen: BooleanBufferBuilder::new(0),
        }
    }

    fn absorb(
        &mut self,
        values: &ArrayRef,
        group_indices: &[usize],
        opt_filter: Option<&BooleanArray>,
        total_num_groups: usize,
    ) -> Result<()> {
        let start = match self.kind {
            Kind::Min => T::Native::HIGHEST,
            Kind::Max => T::Native::LOWEST,
        };
        self.values.resize(total_num_groups, start);
        if self.seen.len() < total_num_groups {
            self.seen
                .append_n(total_num_groups - self.seen.len(), false);
        }
        let array = typed(values, &self.data_type)?;
        let array = array.as_primitive::<T>();
        let valid = filtered_nulls(opt_filter, array);
        let numbers = array.values();
        if !numbers.iter().any(|value| value.nan()) {
            match (self.kind, self.reversed) {
                (Kind::Min, false) => {
                    self.walk(group_indices, numbers, valid.as_ref(), &|value, held| {
                        value < held || held.nan()
                    });
                }
                (Kind::Max, false) => {
                    self.walk(group_indices, numbers, valid.as_ref(), &|value, held| {
                        value > held
                    });
                }
                (Kind::Min, true) => {
                    self.walk(group_indices, numbers, valid.as_ref(), &|value, held| {
                        value <= held || held.nan()
                    });
                }
                (Kind::Max, true) => {
                    self.walk(group_indices, numbers, valid.as_ref(), &|value, held| {
                        value >= held
                    });
                }
            }
            return Ok(());
        }
        match (self.kind, self.reversed) {
            (Kind::Min, false) => {
                self.walk(group_indices, numbers, valid.as_ref(), &below::<T::Native>);
            }
            (Kind::Max, false) => {
                self.walk(group_indices, numbers, valid.as_ref(), &above::<T::Native>);
            }
            (Kind::Min, true) => {
                self.walk(group_indices, numbers, valid.as_ref(), &|value, held| {
                    !above(value, held)
                });
            }
            (Kind::Max, true) => {
                self.walk(group_indices, numbers, valid.as_ref(), &|value, held| {
                    !below(value, held)
                });
            }
        }
        Ok(())
    }

    fn walk<B: Fn(T::Native, T::Native) -> bool>(
        &mut self,
        group_indices: &[usize],
        numbers: &[T::Native],
        valid: Option<&NullBuffer>,
        better: &B,
    ) {
        match valid {
            Some(valid) => {
                for row in valid.valid_indices() {
                    self.offer(group_indices[row], numbers[row], better);
                }
            }
            None => {
                for (group, value) in group_indices.iter().copied().zip(numbers.iter().copied()) {
                    self.offer(group, value, better);
                }
            }
        }
    }

    fn offer<B: Fn(T::Native, T::Native) -> bool>(
        &mut self,
        group: usize,
        value: T::Native,
        better: &B,
    ) {
        self.seen.set_bit(group, true);
        if better(value, self.values[group]) {
            self.values[group] = value;
        }
    }

    fn emit(&mut self, emit_to: EmitTo, leave: fn(T::Native) -> T::Native) -> Result<ArrayRef> {
        let values: Vec<T::Native> = emit_to
            .take_needed(&mut self.values)
            .into_iter()
            .map(leave)
            .collect();
        let seen = self.seen.finish();
        let kept = values.len().min(seen.len());
        self.seen
            .append_buffer(&seen.slice(kept, seen.len() - kept));
        Ok(Arc::new(
            PrimitiveArray::<T>::try_new(
                values.into(),
                Some(NullBuffer::new(seen.slice(0, kept))),
            )?
            .with_data_type(self.data_type.clone()),
        ))
    }
}

impl<T: ArrowPrimitiveType + Send> GroupsAccumulator for FloatExtremeGroups<T>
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
        self.emit(emit_to, SparkFloat::canonical)
    }

    fn state(&mut self, emit_to: EmitTo) -> Result<Vec<ArrayRef>> {
        Ok(vec![self.emit(emit_to, |value| value)?])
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
            + self.values.capacity() * std::mem::size_of::<T::Native>()
            + self.seen.capacity() / 8
    }
}

#[derive(Debug)]
struct FloatExtremeFrame<T: ArrowPrimitiveType + std::fmt::Debug> {
    kind: Kind,
    reversed: bool,
    data_type: DataType,
    window: VecDeque<(u64, T::Native)>,
    pushed: u64,
    popped: u64,
}

impl<T: ArrowPrimitiveType + std::fmt::Debug> FloatExtremeFrame<T>
where
    T::Native: SparkFloat,
{
    fn new(kind: Kind, reversed: bool, data_type: DataType) -> Self {
        Self {
            kind,
            reversed,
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
                .is_some_and(|(_, last)| self.kind.replaces(self.reversed, value, *last))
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
        Ok(vec![<T::Native as SparkFloat>::scalar(
            self.window.front().map(|(_, value)| *value),
        )])
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        Ok(<T::Native as SparkFloat>::scalar(
            self.window.front().map(|(_, value)| value.canonical()),
        ))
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

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::Float64Array;

    fn bits(array: &ArrayRef) -> Vec<Option<u64>> {
        array
            .as_primitive::<Float64Type>()
            .iter()
            .map(|value| value.map(f64::to_bits))
            .collect()
    }

    fn column(values: impl Iterator<Item = Option<f64>>) -> ArrayRef {
        Arc::new(Float64Array::from(values.collect::<Vec<_>>()))
    }

    fn answered(accumulator: &mut dyn Accumulator) -> Result<Option<u64>> {
        match accumulator.evaluate()? {
            ScalarValue::Float64(value) => Ok(value.map(f64::to_bits)),
            other => datafusion::common::internal_err!("{other:?}"),
        }
    }

    #[test]
    fn a_reversed_extreme_fed_a_frame_backwards_answers_the_value_spark_meets_first() -> Result<()>
    {
        let rows = [
            Some(0.0),
            Some(-0.0),
            Some(0.0),
            None,
            Some(-0.0),
            Some(f64::NAN),
        ];
        for kind in [Kind::Min, Kind::Max] {
            for start in 0..rows.len() {
                for end in start + 1..=rows.len() {
                    let backward = || column(rows[start..end].iter().rev().copied());
                    let mut forward =
                        FloatExtreme::<Float64Type>::new(kind, false, DataType::Float64);
                    forward.update_batch(&[column(rows[start..end].iter().copied())])?;
                    let expected = answered(&mut forward)?;
                    let mut plain = FloatExtreme::<Float64Type>::new(kind, true, DataType::Float64);
                    plain.update_batch(&[backward()])?;
                    let mut frame =
                        FloatExtremeFrame::<Float64Type>::new(kind, true, DataType::Float64);
                    let passed = column(rows[end..].iter().rev().copied());
                    frame.update_batch(&[Arc::clone(&passed)])?;
                    frame.update_batch(&[backward()])?;
                    frame.retract_batch(&[passed])?;
                    let mut grouped =
                        FloatExtremeGroups::<Float64Type>::new(kind, true, DataType::Float64);
                    grouped.update_batch(&[backward()], &vec![0; end - start], None, 1)?;
                    let found = [
                        answered(&mut plain)?,
                        answered(&mut frame)?,
                        bits(&grouped.evaluate(EmitTo::All)?)[0],
                    ];
                    assert_eq!(found, [expected; 3], "{kind:?} over rows {start}..{end}");
                }
            }
        }
        Ok(())
    }

    #[test]
    fn a_batch_without_nan_is_walked_by_plain_comparisons_to_spark_s_answer() -> Result<()> {
        let batches: [Vec<Option<f64>>; 3] = [
            vec![
                Some(f64::NAN),
                Some(1.0),
                None,
                Some(-0.0),
                Some(2.0),
                Some(f64::NAN),
            ],
            vec![
                Some(3.0),
                Some(-0.0),
                Some(0.0),
                Some(-4.0),
                None,
                Some(0.0),
            ],
            vec![
                Some(0.0),
                Some(0.0),
                Some(-0.0),
                Some(f64::NEG_INFINITY),
                Some(-0.0),
                Some(5.0),
            ],
        ];
        let groups = [0, 1, 2, 3, 4, 5];
        for kind in [Kind::Min, Kind::Max] {
            for reversed in [false, true] {
                let mut expected: Vec<Option<f64>> = vec![None; groups.len()];
                let mut grouped =
                    FloatExtremeGroups::<Float64Type>::new(kind, reversed, DataType::Float64);
                let mut singles: Vec<FloatExtreme<Float64Type>> = groups
                    .iter()
                    .map(|_| FloatExtreme::new(kind, reversed, DataType::Float64))
                    .collect();
                for batch in &batches {
                    for (group, value) in groups.iter().zip(batch) {
                        let Some(value) = *value else {
                            continue;
                        };
                        if expected[*group].is_none_or(|held| kind.replaces(reversed, value, held))
                        {
                            expected[*group] = Some(value);
                        }
                    }
                    grouped.update_batch(&[column(batch.iter().copied())], &groups, None, 6)?;
                    for (single, value) in singles.iter_mut().zip(batch) {
                        single.update_batch(&[column(std::iter::once(*value))])?;
                    }
                }
                let wanted: Vec<Option<u64>> = expected
                    .iter()
                    .map(|value| value.map(|value| value.canonical().to_bits()))
                    .collect();
                let case = format!("{kind:?}, reversed {reversed}");
                assert_eq!(bits(&grouped.evaluate(EmitTo::All)?), wanted, "{case}");
                let alone = singles
                    .iter_mut()
                    .map(|single| answered(single))
                    .collect::<Result<Vec<_>>>()?;
                assert_eq!(alone, wanted, "{case}");
            }
        }
        Ok(())
    }

    #[test]
    fn grouped_float_extremes_keep_spark_order_across_partial_emits() -> Result<()> {
        let payload = f64::from_bits(0x7ff0_0000_0000_0001);
        let values: ArrayRef = Arc::new(Float64Array::from(vec![
            Some(f64::NEG_INFINITY),
            Some(-0.0),
            Some(payload),
            None,
            Some(0.0),
            Some(1.5),
            Some(f64::NAN),
            Some(2.5),
        ]));
        let groups = [0, 1, 2, 3, 1, 4, 4, 4];
        let filter = BooleanArray::from(vec![true, true, true, true, true, true, true, false]);
        let mut max = FloatExtremeGroups::<Float64Type>::new(Kind::Max, false, DataType::Float64);
        max.update_batch(&[Arc::clone(&values)], &groups, Some(&filter), 5)?;
        let first = max.evaluate(EmitTo::First(2))?;
        let rest = max.evaluate(EmitTo::All)?;
        assert_eq!(
            bits(&first),
            vec![
                Some(f64::NEG_INFINITY.to_bits()),
                Some((-0.0_f64).to_bits())
            ]
        );
        assert_eq!(
            bits(&rest),
            vec![Some(f64::NAN.to_bits()), None, Some(f64::NAN.to_bits())]
        );
        let mut min = FloatExtremeGroups::<Float64Type>::new(Kind::Min, false, DataType::Float64);
        min.update_batch(&[values], &groups, Some(&filter), 5)?;
        let state = min.state(EmitTo::All)?;
        min.merge_batch(&state, &[0, 1, 2, 3, 4], None, 5)?;
        assert_eq!(
            bits(&min.evaluate(EmitTo::All)?),
            vec![
                Some(f64::NEG_INFINITY.to_bits()),
                Some((-0.0_f64).to_bits()),
                Some(f64::NAN.to_bits()),
                None,
                Some(1.5_f64.to_bits()),
            ]
        );
        Ok(())
    }
}
