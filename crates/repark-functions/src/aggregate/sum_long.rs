use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, BooleanArray, Int64Array, PrimitiveArray};
use arrow::buffer::NullBuffer;
use arrow::datatypes::{ArrowPrimitiveType, DataType, Decimal128Type, Int64Type};
use datafusion::common::utils::SingleRowListArrayBuilder;
use datafusion::common::{DataFusionError, HashSet, Result, ScalarValue, exec_err};
use datafusion::logical_expr::{Accumulator, EmitTo, GroupsAccumulator};

use crate::avg_groups::{check_emitted, filtered_nulls};
use crate::groups_null_state::GroupNullState;

pub(crate) const EXACT: DataType = DataType::Decimal128(38, 0);

fn long_overflow_error() -> DataFusionError {
    DataFusionError::Execution(
        "[ARITHMETIC_OVERFLOW] long overflow. Use 'try_add' to tolerate overflow and return NULL \
         instead. If necessary set \"spark.sql.ansi.enabled\" to \"false\" to bypass this error. \
         SQLSTATE: 22003"
            .to_string(),
    )
}

fn fitted(total: i128) -> Result<i64> {
    i64::try_from(total).map_err(|_| long_overflow_error())
}

fn first<'a, T: ArrowPrimitiveType>(
    arrays: &'a [ArrayRef],
    what: &str,
) -> Result<&'a PrimitiveArray<T>> {
    let Some(array) = arrays
        .first()
        .and_then(|array| array.as_primitive_opt::<T>())
    else {
        return exec_err!("sum {what}: one {} array expected", T::DATA_TYPE);
    };
    Ok(array)
}

fn exact_total(values: &Int64Array) -> i128 {
    if values.null_count() > 0 {
        return values.iter().flatten().map(i128::from).sum();
    }
    values
        .values()
        .chunks(1 << 31)
        .map(|chunk| {
            let high: i64 = chunk.iter().map(|value| value >> 32).sum();
            let low: i64 = chunk.iter().map(|value| value & 0xFFFF_FFFF).sum();
            (i128::from(high) << 32) + i128::from(low)
        })
        .sum()
}

fn exact_array(sums: Vec<i128>, nulls: Option<NullBuffer>) -> ArrayRef {
    Arc::new(PrimitiveArray::<Decimal128Type>::new(sums.into(), nulls).with_data_type(EXACT))
}

#[derive(Debug, Default)]
pub(crate) struct LongSum {
    total: i128,
    rows: u64,
}

impl Accumulator for LongSum {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let values = first::<Int64Type>(values, "update")?;
        self.rows += (values.len() - values.null_count()) as u64;
        self.total += exact_total(values);
        Ok(())
    }

    fn retract_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let values = first::<Int64Type>(values, "retract")?;
        let rows = (values.len() - values.null_count()) as u64;
        self.rows = self.rows.saturating_sub(rows);
        self.total -= exact_total(values);
        Ok(())
    }

    fn supports_retract_batch(&self) -> bool {
        true
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        for partial in first::<Decimal128Type>(states, "merge")?.iter().flatten() {
            self.rows += 1;
            self.total += partial;
        }
        Ok(())
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let total = (self.rows > 0).then_some(self.total);
        Ok(vec![ScalarValue::Decimal128(total, 38, 0)])
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        let value = if self.rows == 0 {
            None
        } else {
            Some(fitted(self.total)?)
        };
        Ok(ScalarValue::Int64(value))
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self)
    }
}

#[derive(Debug, Default)]
pub(crate) struct LongSumDistinct {
    values: HashSet<i64>,
}

impl Accumulator for LongSumDistinct {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let values = first::<Int64Type>(values, "distinct update")?;
        self.values.extend(values.iter().flatten());
        Ok(())
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let Some(lists) = states.first().and_then(|array| array.as_list_opt::<i32>()) else {
            return exec_err!("sum distinct merge: one list state expected");
        };
        for list in lists.iter().flatten() {
            self.values.extend(
                first::<Int64Type>(&[list], "distinct merge")?
                    .iter()
                    .flatten(),
            );
        }
        Ok(())
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let values = Int64Array::from_iter_values(self.values.iter().copied());
        Ok(vec![
            SingleRowListArrayBuilder::new(Arc::new(values)).build_list_scalar(),
        ])
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        if self.values.is_empty() {
            return Ok(ScalarValue::Int64(None));
        }
        let total = self.values.iter().copied().map(i128::from).sum();
        Ok(ScalarValue::Int64(Some(fitted(total)?)))
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self) + self.values.capacity() * std::mem::size_of::<i64>()
    }
}

pub(crate) struct LongSumGroups {
    sums: Vec<i128>,
    null_state: GroupNullState,
}

impl LongSumGroups {
    pub(crate) fn new() -> Self {
        Self {
            sums: Vec::new(),
            null_state: GroupNullState::new(),
        }
    }

    fn fold<T: ArrowPrimitiveType + Send>(
        &mut self,
        values: &PrimitiveArray<T>,
        group_indices: &[usize],
        opt_filter: Option<&BooleanArray>,
        total_num_groups: usize,
    ) -> Result<()>
    where
        i128: From<T::Native>,
    {
        self.sums.resize(total_num_groups, 0);
        let sums = &mut self.sums;
        self.null_state.accumulate(
            group_indices,
            values,
            opt_filter,
            total_num_groups,
            |group_index, value| sums[group_index] += i128::from(value),
        )
    }

    fn taken(&mut self, emit_to: EmitTo) -> Result<(Vec<i128>, Option<NullBuffer>)> {
        let nulls = self.null_state.build(emit_to)?;
        let sums = emit_to.take_needed(&mut self.sums);
        check_emitted(sums.len(), sums.len(), nulls.as_ref())?;
        Ok((sums, nulls))
    }
}

impl GroupsAccumulator for LongSumGroups {
    fn update_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        opt_filter: Option<&BooleanArray>,
        total_num_groups: usize,
    ) -> Result<()> {
        let values = first::<Int64Type>(values, "groups update")?;
        self.fold(values, group_indices, opt_filter, total_num_groups)
    }

    fn merge_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        opt_filter: Option<&BooleanArray>,
        total_num_groups: usize,
    ) -> Result<()> {
        let partials = first::<Decimal128Type>(values, "groups merge")?;
        self.fold(partials, group_indices, opt_filter, total_num_groups)
    }

    fn evaluate(&mut self, emit_to: EmitTo) -> Result<ArrayRef> {
        let (sums, nulls) = self.taken(emit_to)?;
        let sums = sums.into_iter().map(fitted).collect::<Result<Vec<i64>>>()?;
        Ok(Arc::new(Int64Array::new(sums.into(), nulls)))
    }

    fn state(&mut self, emit_to: EmitTo) -> Result<Vec<ArrayRef>> {
        let (sums, nulls) = self.taken(emit_to)?;
        Ok(vec![exact_array(sums, nulls)])
    }

    fn convert_to_state(
        &self,
        values: &[ArrayRef],
        opt_filter: Option<&BooleanArray>,
    ) -> Result<Vec<ArrayRef>> {
        let values = first::<Int64Type>(values, "groups convert")?;
        let sums = values.values().iter().map(|value| i128::from(*value));
        Ok(vec![exact_array(
            sums.collect(),
            filtered_nulls(opt_filter, values),
        )])
    }

    fn supports_convert_to_state(&self) -> bool {
        true
    }

    fn size(&self) -> usize {
        self.sums.capacity() * std::mem::size_of::<i128>() + self.null_state.size()
    }
}

#[cfg(test)]
mod tests;
