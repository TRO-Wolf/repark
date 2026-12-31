use std::collections::VecDeque;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, BooleanArray, Float64Array, PrimitiveArray};
use arrow::compute::cast;
use arrow::datatypes::{DataType, Field, FieldRef, Float64Type};
use datafusion::common::{Result, ScalarValue};
use datafusion::functions_aggregate::correlation::corr_udaf;
use datafusion::functions_aggregate::regr::regr_r2_udaf;
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::utils::format_state_name;
use datafusion::logical_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, EmitTo, GroupsAccumulator, Signature,
};

use super::spark_extreme::SparkFloat;

#[must_use]
pub fn corr_spark_udaf() -> Arc<AggregateUDF> {
    Arc::new(AggregateUDF::new_from_impl(SparkPearson {
        kind: Kind::CorrAnsi,
        inner: corr_udaf(),
    }))
}

pub(super) fn legacy(func: &Arc<AggregateUDF>) -> Option<Arc<AggregateUDF>> {
    let pearson = func.inner().downcast_ref::<SparkPearson>()?;
    (pearson.kind == Kind::CorrAnsi).then(|| {
        Arc::new(AggregateUDF::new_from_impl(SparkPearson {
            kind: Kind::Corr,
            inner: Arc::clone(&pearson.inner),
        }))
    })
}

#[must_use]
pub fn regr_r2_spark_udaf() -> Arc<AggregateUDF> {
    Arc::new(AggregateUDF::new_from_impl(SparkPearson {
        kind: Kind::RegrR2,
        inner: regr_r2_udaf(),
    }))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Kind {
    Corr,
    CorrAnsi,
    RegrR2,
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct SparkPearson {
    kind: Kind,
    inner: Arc<AggregateUDF>,
}

const STATE_NAMES: [&str; 6] = ["n", "x_avg", "y_avg", "ck", "x_mk", "y_mk"];

impl AggregateUDFImpl for SparkPearson {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn aliases(&self) -> &[String] {
        self.inner.aliases()
    }

    fn signature(&self) -> &Signature {
        self.inner.signature()
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Float64)
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        if args.is_distinct {
            return Ok(super::spark_distinct::state_fields(&args));
        }
        Ok(STATE_NAMES
            .iter()
            .map(|part| {
                Arc::new(Field::new(
                    format_state_name(args.name, part),
                    DataType::Float64,
                    true,
                ))
            })
            .collect())
    }

    fn accumulator(&self, acc_args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        if acc_args.is_distinct {
            let plain = Arc::new(AggregateUDF::new_from_impl(Self {
                kind: self.kind,
                inner: Arc::clone(&self.inner),
            }));
            return super::spark_distinct::accumulator(plain, &acc_args);
        }
        Ok(Box::new(PearsonAccumulator {
            kind: self.kind,
            moments: Moments::default(),
        }))
    }

    fn create_sliding_accumulator(&self, _args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        Ok(Box::new(PearsonFrame {
            kind: self.kind,
            rows: VecDeque::new(),
        }))
    }

    fn groups_accumulator_supported(&self, args: AccumulatorArgs) -> bool {
        !args.is_distinct
    }

    fn create_groups_accumulator(
        &self,
        _args: AccumulatorArgs,
    ) -> Result<Box<dyn GroupsAccumulator>> {
        Ok(Box::new(PearsonGroups {
            kind: self.kind,
            moments: Vec::new(),
        }))
    }
}

#[derive(Debug, Default, Clone, Copy)]
struct Moments {
    n: f64,
    x_avg: f64,
    y_avg: f64,
    ck: f64,
    x_mk: f64,
    y_mk: f64,
}

impl Moments {
    fn update(&mut self, x: f64, y: f64) {
        let n = self.n + 1.0;
        let dx = x - self.x_avg;
        let x_step = dx / n;
        let dy = y - self.y_avg;
        let y_step = dy / n;
        let x_avg = self.x_avg + x_step;
        let y_avg = self.y_avg + y_step;
        self.ck += dx * (y - y_avg);
        self.x_mk += dx * (x - x_avg);
        self.y_mk += dy * (y - y_avg);
        self.n = n;
        self.x_avg = x_avg;
        self.y_avg = y_avg;
    }

    fn merge(&mut self, right: &Self) {
        let n1 = self.n;
        let n2 = right.n;
        let n = n1 + n2;
        let dx = right.x_avg - self.x_avg;
        let x_step = if n == 0.0 { 0.0 } else { dx / n };
        let dy = right.y_avg - self.y_avg;
        let y_step = if n == 0.0 { 0.0 } else { dy / n };
        self.x_avg += x_step * n2;
        self.y_avg += y_step * n2;
        self.ck = self.ck + right.ck + dx * y_step * n1 * n2;
        self.x_mk = self.x_mk + right.x_mk + dx * x_step * n1 * n2;
        self.y_mk = self.y_mk + right.y_mk + dy * y_step * n1 * n2;
        self.n = n;
    }

    fn evaluate(&self, kind: Kind) -> Result<Option<f64>> {
        let divisor = (self.x_mk * self.y_mk).sqrt();
        let corr = || (divisor != 0.0).then(|| self.ck / divisor);
        let answer = match kind {
            Kind::Corr | Kind::CorrAnsi => {
                if self.n < 2.0 {
                    None
                } else if kind == Kind::CorrAnsi && divisor == 0.0 {
                    return Err(crate::ansi::divide_by_zero_error());
                } else {
                    corr()
                }
            }
            Kind::RegrR2 => {
                if self.y_mk == 0.0 {
                    None
                } else if self.x_mk == 0.0 {
                    Some(1.0)
                } else {
                    corr().map(|c| c * c)
                }
            }
        };
        Ok(answer.map(SparkFloat::canonical))
    }

    fn state(&self) -> Vec<ScalarValue> {
        [
            self.n, self.x_avg, self.y_avg, self.ck, self.x_mk, self.y_mk,
        ]
        .into_iter()
        .map(|value| ScalarValue::Float64(Some(value)))
        .collect()
    }
}

fn float_column(array: &ArrayRef) -> Result<ArrayRef> {
    if array.data_type() == &DataType::Float64 {
        Ok(Arc::clone(array))
    } else {
        Ok(cast(array, &DataType::Float64)?)
    }
}

fn for_each_pair(values: &[ArrayRef], mut visit: impl FnMut(f64, f64)) -> Result<()> {
    let left = float_column(&values[0])?;
    let right = float_column(&values[1])?;
    let left = left.as_primitive::<Float64Type>();
    let right = right.as_primitive::<Float64Type>();
    for index in 0..left.len() {
        if left.is_valid(index) && right.is_valid(index) {
            visit(left.value(index), right.value(index));
        }
    }
    Ok(())
}

fn result(value: Option<f64>) -> ScalarValue {
    ScalarValue::Float64(value)
}

fn state_columns(states: &[ArrayRef]) -> Result<Vec<ArrayRef>> {
    states.iter().map(float_column).collect()
}

fn state_row(columns: &[&PrimitiveArray<Float64Type>], index: usize) -> Option<Moments> {
    if columns.iter().any(|column| column.is_null(index)) {
        return None;
    }
    Some(Moments {
        n: columns[0].value(index),
        x_avg: columns[1].value(index),
        y_avg: columns[2].value(index),
        ck: columns[3].value(index),
        x_mk: columns[4].value(index),
        y_mk: columns[5].value(index),
    })
}

fn selected(opt_filter: Option<&BooleanArray>, row: usize) -> bool {
    opt_filter.is_none_or(|filter| filter.is_valid(row) && filter.value(row))
}

#[derive(Debug)]
struct PearsonAccumulator {
    kind: Kind,
    moments: Moments,
}

impl Accumulator for PearsonAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        for_each_pair(values, |x, y| self.moments.update(x, y))
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let columns = state_columns(states)?;
        let columns: Vec<_> = columns
            .iter()
            .map(AsArray::as_primitive::<Float64Type>)
            .collect();
        for index in 0..columns[0].len() {
            if let Some(part) = state_row(&columns, index) {
                self.moments.merge(&part);
            }
        }
        Ok(())
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(self.moments.state())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        Ok(result(self.moments.evaluate(self.kind)?))
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self)
    }
}

#[derive(Debug)]
struct PearsonFrame {
    kind: Kind,
    rows: VecDeque<(f64, f64)>,
}

impl Accumulator for PearsonFrame {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        for_each_pair(values, |x, y| self.rows.push_back((x, y)))
    }

    fn retract_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        for_each_pair(values, |_, _| {
            self.rows.pop_front();
        })
    }

    fn supports_retract_batch(&self) -> bool {
        true
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        datafusion::common::internal_err!(
            "a window frame of {} rows takes no partial state ({} columns)",
            self.rows.len(),
            states.len()
        )
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(self.frame_moments().state())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        Ok(result(self.frame_moments().evaluate(self.kind)?))
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self) + self.rows.capacity() * std::mem::size_of::<(f64, f64)>()
    }
}

impl PearsonFrame {
    fn frame_moments(&self) -> Moments {
        let mut moments = Moments::default();
        for (x, y) in &self.rows {
            moments.update(*x, *y);
        }
        moments
    }
}

#[derive(Debug)]
struct PearsonGroups {
    kind: Kind,
    moments: Vec<Moments>,
}

impl GroupsAccumulator for PearsonGroups {
    fn update_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        opt_filter: Option<&BooleanArray>,
        total_num_groups: usize,
    ) -> Result<()> {
        self.moments.resize(total_num_groups, Moments::default());
        let left = float_column(&values[0])?;
        let right = float_column(&values[1])?;
        let left = left.as_primitive::<Float64Type>();
        let right = right.as_primitive::<Float64Type>();
        for (row, group) in group_indices.iter().copied().enumerate() {
            if selected(opt_filter, row) && left.is_valid(row) && right.is_valid(row) {
                self.moments[group].update(left.value(row), right.value(row));
            }
        }
        Ok(())
    }

    fn evaluate(&mut self, emit_to: EmitTo) -> Result<ArrayRef> {
        let taken = emit_to.take_needed(&mut self.moments);
        let answers = taken
            .iter()
            .map(|moments| moments.evaluate(self.kind))
            .collect::<Result<Vec<_>>>()?;
        Ok(Arc::new(Float64Array::from(answers)))
    }

    fn state(&mut self, emit_to: EmitTo) -> Result<Vec<ArrayRef>> {
        let taken = emit_to.take_needed(&mut self.moments);
        let parts: [fn(&Moments) -> f64; 6] = [
            |moments| moments.n,
            |moments| moments.x_avg,
            |moments| moments.y_avg,
            |moments| moments.ck,
            |moments| moments.x_mk,
            |moments| moments.y_mk,
        ];
        Ok(parts
            .iter()
            .map(|part| {
                Arc::new(
                    taken
                        .iter()
                        .map(|moments| Some(part(moments)))
                        .collect::<Float64Array>(),
                ) as ArrayRef
            })
            .collect())
    }

    fn merge_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        opt_filter: Option<&BooleanArray>,
        total_num_groups: usize,
    ) -> Result<()> {
        self.moments.resize(total_num_groups, Moments::default());
        let columns = state_columns(values)?;
        let columns: Vec<_> = columns
            .iter()
            .map(AsArray::as_primitive::<Float64Type>)
            .collect();
        for (row, group) in group_indices.iter().copied().enumerate() {
            if !selected(opt_filter, row) {
                continue;
            }
            if let Some(part) = state_row(&columns, row) {
                self.moments[group].merge(&part);
            }
        }
        Ok(())
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self) + self.moments.capacity() * std::mem::size_of::<Moments>()
    }
}
