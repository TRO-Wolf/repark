use std::collections::VecDeque;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray};
use arrow::compute::cast;
use arrow::datatypes::{DataType, Field, FieldRef, Float64Type};
use datafusion::common::{Result, ScalarValue};
use datafusion::functions_aggregate::correlation::corr_udaf;
use datafusion::functions_aggregate::regr::regr_r2_udaf;
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::utils::format_state_name;
use datafusion::logical_expr::{Accumulator, AggregateUDF, AggregateUDFImpl, Signature};

#[must_use]
pub fn corr_spark_udaf() -> Arc<AggregateUDF> {
    Arc::new(AggregateUDF::new_from_impl(SparkPearson {
        kind: Kind::Corr,
        inner: corr_udaf(),
    }))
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

    fn accumulator(&self, _acc_args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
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

    fn evaluate(&self, kind: Kind) -> Option<f64> {
        let corr = || {
            let divisor = (self.x_mk * self.y_mk).sqrt();
            (divisor != 0.0).then(|| self.ck / divisor)
        };
        match kind {
            Kind::Corr => {
                if self.n < 2.0 {
                    None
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
        }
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
    Ok(cast(array, &DataType::Float64)?)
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
        let columns = states
            .iter()
            .map(float_column)
            .collect::<Result<Vec<_>>>()?;
        let columns: Vec<_> = columns
            .iter()
            .map(AsArray::as_primitive::<Float64Type>)
            .collect();
        for index in 0..columns[0].len() {
            if columns.iter().any(|column| column.is_null(index)) {
                continue;
            }
            let part = Moments {
                n: columns[0].value(index),
                x_avg: columns[1].value(index),
                y_avg: columns[2].value(index),
                ck: columns[3].value(index),
                x_mk: columns[4].value(index),
                y_mk: columns[5].value(index),
            };
            self.moments.merge(&part);
        }
        Ok(())
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(self.moments.state())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        Ok(result(self.moments.evaluate(self.kind)))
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
        Ok(result(self.frame_moments().evaluate(self.kind)))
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
