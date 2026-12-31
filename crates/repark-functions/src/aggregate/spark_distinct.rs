use std::cmp::Ordering;
use std::collections::HashSet;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, Float64Array, PrimitiveArray};
use arrow::datatypes::{DataType, Field, FieldRef, Float32Type, Float64Type, Schema};
use datafusion::common::utils::SingleRowListArrayBuilder;
use datafusion::common::{Result, ScalarValue, internal_datafusion_err, plan_err};
use datafusion::logical_expr::function::{
    AccumulatorArgs, AggregateFunctionSimplification, StateFieldsArgs,
};
use datafusion::logical_expr::utils::{AggregateOrderSensitivity, format_state_name};
use datafusion::logical_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, Documentation, GroupsAccumulator, ReversedUDAF,
    SetMonotonicity, Signature, StatisticsArgs,
};
use datafusion::physical_expr::{PhysicalExpr, PhysicalSortExpr};

pub(crate) fn state_fields(args: &StateFieldsArgs) -> Vec<FieldRef> {
    args.input_fields
        .iter()
        .enumerate()
        .map(|(index, field)| {
            Arc::new(Field::new(
                format_state_name(args.name, &format!("distinct_{index}")),
                DataType::List(Arc::new(Field::new_list_field(
                    field.data_type().clone(),
                    true,
                ))),
                true,
            ))
        })
        .collect()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Key {
    Rows,
    First,
    Second,
    Refused,
}

impl Key {
    fn of(name: &str) -> Self {
        match name {
            "regr_avgx" | "regr_sxx" => Self::Second,
            "regr_avgy" | "regr_syy" => Self::First,
            "nth_value" => Self::Refused,
            _ => Self::Rows,
        }
    }
}

pub(crate) fn accumulator(
    udaf: Arc<AggregateUDF>,
    args: &AccumulatorArgs,
) -> Result<Box<dyn Accumulator>> {
    keyed(udaf, args, Key::Rows)
}

fn keyed(
    udaf: Arc<AggregateUDF>,
    args: &AccumulatorArgs,
    key: Key,
) -> Result<Box<dyn Accumulator>> {
    if key == Key::Refused {
        return refused(udaf.name());
    }
    let doubles = args
        .expr_fields
        .iter()
        .all(|field| field.data_type() == &DataType::Float64)
        && (args.expr_fields.len() == 2 || (args.expr_fields.len() == 1 && key == Key::Rows));
    Ok(Box::new(DistinctRows {
        udaf,
        key,
        schema: args.schema.clone(),
        exprs: args.exprs.to_vec(),
        expr_fields: args.expr_fields.to_vec(),
        return_field: Arc::clone(&args.return_field),
        order_bys: args.order_bys.to_vec(),
        name: args.name.to_string(),
        ignore_nulls: args.ignore_nulls,
        is_reversed: args.is_reversed,
        seen: HashSet::new(),
        pairs: doubles.then(Pairs::default),
        bytes: 0,
    }))
}

type Pair = [Option<u64>; 2];

type Pairs = datafusion::common::HashSet<Pair>;

fn bits(column: Option<&&Float64Array>, row: usize) -> Option<u64> {
    column
        .filter(|column| column.is_valid(row))
        .map(|column| column.value(row).to_bits())
}

fn pair_column(pairs: &[Pair], index: usize) -> Float64Array {
    pairs
        .iter()
        .map(|pair| pair[index].map(f64::from_bits))
        .collect()
}

fn pair_order(left: &Pair, right: &Pair) -> Ordering {
    left.iter()
        .zip(right)
        .map(|(left, right)| match (left, right) {
            (Some(left), Some(right)) => f64::from_bits(*left).total_cmp(&f64::from_bits(*right)),
            (left, right) => left.is_some().cmp(&right.is_some()),
        })
        .find(|order| order.is_ne())
        .unwrap_or(Ordering::Equal)
}

fn normalized(array: &ArrayRef) -> ArrayRef {
    match array.data_type() {
        DataType::Float64 => {
            let floats: PrimitiveArray<Float64Type> =
                array.as_primitive::<Float64Type>().unary(|value| {
                    if value == 0.0 {
                        0.0
                    } else if value.is_nan() {
                        f64::NAN
                    } else {
                        value
                    }
                });
            Arc::new(floats)
        }
        DataType::Float32 => {
            let floats: PrimitiveArray<Float32Type> =
                array.as_primitive::<Float32Type>().unary(|value| {
                    if value == 0.0 {
                        0.0
                    } else if value.is_nan() {
                        f32::NAN
                    } else {
                        value
                    }
                });
            Arc::new(floats)
        }
        _ => Arc::clone(array),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Formula {
    Inner,
    Mean,
    SquaredDeviations,
    PopulationVariance,
    SampleVariance,
    PopulationDeviation,
    SampleDeviation,
}

impl Formula {
    fn of(name: &str) -> Self {
        match name {
            "regr_avgx" | "regr_avgy" => Self::Mean,
            "regr_sxx" | "regr_syy" => Self::SquaredDeviations,
            "var_pop" => Self::PopulationVariance,
            "var" => Self::SampleVariance,
            "stddev_pop" => Self::PopulationDeviation,
            "stddev" => Self::SampleDeviation,
            _ => Self::Inner,
        }
    }

    fn answer(self, values: &[f64]) -> Option<f64> {
        if values.is_empty() {
            return None;
        }
        if self == Self::Mean {
            let (sum, rows) = values
                .iter()
                .fold((0.0, 0.0), |(sum, rows), value| (sum + value, rows + 1.0));
            return Some(sum / rows);
        }
        let mut partial = SparkMoments::default();
        for value in values {
            partial.update(*value);
        }
        let moments = SparkMoments::default().merge(partial);
        let (rows, squares) = (moments.rows, moments.squares);
        match self {
            Self::SquaredDeviations => Some(squares),
            Self::PopulationVariance => Some(squares / rows),
            Self::PopulationDeviation => Some((squares / rows).sqrt()),
            Self::SampleVariance if rows > 1.0 => Some(squares / (rows - 1.0)),
            Self::SampleDeviation if rows > 1.0 => Some((squares / (rows - 1.0)).sqrt()),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, Default)]
struct SparkMoments {
    rows: f64,
    mean: f64,
    squares: f64,
}

impl SparkMoments {
    fn update(&mut self, value: f64) {
        let rows = self.rows + 1.0;
        let delta = value - self.mean;
        let step = delta / rows;
        self.mean += step;
        self.squares += delta * (delta - step);
        self.rows = rows;
    }

    fn merge(self, other: Self) -> Self {
        let rows = self.rows + other.rows;
        let delta = other.mean - self.mean;
        let step = if rows > 0.0 { delta / rows } else { 0.0 };
        Self {
            rows,
            mean: self.mean + step * other.rows,
            squares: self.squares + other.squares + delta * step * self.rows * other.rows,
        }
    }
}

fn refused<T>(name: &str) -> Result<T> {
    plan_err!(
        "[INVALID_SQL_SYNTAX.FUNCTION_WITH_UNSUPPORTED_SYNTAX] Invalid SQL syntax: The function \
         `{name}` does not support DISTINCT. SQLSTATE: 42000"
    )
}

#[derive(Debug)]
struct DistinctRows {
    udaf: Arc<AggregateUDF>,
    key: Key,
    schema: Schema,
    exprs: Vec<Arc<dyn PhysicalExpr>>,
    expr_fields: Vec<FieldRef>,
    return_field: FieldRef,
    order_bys: Vec<PhysicalSortExpr>,
    name: String,
    ignore_nulls: bool,
    is_reversed: bool,
    seen: HashSet<Vec<ScalarValue>>,
    pairs: Option<Pairs>,
    bytes: usize,
}

impl DistinctRows {
    fn inner(&self) -> Result<Box<dyn Accumulator>> {
        self.udaf.accumulator(AccumulatorArgs {
            return_field: Arc::clone(&self.return_field),
            schema: &self.schema,
            ignore_nulls: self.ignore_nulls,
            order_bys: &self.order_bys,
            is_reversed: self.is_reversed,
            name: &self.name,
            is_distinct: false,
            exprs: &self.exprs,
            expr_fields: &self.expr_fields,
        })
    }

    fn sorted(&self) -> Vec<&Vec<ScalarValue>> {
        let mut tuples: Vec<&Vec<ScalarValue>> = self.seen.iter().collect();
        tuples.sort_by(|left, right| left.partial_cmp(right).unwrap_or(std::cmp::Ordering::Equal));
        tuples
    }

    fn tuple(&self, columns: &[ArrayRef], row: usize) -> Result<Option<Vec<ScalarValue>>> {
        let side = match self.key {
            Key::First => 0,
            Key::Second => 1,
            Key::Rows | Key::Refused => {
                return columns
                    .iter()
                    .map(|column| ScalarValue::try_from_array(column, row))
                    .collect::<Result<Vec<_>>>()
                    .map(Some);
            }
        };
        if columns.iter().any(|column| column.is_null(row)) {
            return Ok(None);
        }
        let value = columns
            .get(side)
            .map(|column| ScalarValue::try_from_array(column, row))
            .ok_or_else(|| {
                internal_datafusion_err!("{} takes two arguments, got {}", self.name, columns.len())
            })??;
        columns
            .iter()
            .map(|column| value.cast_to(column.data_type()))
            .collect::<Result<Vec<_>>>()
            .map(Some)
    }

    fn insert_pairs(&mut self, columns: &[ArrayRef]) -> Result<()> {
        let doubles = columns
            .iter()
            .map(|column| {
                column.as_primitive_opt::<Float64Type>().ok_or_else(|| {
                    internal_datafusion_err!(
                        "{} keeps DISTINCT doubles, got {}",
                        self.name,
                        column.data_type()
                    )
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let side = match self.key {
            Key::First => Some(0),
            Key::Second => Some(1),
            Key::Rows | Key::Refused => None,
        };
        let Some(pairs) = self.pairs.as_mut() else {
            return Ok(());
        };
        let rows = doubles.first().map_or(0, Array::len);
        for row in 0..rows {
            let pair = match side {
                None => [bits(doubles.first(), row), bits(doubles.get(1), row)],
                Some(side) => {
                    if doubles.iter().any(|column| column.is_null(row)) {
                        continue;
                    }
                    let value = bits(doubles.get(side), row);
                    [value, value]
                }
            };
            pairs.insert(pair);
        }
        Ok(())
    }

    fn sorted_pairs(&self) -> Vec<Pair> {
        let mut pairs: Vec<Pair> = self
            .pairs
            .iter()
            .flat_map(|pairs| pairs.iter().copied())
            .collect();
        pairs.sort_by(pair_order);
        pairs
    }

    fn evaluate_pairs(&self) -> Result<ScalarValue> {
        let pairs = self.sorted_pairs();
        let formula = Formula::of(self.udaf.name());
        if formula != Formula::Inner && self.return_field.data_type() == &DataType::Float64 {
            let side = usize::from(self.key == Key::Second);
            let values: Vec<f64> = pairs
                .iter()
                .filter_map(|pair| pair[side].map(f64::from_bits))
                .collect();
            return Ok(ScalarValue::Float64(formula.answer(&values)));
        }
        let mut inner = self.inner()?;
        if !pairs.is_empty() {
            let columns: Vec<ArrayRef> = (0..self.expr_fields.len())
                .map(|index| Arc::new(pair_column(&pairs, index)) as ArrayRef)
                .collect();
            inner.update_batch(&columns)?;
        }
        inner.evaluate()
    }

    fn column(&self, tuples: &[&Vec<ScalarValue>], index: usize) -> Result<Vec<ScalarValue>> {
        tuples
            .iter()
            .map(|tuple| {
                tuple.get(index).cloned().ok_or_else(|| {
                    internal_datafusion_err!(
                        "{} keeps a DISTINCT row of {} values, wanted {}",
                        self.name,
                        tuple.len(),
                        index + 1
                    )
                })
            })
            .collect()
    }
}

impl Accumulator for DistinctRows {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let columns: Vec<ArrayRef> = values.iter().map(normalized).collect();
        if self.pairs.is_some() {
            return self.insert_pairs(&columns);
        }
        let rows = columns.first().map_or(0, Array::len);
        for row in 0..rows {
            let Some(tuple) = self.tuple(&columns, row)? else {
                continue;
            };
            if !self.seen.contains(&tuple) {
                self.bytes += tuple.iter().map(ScalarValue::size).sum::<usize>();
                self.seen.insert(tuple);
            }
        }
        Ok(())
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let lists = states
            .iter()
            .map(|state| {
                state.as_list_opt::<i32>().ok_or_else(|| {
                    internal_datafusion_err!(
                        "{} takes a DISTINCT state of lists, got {}",
                        self.name,
                        state.data_type()
                    )
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let rows = lists.first().map_or(0, Array::len);
        for row in 0..rows {
            if lists.iter().any(|list| list.is_null(row)) {
                continue;
            }
            let values: Vec<ArrayRef> = lists.iter().map(|list| list.value(row)).collect();
            if self.pairs.is_some() {
                self.insert_pairs(&values)?;
            } else {
                self.update_batch(&values)?;
            }
        }
        Ok(())
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        if let Some(pairs) = &self.pairs {
            let pairs: Vec<Pair> = pairs.iter().copied().collect();
            return Ok((0..self.expr_fields.len())
                .map(|index| {
                    SingleRowListArrayBuilder::new(Arc::new(pair_column(&pairs, index)))
                        .with_nullable(true)
                        .build_list_scalar()
                })
                .collect());
        }
        let tuples = self.sorted();
        self.expr_fields
            .iter()
            .enumerate()
            .map(|(index, field)| {
                let values = self.column(&tuples, index)?;
                Ok(ScalarValue::List(ScalarValue::new_list_nullable(
                    &values,
                    field.data_type(),
                )))
            })
            .collect()
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        if self.pairs.is_some() {
            return self.evaluate_pairs();
        }
        let tuples = self.sorted();
        let formula = Formula::of(self.udaf.name());
        if formula != Formula::Inner && self.return_field.data_type() == &DataType::Float64 {
            let side = usize::from(self.key == Key::Second);
            let values = self
                .column(&tuples, side)?
                .into_iter()
                .filter(|value| !value.is_null())
                .map(|value| match value.cast_to(&DataType::Float64)? {
                    ScalarValue::Float64(Some(value)) => Ok(value),
                    other => Err(internal_datafusion_err!(
                        "{} keeps a DISTINCT value that is not a DOUBLE: {other}",
                        self.name
                    )),
                })
                .collect::<Result<Vec<f64>>>()?;
            return Ok(ScalarValue::Float64(formula.answer(&values)));
        }
        let mut inner = self.inner()?;
        if !tuples.is_empty() {
            let columns = (0..self.expr_fields.len())
                .map(|index| ScalarValue::iter_to_array(self.column(&tuples, index)?))
                .collect::<Result<Vec<_>>>()?;
            inner.update_batch(&columns)?;
        }
        inner.evaluate()
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self)
            + self.bytes
            + self.seen.capacity() * std::mem::size_of::<Vec<ScalarValue>>()
            + self.pairs.as_ref().map_or(0, |pairs| {
                pairs.capacity() * (std::mem::size_of::<Pair>() + 1)
            })
    }
}

#[must_use]
pub fn spark_kernels() -> Vec<Arc<AggregateUDF>> {
    use datafusion::functions_aggregate::{
        approx_percentile_cont, covariance, regr, stddev, variance,
    };
    [
        covariance::covar_pop_udaf(),
        covariance::covar_samp_udaf(),
        regr::regr_avgx_udaf(),
        regr::regr_avgy_udaf(),
        regr::regr_intercept_udaf(),
        regr::regr_slope_udaf(),
        regr::regr_sxx_udaf(),
        regr::regr_sxy_udaf(),
        regr::regr_syy_udaf(),
        stddev::stddev_udaf(),
        stddev::stddev_pop_udaf(),
        variance::var_samp_udaf(),
        variance::var_pop_udaf(),
        approx_percentile_cont::approx_percentile_cont_udaf(),
        crate::percentile_approx::percentile_approx_udaf(),
        datafusion::functions_aggregate::nth_value::nth_value_udaf(),
    ]
    .into_iter()
    .map(honouring)
    .collect()
}

#[must_use]
pub fn honouring(inner: Arc<AggregateUDF>) -> Arc<AggregateUDF> {
    let key = Key::of(inner.name());
    Arc::new(AggregateUDF::new_from_impl(SparkDistinct { inner, key }))
}

pub(crate) fn engine_kernel(udaf: &AggregateUDF) -> Option<Arc<AggregateUDF>> {
    udaf.inner()
        .downcast_ref::<SparkDistinct>()
        .map(|wrapper| Arc::clone(&wrapper.inner))
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct SparkDistinct {
    inner: Arc<AggregateUDF>,
    key: Key,
}

impl AggregateUDFImpl for SparkDistinct {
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

    fn return_field(&self, arg_fields: &[FieldRef]) -> Result<FieldRef> {
        self.inner.return_field(arg_fields)
    }

    fn is_nullable(&self) -> bool {
        self.inner.is_nullable()
    }

    fn accumulator(&self, acc_args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        if acc_args.is_distinct {
            return keyed(Arc::clone(&self.inner), &acc_args, self.key);
        }
        self.inner.accumulator(acc_args)
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        if args.is_distinct && self.key == Key::Refused {
            return refused(self.inner.name());
        }
        if args.is_distinct {
            return Ok(state_fields(&args));
        }
        self.inner.state_fields(args)
    }

    fn groups_accumulator_supported(&self, args: AccumulatorArgs) -> bool {
        !args.is_distinct && self.inner.groups_accumulator_supported(args)
    }

    fn create_groups_accumulator(
        &self,
        args: AccumulatorArgs,
    ) -> Result<Box<dyn GroupsAccumulator>> {
        self.inner.create_groups_accumulator(args)
    }

    fn create_sliding_accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        if args.is_distinct {
            return keyed(Arc::clone(&self.inner), &args, self.key);
        }
        self.inner.create_sliding_accumulator(args)
    }

    fn order_sensitivity(&self) -> AggregateOrderSensitivity {
        self.inner.inner().order_sensitivity()
    }

    fn simplify(&self) -> Option<AggregateFunctionSimplification> {
        self.inner.simplify()
    }

    fn reverse_expr(&self) -> ReversedUDAF {
        match self.inner.reverse_udf() {
            ReversedUDAF::Reversed(reversed) => {
                ReversedUDAF::Reversed(Arc::new(AggregateUDF::new_from_impl(Self {
                    inner: reversed,
                    key: self.key,
                })))
            }
            other => other,
        }
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        self.inner.coerce_types(arg_types)
    }

    fn is_descending(&self) -> Option<bool> {
        self.inner.is_descending()
    }

    fn value_from_stats(&self, statistics_args: &StatisticsArgs) -> Option<ScalarValue> {
        self.inner.value_from_stats(statistics_args)
    }

    fn default_value(&self, data_type: &DataType) -> Result<ScalarValue> {
        self.inner.default_value(data_type)
    }

    fn supports_null_handling_clause(&self) -> bool {
        self.inner.inner().supports_null_handling_clause()
    }

    fn supports_within_group_clause(&self) -> bool {
        self.inner.inner().supports_within_group_clause()
    }

    fn documentation(&self) -> Option<&Documentation> {
        self.inner.documentation()
    }

    fn set_monotonicity(&self, data_type: &DataType) -> SetMonotonicity {
        self.inner.inner().set_monotonicity(data_type)
    }
}
