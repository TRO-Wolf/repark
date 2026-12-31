//! Aggregate UDF shims over `datafusion-spark` gaps.

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray};
use arrow::compute::{cast, sum};
use arrow::datatypes::{
    DECIMAL32_MAX_PRECISION, DECIMAL32_MAX_SCALE, DECIMAL64_MAX_PRECISION, DECIMAL64_MAX_SCALE,
    DECIMAL128_MAX_PRECISION, DECIMAL128_MAX_SCALE, DECIMAL256_MAX_PRECISION, DECIMAL256_MAX_SCALE,
    DataType, Decimal32Type, Decimal64Type, Decimal128Type, Decimal256Type, Field, FieldRef,
    Float64Type, Int64Type, IntervalUnit, TimeUnit,
};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::common::types::{NativeType, logical_float64};
use datafusion::common::{Result, ScalarValue, not_impl_err};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::utils::format_state_name;
use datafusion::logical_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, Coercion, Expr, GroupsAccumulator, LogicalPlan,
    ReversedUDAF, Signature, TypeSignature, TypeSignatureClass, Volatility,
    WindowFunctionDefinition,
};
use datafusion::optimizer::AnalyzerRule;

use crate::avg_decimal::DecimalAvgAccumulator;
use crate::avg_groups;

#[cfg(test)]
mod avg_tests;
pub mod collect_nulls;
#[cfg(test)]
mod collect_nulls_tests;
pub mod native_distinct;
pub mod spark_collect;
pub mod spark_distinct;
#[cfg(test)]
mod spark_distinct_tests;
pub mod spark_extreme;
#[cfg(test)]
mod spark_kernel_tests;
pub mod spark_pearson;
mod spark_sum;
mod sum_decimal;
mod sum_long;
#[cfg(test)]
mod sum_precision_tests;
#[cfg(test)]
mod sum_tests;

pub use crate::grouping::{grouping_id_udaf, grouping_udaf};

/// Register repark `avg` [`AggregateUDF`] instances after `datafusion-spark` (name overwrite).
#[must_use]
pub fn functions() -> Vec<Arc<AggregateUDF>> {
    let mut functions = vec![
        avg_udaf(),
        mean_udaf(),
        try_avg_udaf(),
        crate::count_if::count_if_udaf(),
        sum_udaf(),
        try_sum_udaf(),
    ];
    functions.push(crate::grouping::grouping_udaf());
    functions.push(crate::grouping::grouping_id_udaf());
    functions.extend(crate::bitmap_agg::functions());
    functions.extend(crate::spark_result_types::signed_aggregate_functions());
    functions.extend(spark_collect::spark_kernels());
    functions
}

/// Spark `try_sum` — overflow yields NULL. Reuses the datafusion-spark kernel.
#[must_use]
pub fn try_sum_udaf() -> Arc<AggregateUDF> {
    spark_sum::try_sum_udaf()
}

#[must_use]
pub fn sum_udaf() -> Arc<AggregateUDF> {
    spark_sum::sum_udaf()
}

#[must_use]
pub fn collect_set_udaf() -> Arc<AggregateUDF> {
    datafusion_spark::function::aggregate::collect_set()
}

/// Spark `try_avg` — decimal overflow yields NULL; interval input refuses (FNP-11).
#[must_use]
pub fn try_avg_udaf() -> Arc<AggregateUDF> {
    Arc::new(AggregateUDF::new_from_impl(SparkAvgWithRetract::new(
        "try_avg",
        AvgMode::Try,
    )))
}

/// Return Spark-compatible `avg` with Spark's null/count and argument contracts.
#[must_use]
pub fn avg_udaf() -> Arc<AggregateUDF> {
    Arc::new(AggregateUDF::new_from_impl(SparkAvgWithRetract::new(
        "avg",
        AvgMode::Ansi,
    )))
}

fn mean_udaf() -> Arc<AggregateUDF> {
    Arc::new(AggregateUDF::new_from_impl(SparkAvgWithRetract::new(
        "mean",
        AvgMode::Ansi,
    )))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum AvgMode {
    Ansi,
    Legacy,
    Try,
}

/// Spark AVG keeps Float64 retract and exact decimal retract; integers and floats become `Float64`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct SparkAvgWithRetract {
    signature: Signature,
    name: &'static str,
    mode: AvgMode,
}

fn numeric_avg_signatures() -> Vec<TypeSignature> {
    vec![
        TypeSignature::Coercible(vec![Coercion::new_exact(TypeSignatureClass::Decimal)]),
        TypeSignature::Coercible(vec![Coercion::new_implicit(
            TypeSignatureClass::Native(logical_float64()),
            vec![TypeSignatureClass::Integer, TypeSignatureClass::Float],
            NativeType::Float64,
        )]),
    ]
}

fn interval_avg_signatures() -> Vec<TypeSignature> {
    vec![
        TypeSignature::Exact(vec![DataType::Interval(IntervalUnit::YearMonth)]),
        TypeSignature::Exact(vec![DataType::Interval(IntervalUnit::DayTime)]),
        TypeSignature::Exact(vec![DataType::Interval(IntervalUnit::MonthDayNano)]),
        TypeSignature::Exact(vec![DataType::Duration(TimeUnit::Second)]),
        TypeSignature::Exact(vec![DataType::Duration(TimeUnit::Millisecond)]),
        TypeSignature::Exact(vec![DataType::Duration(TimeUnit::Microsecond)]),
        TypeSignature::Exact(vec![DataType::Duration(TimeUnit::Nanosecond)]),
    ]
}

impl SparkAvgWithRetract {
    fn new(name: &'static str, mode: AvgMode) -> Self {
        let mut signatures = numeric_avg_signatures();
        signatures.extend(interval_avg_signatures());
        Self {
            signature: Signature::one_of(signatures, Volatility::Immutable),
            name,
            mode,
        }
    }

    fn decimal_null_on_overflow(&self) -> bool {
        self.mode != AvgMode::Ansi
    }

    fn interval_null_on_overflow(&self) -> bool {
        self.mode == AvgMode::Try
    }

    fn keeps_core_distinct(&self, data_type: &DataType) -> bool {
        self.name == "mean" && data_type == &DataType::Float64
    }
}

impl AggregateUDFImpl for SparkAvgWithRetract {
    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        if matches!(
            arg_types.first(),
            Some(DataType::Interval(_) | DataType::Duration(_))
        ) {
            return Ok(DataType::Interval(IntervalUnit::MonthDayNano));
        }
        match arg_types.first() {
            Some(DataType::Decimal32(precision, scale)) => Ok(DataType::Decimal32(
                DECIMAL32_MAX_PRECISION.min(*precision + 4),
                DECIMAL32_MAX_SCALE.min(*scale + 4),
            )),
            Some(DataType::Decimal64(precision, scale)) => Ok(DataType::Decimal64(
                DECIMAL64_MAX_PRECISION.min(*precision + 4),
                DECIMAL64_MAX_SCALE.min(*scale + 4),
            )),
            Some(DataType::Decimal128(precision, scale)) => Ok(DataType::Decimal128(
                DECIMAL128_MAX_PRECISION.min(*precision + 4),
                DECIMAL128_MAX_SCALE.min(*scale + 4),
            )),
            Some(DataType::Decimal256(precision, scale)) => Ok(DataType::Decimal256(
                DECIMAL256_MAX_PRECISION.min(*precision + 4),
                DECIMAL256_MAX_SCALE.min(*scale + 4),
            )),
            _ => Ok(DataType::Float64),
        }
    }

    fn accumulator(&self, acc_args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let data_type = acc_args.exprs[0].data_type(acc_args.schema)?;
        if acc_args.is_distinct {
            if self.keeps_core_distinct(&data_type) {
                return datafusion::functions_aggregate::average::avg_udaf().accumulator(acc_args);
            }
            let plain = Arc::new(AggregateUDF::new_from_impl(self.clone()));
            return spark_distinct::accumulator(plain, &acc_args);
        }
        match (&data_type, acc_args.return_type()) {
            (DataType::Float64, DataType::Float64) => {
                Ok(Box::<AvgAccumulatorWithRetract>::default())
            }
            (
                DataType::Decimal32(sum_precision, sum_scale),
                DataType::Decimal32(target_precision, target_scale),
            ) => Ok(Box::new(DecimalAvgAccumulator::<Decimal32Type>::try_new(
                (*sum_precision, *sum_scale),
                (*target_precision, *target_scale),
                self.decimal_null_on_overflow(),
            )?)),
            (
                DataType::Decimal64(sum_precision, sum_scale),
                DataType::Decimal64(target_precision, target_scale),
            ) => Ok(Box::new(DecimalAvgAccumulator::<Decimal64Type>::try_new(
                (*sum_precision, *sum_scale),
                (*target_precision, *target_scale),
                self.decimal_null_on_overflow(),
            )?)),
            (
                DataType::Decimal128(sum_precision, sum_scale),
                DataType::Decimal128(target_precision, target_scale),
            ) => Ok(Box::new(DecimalAvgAccumulator::<Decimal128Type>::try_new(
                (*sum_precision, *sum_scale),
                (*target_precision, *target_scale),
                self.decimal_null_on_overflow(),
            )?)),
            (
                DataType::Decimal256(sum_precision, sum_scale),
                DataType::Decimal256(target_precision, target_scale),
            ) => Ok(Box::new(DecimalAvgAccumulator::<Decimal256Type>::try_new(
                (*sum_precision, *sum_scale),
                (*target_precision, *target_scale),
                self.decimal_null_on_overflow(),
            )?)),
            (DataType::Interval(_) | DataType::Duration(_), _) => Ok(Box::new(
                crate::interval_avg::IntervalAvgAccumulator::with_null_on_overflow(
                    self.interval_null_on_overflow(),
                ),
            )),
            (data_type, return_type) => {
                not_impl_err!("AvgAccumulator for ({data_type} --> {return_type})")
            }
        }
    }

    fn groups_accumulator_supported(&self, args: AccumulatorArgs) -> bool {
        avg_groups::groups_supported(args.return_field.data_type(), args.is_distinct)
    }

    fn create_groups_accumulator(
        &self,
        args: AccumulatorArgs,
    ) -> Result<Box<dyn GroupsAccumulator>> {
        let data_type = args.exprs[0].data_type(args.schema)?;
        avg_groups::create_groups(
            &data_type,
            args.return_type(),
            self.decimal_null_on_overflow(),
        )
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        if args.is_distinct && self.keeps_core_distinct(args.input_fields[0].data_type()) {
            return datafusion::functions_aggregate::average::avg_udaf().state_fields(args);
        }
        if args.is_distinct {
            return Ok(spark_distinct::state_fields(&args));
        }
        if matches!(
            args.input_fields[0].data_type(),
            DataType::Interval(_) | DataType::Duration(_)
        ) {
            return Ok(crate::interval_avg::interval_state_fields());
        }
        if args.input_fields[0].data_type().is_decimal() {
            Ok(vec![
                Arc::new(Field::new(
                    format_state_name(self.name(), "count"),
                    DataType::UInt64,
                    true,
                )),
                Arc::new(Field::new(
                    format_state_name(self.name(), "sum"),
                    args.input_fields[0].data_type().clone(),
                    true,
                )),
            ])
        } else {
            Ok(vec![
                Arc::new(Field::new(
                    format_state_name(self.name(), "sum"),
                    args.input_fields[0].data_type().clone(),
                    true,
                )),
                Arc::new(Field::new(
                    format_state_name(self.name(), "count"),
                    DataType::Int64,
                    true,
                )),
            ])
        }
    }

    fn reverse_expr(&self) -> ReversedUDAF {
        ReversedUDAF::Identical
    }

    fn default_value(&self, data_type: &DataType) -> Result<ScalarValue> {
        ScalarValue::try_from(data_type)
    }
}

#[derive(Debug, Default)]
pub(crate) struct SparkAvgAnsiMode;

impl AnalyzerRule for SparkAvgAnsiMode {
    fn analyze(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<LogicalPlan> {
        let ansi = crate::ansi::spark_ansi_enabled_from_options(config);
        plan.transform_up_with_subqueries(|node| {
            let place = spark_sum::place_of(spark_sum::grouped(&node));
            node.map_expressions(|expr| {
                expr.transform_up(|leaf| Ok(legacy_avg_expr(leaf, ansi, place)))
            })
        })
        .data()
    }

    fn name(&self) -> &'static str {
        "spark_avg_ansi_mode"
    }
}

fn ansi_mode_udaf(
    func: &Arc<AggregateUDF>,
    ansi: bool,
    place: sum_decimal::Place,
) -> Option<Arc<AggregateUDF>> {
    if ansi {
        return spark_sum::placed(func, place);
    }
    legacy_avg_udaf(func)
        .or_else(|| spark_sum::legacy(func))
        .or_else(|| spark_pearson::legacy(func))
}

fn legacy_avg_expr(expr: Expr, ansi: bool, place: sum_decimal::Place) -> Transformed<Expr> {
    match expr {
        Expr::AggregateFunction(mut function) => {
            match ansi_mode_udaf(&function.func, ansi, place) {
                Some(func) => {
                    function.func = func;
                    Transformed::yes(Expr::AggregateFunction(function))
                }
                None => Transformed::no(Expr::AggregateFunction(function)),
            }
        }
        Expr::WindowFunction(mut window) => {
            let legacy = match &window.fun {
                WindowFunctionDefinition::AggregateUDF(udaf) => {
                    ansi_mode_udaf(udaf, ansi, sum_decimal::Place::Window)
                }
                WindowFunctionDefinition::WindowUDF(_) => None,
            };
            match legacy {
                Some(func) => {
                    window.fun = WindowFunctionDefinition::AggregateUDF(func);
                    Transformed::yes(Expr::WindowFunction(window))
                }
                None => Transformed::no(Expr::WindowFunction(window)),
            }
        }
        other => Transformed::no(other),
    }
}

fn legacy_avg_udaf(func: &Arc<AggregateUDF>) -> Option<Arc<AggregateUDF>> {
    let avg = func.inner().downcast_ref::<SparkAvgWithRetract>()?;
    (avg.mode == AvgMode::Ansi).then(|| {
        Arc::new(AggregateUDF::new_from_impl(SparkAvgWithRetract {
            mode: AvgMode::Legacy,
            ..avg.clone()
        }))
    })
}

/// Float64 avg accumulator: Spark semantics (i64 count, null when count==0) + retract for sliding.
#[derive(Debug, Default)]
struct AvgAccumulatorWithRetract {
    sum: Option<f64>,
    count: i64,
}

impl Accumulator for AvgAccumulatorWithRetract {
    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![
            ScalarValue::Float64(self.sum),
            ScalarValue::from(self.count),
        ])
    }

    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let values = cast(&values[0], &DataType::Float64)?;
        let values = values.as_primitive::<Float64Type>();
        #[allow(clippy::cast_possible_wrap, clippy::cast_possible_truncation)]
        {
            self.count += (values.len() - values.null_count()) as i64;
        }
        let sum_slot = self.sum.get_or_insert(0.);
        if let Some(total) = sum(values) {
            *sum_slot += total;
        }
        Ok(())
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let counts = cast(&states[1], &DataType::Int64)?;
        let sums = cast(&states[0], &DataType::Float64)?;
        self.count += sum(counts.as_primitive::<Int64Type>()).unwrap_or_default();
        if let Some(total) = sum(sums.as_primitive::<Float64Type>()) {
            let sum_slot = self.sum.get_or_insert(0.);
            *sum_slot += total;
        }
        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        if self.count == 0 {
            Ok(ScalarValue::Float64(None))
        } else {
            #[allow(clippy::cast_precision_loss)]
            let average = self.sum.map(|total| total / self.count as f64);
            Ok(ScalarValue::Float64(average))
        }
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self)
    }

    /// Retract Float64 avg by subtracting sum and count, matching DataFusion `AvgAccumulator`.
    fn retract_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let values = cast(&values[0], &DataType::Float64)?;
        let values = values.as_primitive::<Float64Type>();
        #[allow(clippy::cast_possible_wrap, clippy::cast_possible_truncation)]
        {
            self.count -= (values.len() - values.null_count()) as i64;
        }
        if let Some(total) = sum(values) {
            self.sum = Some(self.sum.unwrap_or(0.) - total);
        }
        Ok(())
    }

    fn supports_retract_batch(&self) -> bool {
        true
    }
}
