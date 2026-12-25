use std::cmp::Ordering;
use std::ops::Range;
use std::sync::{Arc, Weak};

use datafusion::arrow::array::{Array, ArrayRef, BooleanArray, Float32Array, Float64Array};
use datafusion::arrow::buffer::NullBuffer;
use datafusion::arrow::compute::filter;
use datafusion::arrow::datatypes::{FieldRef, Schema};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::common::{DFSchema, DataFusionError, Result as DataFusionResult, ScalarValue};
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::function::{
    AccumulatorArgs, PartitionEvaluatorArgs, WindowUDFFieldArgs,
};
use datafusion::logical_expr::{
    Accumulator, AggregateUDF, Expr, ExprSchemable, LogicalPlan, PartitionEvaluator, Signature,
    Volatility, WindowFrame, WindowFrameBound, WindowFrameUnits, WindowFunctionDefinition,
    WindowUDF, WindowUDFImpl,
};
use datafusion::optimizer::{Analyzer, AnalyzerRule};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{Column, Literal};

pub(super) fn analyzer_rules_with_sliding_rescan()
-> Vec<Arc<dyn AnalyzerRule + Send + Sync + 'static>> {
    let mut rules = Analyzer::new().rules;
    rules.push(Arc::new(SlidingFrameReScan));
    rules
}

#[derive(Debug, Default)]
pub struct SlidingFrameReScan;

impl AnalyzerRule for SlidingFrameReScan {
    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> DataFusionResult<LogicalPlan> {
        plan.transform_up_with_subqueries(|node| rewrite_plan(node, Seat::Sliding))
            .data()
    }

    #[allow(clippy::unnecessary_literal_bound)]
    fn name(&self) -> &str {
        "sliding_frame_rescan"
    }
}

#[derive(Debug, Default)]
pub struct RefillingFrameReScan;

impl AnalyzerRule for RefillingFrameReScan {
    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> DataFusionResult<LogicalPlan> {
        plan.transform_up_with_subqueries(|node| rewrite_plan(node, Seat::Refilling))
            .data()
    }

    #[allow(clippy::unnecessary_literal_bound)]
    fn name(&self) -> &str {
        "refilling_frame_rescan"
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Seat {
    Sliding,
    Refilling,
}

fn rewrite_plan(plan: LogicalPlan, seat: Seat) -> DataFusionResult<Transformed<LogicalPlan>> {
    if !matches!(plan, LogicalPlan::Window(_)) {
        return Ok(Transformed::no(plan));
    }
    let mut schema = DFSchema::empty();
    for input in plan.inputs() {
        schema.merge(input.schema());
    }
    let preserver = NamePreserver::new(&plan);
    let transformed = plan.map_expressions(|expr| {
        let saved = preserver.save(&expr);
        let rewritten = expr.transform_up(|node| Ok(rewrite_expr(node, &schema, seat)))?;
        Ok(rewritten.update_data(|node| saved.restore(node)))
    })?;
    transformed.map_data(LogicalPlan::recompute_schema)
}

fn rewrite_expr(expr: Expr, schema: &DFSchema, seat: Seat) -> Transformed<Expr> {
    let Expr::WindowFunction(ref window) = expr else {
        return Transformed::no(expr);
    };
    let WindowFunctionDefinition::AggregateUDF(ref aggregate) = window.fun else {
        return Transformed::no(expr);
    };
    if window.params.window_frame.is_ever_expanding() {
        return Transformed::no(expr);
    }
    let Some(fields) = argument_fields(&window.params.args, schema) else {
        return Transformed::no(expr);
    };
    let literals = argument_literals(&window.params.args);
    let wrapped = match seat {
        Seat::Sliding => needs_frame_rescan(aggregate, &literals, &fields, window.params.distinct),
        Seat::Refilling => frame_can_refill(&window.params.window_frame),
    };
    if !wrapped {
        return Transformed::no(expr);
    }
    let wrapper = ReScanAggregateWindow::new(
        Arc::clone(aggregate),
        window.params.distinct,
        literals,
        window.params.filter.is_some(),
    );
    let mut rewritten = window.as_ref().clone();
    if let Some(predicate) = rewritten.params.filter.take() {
        rewritten.params.args.push(*predicate);
    }
    rewritten.fun =
        WindowFunctionDefinition::WindowUDF(Arc::new(WindowUDF::new_from_impl(wrapper)));
    Transformed::yes(Expr::WindowFunction(Box::new(rewritten)))
}

fn frame_can_refill(frame: &WindowFrame) -> bool {
    if frame.units != WindowFrameUnits::Range {
        return false;
    }
    match (&frame.start_bound, &frame.end_bound) {
        (WindowFrameBound::Preceding(start), WindowFrameBound::Preceding(end)) => {
            !start.is_null() && past_current_row(end)
        }
        (WindowFrameBound::Following(start), WindowFrameBound::Following(end)) => {
            !end.is_null() && past_current_row(start)
        }
        _ => false,
    }
}

fn past_current_row(offset: &ScalarValue) -> bool {
    !offset.is_null()
        && ScalarValue::new_zero(&offset.data_type())
            .is_ok_and(|zero| offset.partial_cmp(&zero) == Some(Ordering::Greater))
}

fn argument_fields(args: &[Expr], schema: &DFSchema) -> Option<Vec<FieldRef>> {
    args.iter()
        .map(|arg| arg.to_field(schema).ok().map(|(_, field)| field))
        .collect()
}

fn argument_literals(args: &[Expr]) -> Vec<Option<ScalarValue>> {
    args.iter()
        .map(|arg| match arg {
            Expr::Literal(scalar, _) => Some(scalar.clone()),
            _ => None,
        })
        .collect()
}

fn synthetic_expressions(
    literals: &[Option<ScalarValue>],
    fields: &[FieldRef],
) -> Vec<Arc<dyn PhysicalExpr>> {
    fields
        .iter()
        .enumerate()
        .map(
            |(index, field)| match literals.get(index).and_then(Option::as_ref) {
                Some(scalar) => Arc::new(Literal::new(scalar.clone())) as Arc<dyn PhysicalExpr>,
                None => Arc::new(Column::new(field.name(), index)),
            },
        )
        .collect()
}

fn accumulator_arguments<'a>(
    aggregate: &'a AggregateUDF,
    fields: &'a [FieldRef],
    exprs: &'a [Arc<dyn PhysicalExpr>],
    schema: &'a Schema,
    return_field: FieldRef,
    distinct: bool,
    ignore_nulls: bool,
) -> AccumulatorArgs<'a> {
    AccumulatorArgs {
        return_field,
        schema,
        ignore_nulls,
        order_bys: &[],
        is_reversed: false,
        name: aggregate.name(),
        is_distinct: distinct,
        exprs,
        expr_fields: fields,
    }
}

fn build_accumulator(
    aggregate: &AggregateUDF,
    fields: &[FieldRef],
    exprs: &[Arc<dyn PhysicalExpr>],
    schema: &Schema,
    distinct: bool,
    ignore_nulls: bool,
) -> DataFusionResult<Box<dyn Accumulator>> {
    let return_field = aggregate.return_field(fields)?;
    aggregate.accumulator(accumulator_arguments(
        aggregate,
        fields,
        exprs,
        schema,
        return_field,
        distinct,
        ignore_nulls,
    ))
}

fn build_sliding_accumulator(
    aggregate: &AggregateUDF,
    fields: &[FieldRef],
    exprs: &[Arc<dyn PhysicalExpr>],
    schema: &Schema,
    distinct: bool,
    ignore_nulls: bool,
) -> DataFusionResult<Box<dyn Accumulator>> {
    let return_field = aggregate.return_field(fields)?;
    aggregate.create_sliding_accumulator(accumulator_arguments(
        aggregate,
        fields,
        exprs,
        schema,
        return_field,
        distinct,
        ignore_nulls,
    ))
}

fn needs_frame_rescan(
    aggregate: &AggregateUDF,
    literals: &[Option<ScalarValue>],
    fields: &[FieldRef],
    distinct: bool,
) -> bool {
    let exprs = synthetic_expressions(literals, fields);
    let schema = Schema::new(fields.to_vec());
    let Ok(accumulator) =
        build_sliding_accumulator(aggregate, fields, &exprs, &schema, distinct, false)
    else {
        return false;
    };
    !accumulator.supports_retract_batch()
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct ReScanAggregateWindow {
    aggregate: Arc<AggregateUDF>,
    signature: Signature,
    distinct: bool,
    literals: Vec<Option<ScalarValue>>,
    filtered: bool,
}

impl ReScanAggregateWindow {
    fn new(
        aggregate: Arc<AggregateUDF>,
        distinct: bool,
        literals: Vec<Option<ScalarValue>>,
        filtered: bool,
    ) -> Self {
        Self {
            aggregate,
            signature: Signature::variadic_any(Volatility::Immutable),
            distinct,
            literals,
            filtered,
        }
    }

    fn aggregate_fields<'a>(&self, input_fields: &'a [FieldRef]) -> &'a [FieldRef] {
        if self.filtered && !input_fields.is_empty() {
            &input_fields[..input_fields.len() - 1]
        } else {
            input_fields
        }
    }
}

impl WindowUDFImpl for ReScanAggregateWindow {
    fn name(&self) -> &str {
        self.aggregate.name()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn partition_evaluator(
        &self,
        args: PartitionEvaluatorArgs,
    ) -> DataFusionResult<Box<dyn PartitionEvaluator>> {
        let fields: Vec<FieldRef> = self.aggregate_fields(args.input_fields()).to_vec();
        let exprs = synthetic_expressions(&self.literals, &fields);
        let schema = Arc::new(Schema::new(fields.clone()));
        let inputs = FrameInputs {
            aggregate: Arc::clone(&self.aggregate),
            argument_count: fields.len(),
            fields,
            exprs,
            schema,
            distinct: self.distinct,
            ignore_nulls: args.ignore_nulls(),
            filtered: self.filtered,
        };
        inputs.accumulator()?;
        if inputs
            .sliding_accumulator()
            .is_ok_and(|accumulator| accumulator.supports_retract_batch())
        {
            return Ok(Box::new(SlidingFrameEvaluator { inputs, held: None }));
        }
        Ok(Box::new(FrameReScanEvaluator { inputs }))
    }

    fn field(&self, field_args: WindowUDFFieldArgs) -> DataFusionResult<FieldRef> {
        let field = self
            .aggregate
            .return_field(self.aggregate_fields(field_args.input_fields()))?;
        Ok(Arc::new(
            field.as_ref().clone().with_name(field_args.name()),
        ))
    }
}

#[derive(Debug)]
struct FrameInputs {
    aggregate: Arc<AggregateUDF>,
    fields: Vec<FieldRef>,
    exprs: Vec<Arc<dyn PhysicalExpr>>,
    schema: Arc<Schema>,
    distinct: bool,
    ignore_nulls: bool,
    filtered: bool,
    argument_count: usize,
}

impl FrameInputs {
    fn apply_frame_filter(
        &self,
        values: &[ArrayRef],
        range: &Range<usize>,
        frame: &[ArrayRef],
    ) -> DataFusionResult<Vec<ArrayRef>> {
        let predicate = values.get(self.argument_count).ok_or_else(|| {
            DataFusionError::Internal(
                "the frame re-scan evaluator lost its FILTER predicate column".to_string(),
            )
        })?;
        let sliced = predicate.slice(range.start, range.end - range.start);
        let Some(mask) = sliced.as_any().downcast_ref::<BooleanArray>() else {
            return Err(DataFusionError::Internal(
                "a window FILTER predicate must evaluate to BOOLEAN".to_string(),
            ));
        };
        frame
            .iter()
            .map(|column| filter(column.as_ref(), mask).map_err(DataFusionError::from))
            .collect()
    }

    fn rows(&self, values: &[ArrayRef], range: &Range<usize>) -> DataFusionResult<Vec<ArrayRef>> {
        let length = range.end - range.start;
        let frame: Vec<ArrayRef> = values
            .iter()
            .take(self.argument_count)
            .map(|column| column.slice(range.start, length))
            .collect();
        if self.filtered {
            self.apply_frame_filter(values, range, &frame)
        } else {
            Ok(frame)
        }
    }

    fn accumulator(&self) -> DataFusionResult<Box<dyn Accumulator>> {
        build_accumulator(
            &self.aggregate,
            &self.fields,
            &self.exprs,
            &self.schema,
            self.distinct,
            self.ignore_nulls,
        )
    }

    fn sliding_accumulator(&self) -> DataFusionResult<Box<dyn Accumulator>> {
        build_sliding_accumulator(
            &self.aggregate,
            &self.fields,
            &self.exprs,
            &self.schema,
            self.distinct,
            self.ignore_nulls,
        )
    }

    fn input_columns<'a>(&self, values: &'a [ArrayRef]) -> DataFusionResult<&'a [ArrayRef]> {
        values
            .get(..self.argument_count + usize::from(self.filtered))
            .ok_or_else(|| {
                DataFusionError::Internal(
                    "the sliding frame evaluator lost an argument column".to_string(),
                )
            })
    }
}

#[derive(Debug)]
struct FrameReScanEvaluator {
    inputs: FrameInputs,
}

impl PartitionEvaluator for FrameReScanEvaluator {
    fn uses_window_frame(&self) -> bool {
        true
    }

    fn supports_bounded_execution(&self) -> bool {
        true
    }

    fn evaluate(
        &mut self,
        values: &[ArrayRef],
        range: &Range<usize>,
    ) -> DataFusionResult<ScalarValue> {
        let mut accumulator = self.inputs.accumulator()?;
        if range.end > range.start {
            let frame = self.inputs.rows(values, range)?;
            accumulator.update_batch(&frame)?;
        }
        accumulator.evaluate()
    }
}

#[derive(Debug)]
struct HeldFrame {
    columns: Vec<Weak<dyn Array>>,
    range: Range<usize>,
    valued: usize,
    accumulator: Box<dyn Accumulator>,
}

impl HeldFrame {
    fn continues_into(&self, columns: &[ArrayRef], range: &Range<usize>) -> bool {
        !columns.is_empty()
            && self.columns.len() == columns.len()
            && self
                .columns
                .iter()
                .zip(columns)
                .all(|(held, column)| std::ptr::addr_eq(held.as_ptr(), Arc::as_ptr(column)))
            && self.range.start <= range.start
            && self.range.end <= range.end
    }
}

fn valued_rows(frame: &[ArrayRef]) -> usize {
    let Some(first) = frame.first() else {
        return 0;
    };
    let validity = frame
        .iter()
        .skip(1)
        .fold(first.logical_nulls(), |validity, column| {
            NullBuffer::union(validity.as_ref(), column.logical_nulls().as_ref())
        });
    first.len() - validity.map_or(0, |nulls| nulls.null_count())
}

fn holds_nan(frame: &[ArrayRef]) -> bool {
    frame.iter().any(|column| {
        let any = column.as_any();
        any.downcast_ref::<Float64Array>()
            .is_some_and(|array| array.values().iter().any(|value| value.is_nan()))
            || any
                .downcast_ref::<Float32Array>()
                .is_some_and(|array| array.values().iter().any(|value| value.is_nan()))
    })
}

#[derive(Debug)]
struct SlidingFrameEvaluator {
    inputs: FrameInputs,
    held: Option<HeldFrame>,
}

impl SlidingFrameEvaluator {
    fn enter(
        &self,
        accumulator: &mut dyn Accumulator,
        values: &[ArrayRef],
        rows: &Range<usize>,
    ) -> DataFusionResult<usize> {
        if rows.start >= rows.end {
            return Ok(0);
        }
        let frame = self.inputs.rows(values, rows)?;
        accumulator.update_batch(&frame)?;
        Ok(valued_rows(&frame))
    }

    fn leave(
        &self,
        accumulator: &mut dyn Accumulator,
        values: &[ArrayRef],
        rows: &Range<usize>,
    ) -> DataFusionResult<(usize, bool)> {
        if rows.start >= rows.end {
            return Ok((0, false));
        }
        let frame = self.inputs.rows(values, rows)?;
        accumulator.retract_batch(&frame)?;
        Ok((valued_rows(&frame), holds_nan(&frame)))
    }

    fn slide(
        &self,
        mut held: HeldFrame,
        values: &[ArrayRef],
        range: &Range<usize>,
    ) -> DataFusionResult<Option<HeldFrame>> {
        let entered = self.enter(
            held.accumulator.as_mut(),
            values,
            &(held.range.end..range.end),
        )?;
        let (left, poisoned) = self.leave(
            held.accumulator.as_mut(),
            values,
            &(held.range.start..range.start),
        )?;
        held.valued = (held.valued + entered).saturating_sub(left);
        if poisoned || (left > 0 && held.valued == 0) {
            return Ok(None);
        }
        held.range = range.clone();
        Ok(Some(held))
    }

    fn rebuild(
        &self,
        columns: &[ArrayRef],
        values: &[ArrayRef],
        range: &Range<usize>,
    ) -> DataFusionResult<HeldFrame> {
        let mut accumulator = self.inputs.sliding_accumulator()?;
        let counted = self.enter(accumulator.as_mut(), values, range)?;
        Ok(HeldFrame {
            columns: columns.iter().map(Arc::downgrade).collect(),
            range: range.clone(),
            valued: counted,
            accumulator,
        })
    }
}

impl PartitionEvaluator for SlidingFrameEvaluator {
    fn uses_window_frame(&self) -> bool {
        true
    }

    fn supports_bounded_execution(&self) -> bool {
        true
    }

    fn evaluate(
        &mut self,
        values: &[ArrayRef],
        range: &Range<usize>,
    ) -> DataFusionResult<ScalarValue> {
        if range.start >= range.end {
            self.held = None;
            return self.inputs.sliding_accumulator()?.evaluate();
        }
        let columns = self.inputs.input_columns(values)?;
        let slid = match self.held.take() {
            Some(held) if held.continues_into(columns, range) => self.slide(held, values, range)?,
            _ => None,
        };
        let mut held = match slid {
            Some(held) => held,
            None => self.rebuild(columns, values, range)?,
        };
        let value = held.accumulator.evaluate();
        self.held = Some(held);
        value
    }
}

#[cfg(test)]
mod tests {
    use std::ops::Range;
    use std::sync::Arc;

    use datafusion::arrow::array::{ArrayRef, AsArray, BooleanArray, Float64Array, Int64Array};
    use datafusion::arrow::datatypes::{
        DataType, Field, FieldRef, Float64Type, IntervalMonthDayNano, Schema,
    };
    use datafusion::common::ScalarValue;
    use datafusion::functions_aggregate::array_agg::array_agg_udaf;
    use datafusion::functions_aggregate::average::avg_udaf;
    use datafusion::functions_aggregate::bit_and_or_xor::{bit_or_udaf, bit_xor_udaf};
    use datafusion::functions_aggregate::count::count_udaf;
    use datafusion::functions_aggregate::min_max::min_udaf;
    use datafusion::functions_aggregate::sum::sum_udaf;
    use datafusion::functions_aggregate::variance::var_pop_udaf;
    use datafusion::logical_expr::function::PartitionEvaluatorArgs;
    use datafusion::logical_expr::{
        AggregateUDF, PartitionEvaluator, WindowFrame, WindowFrameBound, WindowFrameUnits,
        WindowUDFImpl,
    };

    use super::{
        FrameInputs, ReScanAggregateWindow, SlidingFrameEvaluator, frame_can_refill,
        synthetic_expressions,
    };

    fn range_frame(start: WindowFrameBound, end: WindowFrameBound) -> WindowFrame {
        WindowFrame::new_bounds(WindowFrameUnits::Range, start, end)
    }

    fn preceding(rows: i64) -> WindowFrameBound {
        WindowFrameBound::Preceding(ScalarValue::Int64(Some(rows)))
    }

    fn following(rows: i64) -> WindowFrameBound {
        WindowFrameBound::Following(ScalarValue::Int64(Some(rows)))
    }

    fn days(days: i32) -> ScalarValue {
        ScalarValue::IntervalMonthDayNano(Some(IntervalMonthDayNano::new(0, days, 0)))
    }

    #[test]
    fn a_range_frame_wholly_before_or_after_the_current_row_can_hold_rows_again() {
        assert!(frame_can_refill(&range_frame(preceding(2), preceding(1))));
        assert!(frame_can_refill(&range_frame(preceding(1), preceding(1))));
        assert!(frame_can_refill(&range_frame(following(1), following(2))));
        assert!(frame_can_refill(&range_frame(following(3), following(3))));
        assert!(frame_can_refill(&range_frame(
            WindowFrameBound::Preceding(days(7)),
            WindowFrameBound::Preceding(days(1)),
        )));
        assert!(frame_can_refill(&range_frame(
            WindowFrameBound::Following(ScalarValue::Float64(Some(0.5))),
            WindowFrameBound::Following(ScalarValue::Float64(Some(1.5))),
        )));
        assert!(frame_can_refill(&range_frame(
            WindowFrameBound::Preceding(ScalarValue::Decimal128(Some(150), 10, 2)),
            WindowFrameBound::Preceding(ScalarValue::Decimal128(Some(50), 10, 2)),
        )));
    }

    #[test]
    fn a_frame_that_holds_the_current_row_or_reaches_an_edge_is_left_to_datafusion() {
        let current = WindowFrameBound::CurrentRow;
        let unbounded_preceding = WindowFrameBound::Preceding(ScalarValue::Int64(None));
        let unbounded_following = WindowFrameBound::Following(ScalarValue::Int64(None));
        assert!(!frame_can_refill(&range_frame(
            preceding(2),
            current.clone()
        )));
        assert!(!frame_can_refill(&range_frame(current, following(2))));
        assert!(!frame_can_refill(&range_frame(preceding(2), preceding(0))));
        assert!(!frame_can_refill(&range_frame(following(0), following(2))));
        assert!(!frame_can_refill(&range_frame(preceding(2), following(1))));
        assert!(!frame_can_refill(&range_frame(
            unbounded_preceding,
            preceding(1)
        )));
        assert!(!frame_can_refill(&range_frame(
            following(1),
            unbounded_following
        )));
        assert!(!frame_can_refill(&range_frame(
            WindowFrameBound::Preceding(days(2)),
            WindowFrameBound::Preceding(days(0)),
        )));
    }

    #[test]
    fn rows_and_groups_frames_never_hold_rows_again_after_an_empty_frame() {
        for units in [WindowFrameUnits::Rows, WindowFrameUnits::Groups] {
            let before = WindowFrame::new_bounds(
                units,
                WindowFrameBound::Preceding(ScalarValue::UInt64(Some(2))),
                WindowFrameBound::Preceding(ScalarValue::UInt64(Some(1))),
            );
            assert!(!frame_can_refill(&before), "{units:?}");
            let after = WindowFrame::new_bounds(
                units,
                WindowFrameBound::Following(ScalarValue::UInt64(Some(1))),
                WindowFrameBound::Following(ScalarValue::UInt64(Some(2))),
            );
            assert!(!frame_can_refill(&after), "{units:?}");
        }
    }

    fn inputs(aggregate: Arc<AggregateUDF>, data_type: DataType) -> FrameInputs {
        let fields: Vec<FieldRef> = vec![Arc::new(Field::new("x", data_type, true))];
        let exprs = synthetic_expressions(&[None], &fields);
        FrameInputs {
            aggregate,
            schema: Arc::new(Schema::new(fields.clone())),
            fields,
            exprs,
            distinct: false,
            ignore_nulls: false,
            filtered: false,
            argument_count: 1,
        }
    }

    fn sliding(inputs: FrameInputs) -> SlidingFrameEvaluator {
        SlidingFrameEvaluator { inputs, held: None }
    }

    fn doubles(values: &[Option<f64>]) -> ArrayRef {
        Arc::new(Float64Array::from(values.to_vec()))
    }

    fn longs(values: &[Option<i64>]) -> ArrayRef {
        Arc::new(Int64Array::from(values.to_vec()))
    }

    fn answers(
        evaluator: &mut SlidingFrameEvaluator,
        values: &[ArrayRef],
        frames: &[Range<usize>],
    ) -> Vec<ScalarValue> {
        frames
            .iter()
            .map(|frame| evaluator.evaluate(values, frame).expect("evaluated"))
            .collect()
    }

    fn sums(values: &[Option<f64>]) -> Vec<ScalarValue> {
        values
            .iter()
            .map(|value| ScalarValue::Float64(*value))
            .collect()
    }

    fn counts(values: &[i64]) -> Vec<ScalarValue> {
        values
            .iter()
            .map(|value| ScalarValue::Int64(Some(*value)))
            .collect()
    }

    fn sum_of_doubles() -> SlidingFrameEvaluator {
        sliding(inputs(sum_udaf(), DataType::Float64))
    }

    #[test]
    fn the_sliding_evaluator_adds_entering_rows_and_removes_leaving_rows() {
        let values = [doubles(&[
            Some(1.0),
            Some(2.0),
            Some(4.0),
            Some(8.0),
            Some(16.0),
        ])];
        assert_eq!(
            answers(&mut sum_of_doubles(), &values, &[0..2, 1..3, 1..5, 4..5]),
            sums(&[Some(3.0), Some(6.0), Some(30.0), Some(16.0)])
        );
    }

    #[test]
    fn a_frame_that_holds_no_row_answers_a_fresh_accumulator_and_forgets_the_rows_before() {
        let values = [doubles(&[Some(1.0), Some(2.0), Some(4.0), Some(8.0)])];
        let mut evaluator = sum_of_doubles();
        assert_eq!(
            answers(&mut evaluator, &values, &[0..2, 2..2, 2..3, 3..3, 3..4]),
            sums(&[Some(3.0), None, Some(4.0), None, Some(8.0)])
        );
        let mut counted = sliding(inputs(count_udaf(), DataType::Float64));
        assert_eq!(
            answers(&mut counted, &values, &[0..3, 3..3, 3..4]),
            counts(&[3, 0, 1])
        );
    }

    #[test]
    fn a_remembered_frame_is_trusted_only_against_the_same_arrays() {
        let mut evaluator = sum_of_doubles();
        let first = [doubles(&[Some(1.0), Some(2.0), Some(4.0)])];
        assert_eq!(
            evaluator.evaluate(&first, &(0..2)).expect("evaluated"),
            ScalarValue::Float64(Some(3.0))
        );
        let pruned = [doubles(&[Some(2.0), Some(4.0), Some(8.0), Some(16.0)])];
        assert_eq!(
            answers(&mut evaluator, &pruned, &[1..3, 1..4]),
            sums(&[Some(12.0), Some(28.0)])
        );
        let rebuilt = [doubles(&[Some(4.0), Some(8.0), Some(16.0)])];
        assert_eq!(
            answers(&mut evaluator, &rebuilt, &[0..3, 2..3]),
            sums(&[Some(28.0), Some(16.0)])
        );
    }

    #[test]
    fn a_frame_that_moves_backwards_over_the_same_arrays_is_rebuilt() {
        let values = [doubles(&[Some(1.0), Some(2.0), Some(4.0), Some(8.0)])];
        assert_eq!(
            answers(
                &mut sum_of_doubles(),
                &values,
                &[2..4, 0..2, 1..3, 0..4, 0..3]
            ),
            sums(&[Some(12.0), Some(3.0), Some(6.0), Some(15.0), Some(7.0)])
        );
    }

    #[test]
    fn the_filter_mask_is_applied_to_the_rows_that_leave_as_to_the_rows_that_enter() {
        let mut filtered = inputs(sum_udaf(), DataType::Float64);
        filtered.filtered = true;
        let mask: ArrayRef = Arc::new(BooleanArray::from(vec![
            Some(true),
            Some(false),
            Some(true),
            Some(true),
            None,
            Some(true),
        ]));
        let values = [
            doubles(&[
                Some(1.0),
                Some(2.0),
                Some(4.0),
                Some(8.0),
                Some(16.0),
                Some(32.0),
            ]),
            mask,
        ];
        assert_eq!(
            answers(&mut sliding(filtered), &values, &[0..3, 1..4, 2..5, 3..6]),
            sums(&[Some(5.0), Some(12.0), Some(12.0), Some(40.0)])
        );
    }

    #[test]
    fn a_frame_whose_last_value_left_answers_as_a_fresh_accumulator_over_its_nulls() {
        let values = [longs(&[Some(5), None, None, Some(7)])];
        let frames = [0..1, 0..2, 1..3, 2..4];
        let longs_of = |values: &[Option<i64>]| -> Vec<ScalarValue> {
            values
                .iter()
                .map(|value| ScalarValue::Int64(*value))
                .collect()
        };
        let mut least = sliding(inputs(min_udaf(), DataType::Int64));
        assert_eq!(
            answers(&mut least, &values, &frames),
            longs_of(&[Some(5), Some(5), None, Some(7)])
        );
        let mut xored = sliding(inputs(bit_xor_udaf(), DataType::Int64));
        assert_eq!(
            answers(&mut xored, &values, &frames),
            longs_of(&[Some(5), Some(5), None, Some(7)])
        );
        let spread = [doubles(&[Some(1.0), None, None, Some(2.0), Some(4.0)])];
        let mut variance = sliding(inputs(var_pop_udaf(), DataType::Float64));
        assert_eq!(
            answers(&mut variance, &spread, &[0..1, 0..2, 1..3, 2..4, 3..5]),
            sums(&[Some(0.0), Some(0.0), None, Some(0.0), Some(1.0)])
        );
    }

    #[test]
    fn a_nan_that_leaves_the_frame_takes_its_poison_with_it() {
        let values = [doubles(&[Some(1.0), Some(f64::NAN), Some(2.0), Some(3.0)])];
        let frames = [0..1, 0..2, 1..3, 2..4];
        for (aggregate, last) in [(sum_udaf(), 5.0), (avg_udaf(), 2.5), (var_pop_udaf(), 0.25)] {
            let found = answers(
                &mut sliding(inputs(aggregate, DataType::Float64)),
                &values,
                &frames,
            );
            let nan = |answer: &ScalarValue| matches!(answer, ScalarValue::Float64(Some(value)) if value.is_nan());
            assert!(nan(&found[1]) && nan(&found[2]), "{found:?}");
            assert_eq!(found[3], ScalarValue::Float64(Some(last)), "{found:?}");
        }
    }

    #[test]
    fn ignore_nulls_reaches_the_sliding_accumulator() {
        let mut listing = inputs(array_agg_udaf(), DataType::Float64);
        listing.ignore_nulls = true;
        let mut evaluator = sliding(listing);
        let values = [doubles(&[Some(1.0), None, Some(4.0), None])];
        let listed: Vec<Vec<Option<f64>>> = answers(&mut evaluator, &values, &[0..2, 1..3, 2..4])
            .into_iter()
            .map(|answer| {
                let ScalarValue::List(list) = answer else {
                    panic!("not a list: {answer:?}");
                };
                list.value(0).as_primitive::<Float64Type>().iter().collect()
            })
            .collect();
        assert_eq!(
            listed,
            vec![vec![Some(1.0)], vec![Some(4.0)], vec![Some(4.0)]]
        );
    }

    #[test]
    fn distinct_reaches_the_sliding_accumulator() {
        let mut distinct = inputs(count_udaf(), DataType::Int64);
        distinct.distinct = true;
        let values = [longs(&[Some(7), Some(7), Some(9), Some(9), Some(9)])];
        assert_eq!(
            answers(&mut sliding(distinct), &values, &[0..2, 0..3, 2..5]),
            counts(&[1, 2, 1])
        );
    }

    fn evaluator_of(aggregate: Arc<AggregateUDF>, data_type: DataType) -> String {
        let fields: Vec<FieldRef> = vec![Arc::new(Field::new("x", data_type, true))];
        let exprs = synthetic_expressions(&[None], &fields);
        let wrapper = ReScanAggregateWindow::new(aggregate, false, vec![None], false);
        let evaluator = wrapper
            .partition_evaluator(PartitionEvaluatorArgs::new(&exprs, &fields, false, false))
            .expect("an evaluator");
        format!("{evaluator:?}")
    }

    #[test]
    fn an_accumulator_that_retracts_slides_and_one_that_cannot_re_scans() {
        assert!(evaluator_of(sum_udaf(), DataType::Float64).starts_with("SlidingFrameEvaluator"));
        assert!(evaluator_of(min_udaf(), DataType::Int64).starts_with("SlidingFrameEvaluator"));
        assert!(evaluator_of(bit_or_udaf(), DataType::Int64).starts_with("FrameReScanEvaluator"));
    }
}
