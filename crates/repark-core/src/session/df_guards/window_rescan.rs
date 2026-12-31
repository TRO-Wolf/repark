use std::cmp::Ordering;
use std::hash::{Hash, Hasher};
use std::ops::Range;
use std::sync::{Arc, OnceLock, Weak};

use datafusion::arrow::array::{
    Array, ArrayRef, BooleanArray, Float32Array, Float64Array, Int64Array,
};
use datafusion::arrow::buffer::NullBuffer;
use datafusion::arrow::compute::{cast, filter};
use datafusion::arrow::datatypes::{FieldRef, Schema};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::common::{DFSchema, DataFusionError, Result as DataFusionResult, ScalarValue};
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::function::{
    AccumulatorArgs, PartitionEvaluatorArgs, WindowUDFFieldArgs,
};
use datafusion::logical_expr::{
    Accumulator, AggregateUDF, Expr, ExprSchemable, LogicalPlan, PartitionEvaluator, ReversedUDAF,
    ReversedUDWF, Signature, Volatility, WindowFrame, WindowFrameBound, WindowFrameUnits,
    WindowFunctionDefinition, WindowUDF, WindowUDFImpl,
};
use datafusion::optimizer::{Analyzer, AnalyzerRule};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{Column, Literal};

#[path = "window_rescan_counted.rs"]
mod counted;
#[path = "window_rescan_exact.rs"]
mod exact;
#[path = "window_rescan_moving.rs"]
mod moving;
#[path = "window_rescan_spark.rs"]
mod spark;
#[path = "window_rescan_states.rs"]
mod states;

use counted::{SlidingGuard, counts_valued_rows, guarded};
use moving::{MovingFrameWindow, moving_kind};

pub(super) fn analyzer_rules_with_sliding_rescan()
-> Vec<Arc<dyn AnalyzerRule + Send + Sync + 'static>> {
    let mut rules = Analyzer::new().rules;
    rules.push(Arc::new(SlidingFrameReScan));
    rules
}

#[derive(Debug, Default)]
pub struct SlidingFrameReScan;

impl AnalyzerRule for SlidingFrameReScan {
    fn analyze(&self, plan: LogicalPlan, config: &ConfigOptions) -> DataFusionResult<LogicalPlan> {
        let door = Door::of(config);
        plan.transform_up_with_subqueries(|node| rewrite_plan(node, Seat::Sliding, door))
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
    fn analyze(&self, plan: LogicalPlan, config: &ConfigOptions) -> DataFusionResult<LogicalPlan> {
        let door = Door::of(config);
        plan.transform_up_with_subqueries(|node| rewrite_plan(node, Seat::Refilling, door))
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Door {
    Native,
    Spark { ansi: bool },
}

impl Door {
    fn of(config: &ConfigOptions) -> Self {
        config
            .extensions
            .get::<crate::spark_nullable::PartitionPruningAnsiConfig>()
            .map_or(Self::Native, |carrier| Self::Spark {
                ansi: carrier.enabled,
            })
    }

    fn ansi(self) -> bool {
        matches!(self, Self::Spark { ansi: true })
    }
}

fn rewrite_plan(
    plan: LogicalPlan,
    seat: Seat,
    door: Door,
) -> DataFusionResult<Transformed<LogicalPlan>> {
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
        let rewritten = expr.transform_up(|node| Ok(rewrite_expr(node, &schema, seat, door)))?;
        Ok(rewritten.update_data(|node| saved.restore(node)))
    })?;
    transformed.map_data(LogicalPlan::recompute_schema)
}

fn rewrite_expr(expr: Expr, schema: &DFSchema, seat: Seat, door: Door) -> Transformed<Expr> {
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
    let moving = moving_kind(
        aggregate,
        &fields,
        window.params.distinct,
        window
            .params
            .args
            .iter()
            .all(|arg| float_source(arg, schema)),
    );
    let literals = argument_literals(&window.params.args);
    let refills = frame_can_refill(&window.params.window_frame);
    let fun = match (seat, moving) {
        (Seat::Sliding, None)
            if needs_frame_rescan(aggregate, &literals, &fields, window.params.distinct) =>
        {
            WindowUDF::new_from_impl(ReScanAggregateWindow::new(
                Arc::clone(aggregate),
                window.params.distinct,
                literals,
                window.params.filter.is_some(),
                false,
            ))
        }
        (Seat::Sliding, None)
            if door != Door::Native
                && spark::lists_rows_between_offsets(
                    aggregate,
                    &fields,
                    &window.params.window_frame,
                ) =>
        {
            WindowUDF::new_from_impl(ReScanAggregateWindow {
                frames: Frames::Afresh,
                ..ReScanAggregateWindow::new(
                    Arc::clone(aggregate),
                    window.params.distinct,
                    literals,
                    window.params.filter.is_some(),
                    false,
                )
            })
        }
        (Seat::Refilling, Some(kind)) => WindowUDF::new_from_impl(MovingFrameWindow::new(
            Arc::clone(aggregate),
            kind,
            window.params.filter.is_some(),
            door,
            &window.params.window_frame,
        )),
        (Seat::Refilling, None) if refills => WindowUDF::new_from_impl(ReScanAggregateWindow::new(
            Arc::clone(aggregate),
            window.params.distinct,
            literals,
            window.params.filter.is_some(),
            true,
        )),
        (Seat::Refilling, None) if !guarded(aggregate) => {
            let counts = counts_valued_rows(
                aggregate,
                window.params.distinct,
                window.params.filter.is_some(),
            );
            let over_no_rows =
                answer_over_no_rows(aggregate, &literals, &fields, window.params.distinct);
            if !counts && over_no_rows.is_none() {
                return Transformed::no(expr);
            }
            let mut rewritten = window.as_ref().clone();
            rewritten.fun =
                WindowFunctionDefinition::AggregateUDF(Arc::new(AggregateUDF::new_from_impl(
                    SlidingGuard::new(Arc::clone(aggregate), counts, over_no_rows),
                )));
            return Transformed::yes(Expr::WindowFunction(Box::new(rewritten)));
        }
        _ => return Transformed::no(expr),
    };
    let mut rewritten = window.as_ref().clone();
    if let Some(predicate) = rewritten.params.filter.take() {
        rewritten.params.args.push(*predicate);
    }
    rewritten.fun = WindowFunctionDefinition::WindowUDF(Arc::new(fun));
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

fn float_source(arg: &Expr, schema: &DFSchema) -> bool {
    let source = match arg {
        Expr::Cast(cast) => cast.expr.as_ref(),
        Expr::TryCast(cast) => cast.expr.as_ref(),
        other => other,
    };
    source
        .get_type(schema)
        .is_ok_and(|data_type| data_type.is_floating())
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

fn answer_over_no_rows(
    aggregate: &AggregateUDF,
    literals: &[Option<ScalarValue>],
    fields: &[FieldRef],
    distinct: bool,
) -> Option<ScalarValue> {
    let exprs = synthetic_expressions(literals, fields);
    let schema = Schema::new(fields.to_vec());
    let fresh = build_accumulator(aggregate, fields, &exprs, &schema, distinct, false)
        .ok()?
        .evaluate()
        .ok()?;
    let returned = aggregate.return_field(fields).ok()?;
    let answered = aggregate.default_value(returned.data_type()).ok()?;
    (fresh != answered).then_some(fresh)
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
    reversible: bool,
    frames: Frames,
    planned: Planned,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Frames {
    Slid,
    Afresh,
}

#[derive(Debug, Clone, Default)]
struct Planned(OnceLock<Arc<FramePlan>>);

impl PartialEq for Planned {
    fn eq(&self, _other: &Self) -> bool {
        true
    }
}

impl Eq for Planned {}

impl Hash for Planned {
    fn hash<H: Hasher>(&self, _state: &mut H) {}
}

impl ReScanAggregateWindow {
    fn new(
        aggregate: Arc<AggregateUDF>,
        distinct: bool,
        literals: Vec<Option<ScalarValue>>,
        filtered: bool,
        reversible: bool,
    ) -> Self {
        Self {
            aggregate,
            signature: Signature::variadic_any(Volatility::Immutable),
            distinct,
            literals,
            filtered,
            reversible,
            frames: Frames::Slid,
            planned: Planned::default(),
        }
    }

    fn plan(&self, fields: &[FieldRef], ignore_nulls: bool) -> DataFusionResult<Arc<FramePlan>> {
        let cached = self.planned.0.get();
        if let Some(plan) = cached.filter(|plan| plan.serves(fields, ignore_nulls)) {
            return Ok(Arc::clone(plan));
        }
        let plan = Arc::new(FramePlan::new(FrameInputs {
            aggregate: Arc::clone(&self.aggregate),
            argument_count: fields.len(),
            fields: fields.to_vec(),
            exprs: synthetic_expressions(&self.literals, fields),
            schema: Arc::new(Schema::new(fields.to_vec())),
            distinct: self.distinct,
            ignore_nulls,
            filtered: self.filtered,
        })?);
        if cached.is_none() {
            self.planned.0.get_or_init(|| Arc::clone(&plan));
        }
        Ok(plan)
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
        let plan = self.plan(
            self.aggregate_fields(args.input_fields()),
            args.ignore_nulls(),
        )?;
        if plan.slides && self.frames == Frames::Slid {
            return Ok(Box::new(SlidingFrameEvaluator::new(plan)));
        }
        Ok(Box::new(FrameReScanEvaluator { plan }))
    }

    fn reverse_expr(&self) -> ReversedUDWF {
        match self.aggregate.reverse_udf() {
            ReversedUDAF::Identical if self.reversible => ReversedUDWF::Identical,
            ReversedUDAF::Reversed(reversed)
                if self.reversible
                    && self.aggregate.inner().order_sensitivity().is_insensitive() =>
            {
                ReversedUDWF::Reversed(Arc::new(WindowUDF::new_from_impl(Self::new(
                    reversed,
                    self.distinct,
                    self.literals.clone(),
                    self.filtered,
                    true,
                ))))
            }
            _ => ReversedUDWF::NotSupported,
        }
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

    fn probe_rows(&self, seed: &[Option<i64>]) -> DataFusionResult<Vec<ArrayRef>> {
        let seed: ArrayRef = Arc::new(Int64Array::from(seed.to_vec()));
        self.fields
            .iter()
            .zip(&self.exprs)
            .map(|(field, expr)| match expr.downcast_ref::<Literal>() {
                Some(literal) => literal.value().to_array_of_size(seed.len()),
                None => cast(&seed, field.data_type()).map_err(DataFusionError::from),
            })
            .collect()
    }

    fn restart_once_no_value_is_left(&self) -> Restart {
        match self.answers_wrong_after_its_last_value_left() {
            Ok(false) => Restart::Never,
            Ok(true) if self.ignores_rows_without_a_value().unwrap_or(false) => Restart::Afresh,
            _ => Restart::FromTheFrame,
        }
    }

    fn answers_wrong_after_its_last_value_left(&self) -> DataFusionResult<bool> {
        if self.answers_wrong_once_its_values_left(&[None])? {
            return Ok(true);
        }
        Ok(self.filtered && self.answers_wrong_once_its_values_left(&[])?)
    }

    fn answers_wrong_once_its_values_left(
        &self,
        staying: &[Option<i64>],
    ) -> DataFusionResult<bool> {
        let mut slid = self.sliding_accumulator()?;
        let mut fresh = self.sliding_accumulator()?;
        let entered: Vec<Option<i64>> = RESIDUE.iter().chain(staying).copied().collect();
        slid.update_batch(&self.probe_rows(&entered)?)?;
        for value in RESIDUE {
            slid.retract_batch(&self.probe_rows(&[value])?)?;
        }
        fresh.update_batch(&self.probe_rows(staying)?)?;
        if slid.evaluate()? != fresh.evaluate()? {
            return Ok(true);
        }
        let entering = self.probe_rows(&[Some(5), Some(7)])?;
        slid.update_batch(&entering)?;
        fresh.update_batch(&entering)?;
        Ok(slid.evaluate()? != fresh.evaluate()?)
    }

    fn ignores_rows_without_a_value(&self) -> DataFusionResult<bool> {
        let without = self.probe_rows(&[None])?;
        let mut kept = self.sliding_accumulator()?;
        let mut fresh = self.sliding_accumulator()?;
        kept.update_batch(&without)?;
        let entering = self.probe_rows(&[Some(5), Some(9), Some(7)])?;
        kept.update_batch(&entering)?;
        fresh.update_batch(&entering)?;
        if kept.evaluate()? != fresh.evaluate()? {
            return Ok(false);
        }
        for leaving in [without, self.probe_rows(&[Some(5)])?] {
            kept.retract_batch(&leaving)?;
            fresh.retract_batch(&leaving)?;
            if kept.evaluate()? != fresh.evaluate()? {
                return Ok(false);
            }
        }
        Ok(true)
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
struct FramePlan {
    inputs: FrameInputs,
    over_no_rows: Option<ScalarValue>,
    slides: bool,
    float_state: bool,
    restart: Restart,
}

impl FramePlan {
    fn new(inputs: FrameInputs) -> DataFusionResult<Self> {
        let over_no_rows = inputs.accumulator()?.evaluate().ok();
        let sliding = inputs
            .sliding_accumulator()
            .ok()
            .filter(|accumulator| accumulator.supports_retract_batch());
        let (slides, float_state, restart) = match sliding {
            Some(mut accumulator) => (
                true,
                keeps_float_state(&inputs.fields, accumulator.as_mut()),
                inputs.restart_once_no_value_is_left(),
            ),
            None => (false, false, Restart::Never),
        };
        Ok(Self {
            inputs,
            over_no_rows,
            slides,
            float_state,
            restart,
        })
    }

    fn serves(&self, fields: &[FieldRef], ignore_nulls: bool) -> bool {
        self.inputs.ignore_nulls == ignore_nulls && self.inputs.fields == fields
    }

    fn answer_over_no_rows(&self) -> DataFusionResult<ScalarValue> {
        match &self.over_no_rows {
            Some(answer) => Ok(answer.clone()),
            None => self.inputs.accumulator()?.evaluate(),
        }
    }
}

#[derive(Debug)]
struct FrameReScanEvaluator {
    plan: Arc<FramePlan>,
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
        if range.end <= range.start {
            return self.plan.answer_over_no_rows();
        }
        let inputs = &self.plan.inputs;
        let mut accumulator = inputs.accumulator()?;
        accumulator.update_batch(&inputs.rows(values, range)?)?;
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
            && same_columns(&self.columns, columns)
            && self.range.start <= range.start
            && self.range.end <= range.end
    }
}

fn same_columns(held: &[Weak<dyn Array>], columns: &[ArrayRef]) -> bool {
    held.len() == columns.len()
        && held
            .iter()
            .zip(columns)
            .all(|(held, column)| std::ptr::addr_eq(held.as_ptr(), Arc::as_ptr(column)))
}

const BIGINT_REACH: f64 = 9_223_372_036_854_775_808.0;

const RESIDUE: [Option<i64>; 2] = [Some(10_000_000_000_000_000), Some(1)];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Restart {
    Never,
    Afresh,
    FromTheFrame,
}

#[derive(Debug, Default)]
struct FloatScreen {
    columns: Vec<Weak<dyn Array>>,
    non_finite: bool,
    beyond_bigint: bool,
}

impl FloatScreen {
    fn refresh(&mut self, columns: &[ArrayRef]) {
        if same_columns(&self.columns, columns) {
            return;
        }
        self.columns = columns.iter().map(Arc::downgrade).collect();
        self.non_finite = holds_float(columns, |value| !value.is_finite());
        self.beyond_bigint = holds_float(columns, |value| {
            value.is_finite() && value.abs() > BIGINT_REACH
        });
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

fn holds_float(columns: &[ArrayRef], found: impl Fn(f64) -> bool) -> bool {
    columns.iter().any(|column| {
        let any = column.as_any();
        any.downcast_ref::<Float64Array>()
            .is_some_and(|array| array.values().iter().any(|value| found(*value)))
            || any
                .downcast_ref::<Float32Array>()
                .is_some_and(|array| array.values().iter().any(|value| found(f64::from(*value))))
    })
}

fn holds_non_finite(frame: &[ArrayRef]) -> bool {
    holds_float(frame, |value| !value.is_finite())
}

fn keeps_float_state(fields: &[FieldRef], accumulator: &mut dyn Accumulator) -> bool {
    fields.iter().any(|field| field.data_type().is_floating())
        && accumulator.state().is_ok_and(|state| {
            state
                .iter()
                .any(|value| matches!(value, ScalarValue::Float64(_) | ScalarValue::Float32(_)))
        })
}

fn holds_non_finite_state(accumulator: &mut dyn Accumulator) -> DataFusionResult<bool> {
    Ok(accumulator.state()?.iter().any(|value| match value {
        ScalarValue::Float64(Some(value)) => !value.is_finite(),
        ScalarValue::Float32(Some(value)) => !value.is_finite(),
        _ => false,
    }))
}

#[derive(Debug)]
struct SlidingFrameEvaluator {
    plan: Arc<FramePlan>,
    held: Option<HeldFrame>,
    screen: FloatScreen,
}

impl SlidingFrameEvaluator {
    fn new(plan: Arc<FramePlan>) -> Self {
        Self {
            plan,
            held: None,
            screen: FloatScreen::default(),
        }
    }

    fn counts_values(&self) -> bool {
        self.plan.restart != Restart::Never
    }

    fn enter(
        &self,
        accumulator: &mut dyn Accumulator,
        values: &[ArrayRef],
        rows: &Range<usize>,
    ) -> DataFusionResult<usize> {
        if rows.start >= rows.end {
            return Ok(0);
        }
        let frame = self.plan.inputs.rows(values, rows)?;
        accumulator.update_batch(&frame)?;
        Ok(if self.counts_values() {
            valued_rows(&frame)
        } else {
            0
        })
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
        let frame = self.plan.inputs.rows(values, rows)?;
        accumulator.retract_batch(&frame)?;
        let left = if self.counts_values() {
            valued_rows(&frame)
        } else {
            0
        };
        Ok((left, self.screen.non_finite && holds_non_finite(&frame)))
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
        if poisoned {
            return Ok(None);
        }
        if left > 0 && held.valued == 0 {
            if self.plan.restart != Restart::Afresh {
                return Ok(None);
            }
            held.accumulator = self.plan.inputs.sliding_accumulator()?;
            held.range = range.clone();
            return Ok(Some(held));
        }
        if self.plan.float_state
            && self.screen.beyond_bigint
            && range.start > held.range.start
            && holds_non_finite_state(held.accumulator.as_mut())?
        {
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
        let mut accumulator = self.plan.inputs.sliding_accumulator()?;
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
            return self.plan.answer_over_no_rows();
        }
        let columns = self.plan.inputs.input_columns(values)?;
        self.screen.refresh(columns);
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
#[path = "window_rescan_tests.rs"]
mod tests;
