use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};

use datafusion::arrow::array::{
    ArrayRef, AsArray, BooleanArray, Float64Array, Int64Array, StringArray,
};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{
    DataType, Field, FieldRef, Float64Type, Int64Type, IntervalMonthDayNano, Schema,
};
use datafusion::common::{Result as DataFusionResult, ScalarValue};
use datafusion::functions_aggregate::array_agg::array_agg_udaf;
use datafusion::functions_aggregate::average::avg_udaf;
use datafusion::functions_aggregate::bit_and_or_xor::{bit_or_udaf, bit_xor_udaf};
use datafusion::functions_aggregate::count::count_udaf;
use datafusion::functions_aggregate::first_last::first_value_udaf;
use datafusion::functions_aggregate::min_max::{max_udaf, min_udaf};
use datafusion::functions_aggregate::regr::{regr_count_udaf, regr_r2_udaf, regr_slope_udaf};
use datafusion::functions_aggregate::stddev::{stddev_pop_udaf, stddev_udaf};
use datafusion::functions_aggregate::sum::sum_udaf;
use datafusion::functions_aggregate::variance::{var_pop_udaf, var_samp_udaf};
use datafusion::logical_expr::function::{
    AccumulatorArgs, PartitionEvaluatorArgs, StateFieldsArgs,
};
use datafusion::logical_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, PartitionEvaluator, ReversedUDWF, Signature,
    Volatility, WindowFrame, WindowFrameBound, WindowFrameUnits, WindowUDFImpl,
};

use super::{
    FrameInputs, FramePlan, ReScanAggregateWindow, Restart, SlidingFrameEvaluator,
    frame_can_refill, synthetic_expressions,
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
    inputs_over(aggregate, &[data_type])
}

fn inputs_over(aggregate: Arc<AggregateUDF>, data_types: &[DataType]) -> FrameInputs {
    let fields: Vec<FieldRef> = data_types
        .iter()
        .enumerate()
        .map(|(index, data_type)| {
            Arc::new(Field::new(format!("x{index}"), data_type.clone(), true))
        })
        .collect();
    let exprs = synthetic_expressions(&vec![None; fields.len()], &fields);
    FrameInputs {
        aggregate,
        schema: Arc::new(Schema::new(fields.clone())),
        argument_count: fields.len(),
        fields,
        exprs,
        distinct: false,
        ignore_nulls: false,
        filtered: false,
    }
}

fn sliding(inputs: FrameInputs) -> SlidingFrameEvaluator {
    SlidingFrameEvaluator::new(Arc::new(FramePlan::new(inputs).expect("a plan")))
}

fn doubles(values: &[Option<f64>]) -> ArrayRef {
    Arc::new(Float64Array::from(values.to_vec()))
}

fn longs(values: &[Option<i64>]) -> ArrayRef {
    Arc::new(Int64Array::from(values.to_vec()))
}

fn answers(
    evaluator: &mut dyn PartitionEvaluator,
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

fn evaluator_from(
    wrapper: &ReScanAggregateWindow,
    data_types: &[DataType],
    ignore_nulls: bool,
) -> Box<dyn PartitionEvaluator> {
    let fields = inputs_over(Arc::clone(&wrapper.aggregate), data_types).fields;
    let exprs = synthetic_expressions(&vec![None; fields.len()], &fields);
    let args = PartitionEvaluatorArgs::new(&exprs, &fields, false, ignore_nulls);
    wrapper.partition_evaluator(args).expect("an evaluator")
}

fn evaluator_over(
    aggregate: Arc<AggregateUDF>,
    data_types: &[DataType],
) -> Box<dyn PartitionEvaluator> {
    let literals = vec![None; data_types.len()];
    let wrapper = ReScanAggregateWindow::new(aggregate, false, literals, false, true);
    evaluator_from(&wrapper, data_types, false)
}

fn evaluator_of(aggregate: Arc<AggregateUDF>, data_type: DataType) -> String {
    format!("{:?}", evaluator_over(aggregate, &[data_type]))
}

#[test]
fn an_accumulator_that_retracts_slides_and_one_that_cannot_re_scans() {
    assert!(evaluator_of(sum_udaf(), DataType::Float64).starts_with("SlidingFrameEvaluator"));
    assert!(evaluator_of(min_udaf(), DataType::Int64).starts_with("SlidingFrameEvaluator"));
    assert!(evaluator_of(bit_or_udaf(), DataType::Int64).starts_with("FrameReScanEvaluator"));
}

#[test]
fn a_frame_that_holds_no_row_answers_the_aggregate_over_no_rows_not_its_sliding_accumulator() {
    let mut distinct = inputs(sum_udaf(), DataType::Int64);
    distinct.distinct = true;
    let values = [longs(&[Some(1), Some(2), Some(10)])];
    assert_eq!(
        answers(
            &mut sliding(distinct),
            &values,
            &[0..0, 0..1, 1..1, 1..3, 3..3]
        ),
        vec![
            ScalarValue::Int64(None),
            ScalarValue::Int64(Some(1)),
            ScalarValue::Int64(None),
            ScalarValue::Int64(Some(12)),
            ScalarValue::Int64(None),
        ]
    );
}

#[test]
fn an_infinity_that_leaves_the_frame_takes_its_poison_with_it() {
    let values = [doubles(&[
        Some(1.0),
        Some(f64::INFINITY),
        Some(2.0),
        Some(3.0),
    ])];
    let frames = [0..1, 0..2, 1..3, 2..4];
    for (aggregate, last) in [(sum_udaf(), 5.0), (avg_udaf(), 2.5), (var_pop_udaf(), 0.25)] {
        let found = answers(
            &mut sliding(inputs(aggregate, DataType::Float64)),
            &values,
            &frames,
        );
        let not_finite = |answer: &ScalarValue| matches!(answer, ScalarValue::Float64(Some(value)) if !value.is_finite());
        assert!(not_finite(&found[1]) && not_finite(&found[2]), "{found:?}");
        assert_eq!(found[3], ScalarValue::Float64(Some(last)), "{found:?}");
    }
}

#[test]
fn a_sum_that_overflowed_to_infinity_is_rebuilt_once_a_large_value_left() {
    let values = [doubles(&[Some(1e308), Some(1e308), Some(1.0)])];
    assert_eq!(
        answers(&mut sum_of_doubles(), &values, &[0..1, 0..2, 1..3]),
        sums(&[Some(1e308), Some(f64::INFINITY), Some(1e308)])
    );
}

#[test]
fn an_infinity_that_leaves_while_only_nulls_stay_is_not_carried_into_the_next_value() {
    let values = [doubles(&[Some(f64::INFINITY), None, Some(5.0)])];
    assert_eq!(
        answers(&mut sum_of_doubles(), &values, &[0..1, 0..2, 1..2, 1..3]),
        sums(&[Some(f64::INFINITY), Some(f64::INFINITY), None, Some(5.0)])
    );
}

static STATE_ASKED: AtomicUsize = AtomicUsize::new(0);

static ROWS_FED: AtomicUsize = AtomicUsize::new(0);

static BUILT: AtomicUsize = AtomicUsize::new(0);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Counted {
    StateAsked,
    RowsFed,
    Built,
}

impl Counted {
    fn built(self) {
        if self == Self::Built {
            BUILT.fetch_add(1, AtomicOrdering::SeqCst);
        }
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Counting {
    inner: Arc<AggregateUDF>,
    counted: Counted,
}

impl AggregateUDFImpl for Counting {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn signature(&self) -> &Signature {
        self.inner.signature()
    }

    fn return_type(&self, arg_types: &[DataType]) -> DataFusionResult<DataType> {
        self.inner.return_type(arg_types)
    }

    fn accumulator(&self, args: AccumulatorArgs) -> DataFusionResult<Box<dyn Accumulator>> {
        self.counted.built();
        Ok(Box::new(CountingAccumulator {
            inner: self.inner.accumulator(args)?,
            counted: self.counted,
        }))
    }

    fn create_sliding_accumulator(
        &self,
        args: AccumulatorArgs,
    ) -> DataFusionResult<Box<dyn Accumulator>> {
        self.counted.built();
        Ok(Box::new(CountingAccumulator {
            inner: self.inner.create_sliding_accumulator(args)?,
            counted: self.counted,
        }))
    }

    fn state_fields(&self, args: StateFieldsArgs) -> DataFusionResult<Vec<FieldRef>> {
        self.inner.state_fields(args)
    }
}

fn counting(inner: Arc<AggregateUDF>, counted: Counted) -> Arc<AggregateUDF> {
    Arc::new(AggregateUDF::new_from_impl(Counting { inner, counted }))
}

#[derive(Debug)]
struct CountingAccumulator {
    inner: Box<dyn Accumulator>,
    counted: Counted,
}

impl Accumulator for CountingAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> DataFusionResult<()> {
        if self.counted == Counted::RowsFed {
            let rows = values.first().map_or(0, |column| column.len());
            ROWS_FED.fetch_add(rows, AtomicOrdering::SeqCst);
        }
        self.inner.update_batch(values)
    }

    fn retract_batch(&mut self, values: &[ArrayRef]) -> DataFusionResult<()> {
        self.inner.retract_batch(values)
    }

    fn supports_retract_batch(&self) -> bool {
        self.inner.supports_retract_batch()
    }

    fn evaluate(&mut self) -> DataFusionResult<ScalarValue> {
        self.inner.evaluate()
    }

    fn state(&mut self) -> DataFusionResult<Vec<ScalarValue>> {
        if self.counted == Counted::StateAsked {
            STATE_ASKED.fetch_add(1, AtomicOrdering::SeqCst);
        }
        self.inner.state()
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> DataFusionResult<()> {
        self.inner.merge_batch(states)
    }

    fn size(&self) -> usize {
        self.inner.size()
    }
}

#[test]
fn only_a_double_column_beyond_the_reach_of_a_bigint_has_the_state_checked_as_rows_leave() {
    let counted = counting(sum_udaf(), Counted::StateAsked);
    let mut evaluator = sliding(inputs(counted, DataType::Float64));
    let frames = [0..2, 1..3, 2..4, 3..5];
    for (column, expected, asked) in [
        (
            [Some(1.5), Some(-2.0), Some(3.0), Some(4.0), Some(0.25)],
            [Some(-0.5), Some(1.0), Some(7.0), Some(4.25)],
            false,
        ),
        (
            [
                Some(1.5),
                Some(f64::INFINITY),
                Some(2.0),
                Some(4.0),
                Some(0.25),
            ],
            [
                Some(f64::INFINITY),
                Some(f64::INFINITY),
                Some(6.0),
                Some(4.25),
            ],
            false,
        ),
        (
            [Some(1.5), Some(-2.0), Some(3.0), Some(4.0), Some(1e19)],
            [Some(-0.5), Some(1.0), Some(7.0), Some(4.0 + 1e19)],
            true,
        ),
    ] {
        let before = STATE_ASKED.load(AtomicOrdering::SeqCst);
        assert_eq!(
            answers(&mut evaluator, &[doubles(&column)], &frames),
            sums(&expected),
            "{column:?}"
        );
        assert_eq!(
            STATE_ASKED.load(AtomicOrdering::SeqCst) > before,
            asked,
            "{column:?}"
        );
    }
}

fn agrees_with_spark(found: &ScalarValue, spark: &str) -> bool {
    if found.is_null() || spark == "NULL" {
        return found.is_null() && spark == "NULL";
    }
    let found = found.to_string();
    match (found.parse::<f64>(), spark.parse::<f64>()) {
        (Ok(found), Ok(spark)) => {
            (found - spark).abs() <= (1e-9 * found.abs().max(spark.abs())).max(1e-12)
        }
        _ => found == spark,
    }
}

fn spark_column(text: &str, data_type: &DataType) -> ArrayRef {
    let words: Vec<Option<&str>> = text
        .split(' ')
        .map(|word| (word != "NULL").then_some(word))
        .collect();
    cast(&StringArray::from(words), data_type).expect("a column")
}

const SPARK_ON_A_RESIDUE: [&str; 19] = [
    "sum x NULL 1048576.0 1048576.3 0.3 NULL 0.001 0.003 0.002",
    "avg x NULL 1048576.0 524288.15 0.3 NULL 0.001 0.0015 0.002",
    "count x 0 1 2 1 0 1 2 1",
    "min x NULL 1048576.0 0.3 0.3 NULL 0.001 0.001 0.002",
    "max x NULL 1048576.0 1048576.0 0.3 NULL 0.001 0.002 0.002",
    "var_pop x NULL 0.0 274877749657.62247 0.0 NULL 0.0 2.5e-07 0.0",
    "var_samp x NULL NULL 549755499315.24493 NULL NULL NULL 5e-07 NULL",
    "stddev x NULL NULL 741454.9880574308 NULL NULL NULL 0.0007071067811865475 NULL",
    "stddev_pop x NULL 0.0 524287.85 0.0 NULL 0.0 0.0005 0.0",
    "regr_count xv 0 1 2 1 0 1 2 1",
    "regr_slope xv NULL NULL -1048575.7000000001 NULL NULL NULL 0.001 NULL",
    "regr_r2 xv NULL NULL 1.0 NULL NULL NULL 1.0 NULL",
    "sum l NULL 1048576 1048579 3 NULL 1 3 2",
    "count l 0 1 2 1 0 1 2 1",
    "min l NULL 1048576 3 3 NULL 1 1 2",
    "max l NULL 1048576 1048576 3 NULL 1 2 2",
    "bit_xor l NULL 1048576 1048579 3 NULL 1 3 2",
    "min w NULL k1048576 k1048576 k3 NULL k1 k1 k2",
    "max w NULL k1048576 k3 k3 NULL k1 k2 k2",
];

const RESIDUE_FRAMES: [Range<usize>; 8] = [0..0, 0..1, 0..2, 1..3, 2..4, 3..5, 4..6, 5..7];

fn residue_column(name: char) -> ArrayRef {
    let (double, long, utf8) = (DataType::Float64, DataType::Int64, DataType::Utf8);
    match name {
        'x' => spark_column("1048576 0.3 NULL NULL 0.001 0.002 NULL NULL", &double),
        'v' => spark_column("1 2 3 4 5 6 7 8", &double),
        'l' => spark_column("1048576 3 NULL NULL 1 2 NULL NULL", &long),
        _ => spark_column("k1048576 k3 NULL NULL k1 k2 NULL NULL", &utf8),
    }
}

fn recorded(case: &str) -> &'static str {
    SPARK_ON_A_RESIDUE
        .iter()
        .find_map(|recorded| recorded.strip_prefix(case))
        .expect("a recorded case")
}

fn agrees_with_spark_rows(found: &[ScalarValue], rows: &str) -> bool {
    let spark: Vec<&str> = rows.split(' ').collect();
    found.len() == spark.len()
        && found
            .iter()
            .zip(spark)
            .all(|(found, spark)| agrees_with_spark(found, spark))
}

#[test]
fn every_aggregate_answers_sparks_rows_once_a_residue_is_left_in_a_frame_without_a_value() {
    let aggregates = [
        sum_udaf(),
        avg_udaf(),
        count_udaf(),
        min_udaf(),
        max_udaf(),
        var_pop_udaf(),
        var_samp_udaf(),
        stddev_udaf(),
        stddev_pop_udaf(),
        regr_count_udaf(),
        regr_slope_udaf(),
        regr_r2_udaf(),
        bit_xor_udaf(),
    ];
    for case in SPARK_ON_A_RESIDUE {
        let (name, case_rest) = case.split_once(' ').expect("a name");
        let (names, rows) = case_rest.split_once(' ').expect("columns");
        let aggregate = aggregates
            .iter()
            .find(|aggregate| {
                aggregate.name() == name || aggregate.aliases().iter().any(|alias| alias == name)
            })
            .expect("an aggregate of the case");
        let columns: Vec<ArrayRef> = names.chars().map(residue_column).collect();
        let data_types: Vec<DataType> = columns
            .iter()
            .map(|column| column.data_type().clone())
            .collect();
        let mut evaluator = evaluator_over(Arc::clone(aggregate), &data_types);
        let found = answers(evaluator.as_mut(), &columns, &RESIDUE_FRAMES);
        assert!(agrees_with_spark_rows(&found, rows), "{case}: {found:?}");
    }
}

#[test]
fn an_exact_state_keeps_its_saving_and_an_inexact_one_starts_afresh_once_no_value_is_left() {
    let restart = |aggregate: &Arc<AggregateUDF>, data_type: &DataType| {
        inputs(Arc::clone(aggregate), data_type.clone()).restart_once_no_value_is_left()
    };
    let decimal = DataType::Decimal128(38, 10);
    for (aggregate, data_type, expected) in [
        (count_udaf(), DataType::Float64, Restart::Never),
        (sum_udaf(), DataType::Int64, Restart::Never),
        (sum_udaf(), decimal.clone(), Restart::Never),
        (avg_udaf(), decimal, Restart::Never),
        (sum_udaf(), DataType::Float64, Restart::Afresh),
        (avg_udaf(), DataType::Float64, Restart::Afresh),
        (var_pop_udaf(), DataType::Float64, Restart::Afresh),
    ] {
        assert_eq!(restart(&aggregate, &data_type), expected, "{aggregate:?}");
    }
}

#[test]
fn a_filtered_aggregate_also_restarts_when_it_answers_wrong_once_no_value_is_left_behind() {
    let verdict = |aggregate: Arc<AggregateUDF>, data_type: DataType, filtered: bool| {
        let mut probed = inputs(aggregate, data_type);
        probed.filtered = filtered;
        probed
            .answers_wrong_after_its_last_value_left()
            .expect("probed")
    };
    for data_type in [DataType::Int64, DataType::Float64, DataType::Utf8] {
        assert!(verdict(max_udaf(), data_type.clone(), true), "{data_type}");
        assert!(
            !verdict(max_udaf(), data_type.clone(), false),
            "{data_type}"
        );
    }
    for aggregate in [sum_udaf(), avg_udaf()] {
        assert!(
            verdict(Arc::clone(&aggregate), DataType::Float64, true),
            "{}",
            aggregate.name()
        );
    }
    assert!(!verdict(count_udaf(), DataType::Float64, true));
}

#[test]
fn a_filtered_max_that_keeps_rows_without_a_value_restarts_from_the_rows_of_its_frame() {
    let mut filtered = inputs(max_udaf(), DataType::Float64);
    filtered.filtered = true;
    assert_eq!(
        filtered.restart_once_no_value_is_left(),
        Restart::FromTheFrame
    );
    let mask: ArrayRef = Arc::new(BooleanArray::from(vec![Some(true); 6]));
    let values = [
        doubles(&[Some(9.0), None, None, Some(7.0), Some(2.0), Some(1.0)]),
        mask,
    ];
    assert_eq!(
        answers(
            &mut sliding(filtered),
            &values,
            &[0..0, 0..1, 0..2, 1..3, 2..4, 3..5]
        ),
        sums(&[None, Some(9.0), Some(9.0), None, Some(7.0), Some(7.0)])
    );
}

#[test]
fn a_restart_once_no_value_is_left_reads_no_row_of_the_frame_again_however_wide_it_is() {
    let counted = counting(sum_udaf(), Counted::RowsFed);
    for nulls in [2, 200] {
        let mut column = vec![Some(5.0)];
        column.extend(std::iter::repeat_n(None, nulls + 1));
        column.extend([Some(7.0), None]);
        let frames: Vec<Range<usize>> = (1..=column.len())
            .map(|key| key.saturating_sub(nulls + 2)..key - 1)
            .collect();
        let mut spark = vec![None];
        spark.extend(std::iter::repeat_n(Some(5.0), nulls + 1));
        spark.extend([None, Some(7.0)]);
        let mut evaluator = sliding(inputs(Arc::clone(&counted), DataType::Float64));
        let before = ROWS_FED.load(AtomicOrdering::SeqCst);
        assert_eq!(
            answers(&mut evaluator, &[doubles(&column)], &frames),
            sums(&spark),
            "{nulls}"
        );
        assert_eq!(
            ROWS_FED.load(AtomicOrdering::SeqCst) - before,
            column.len() - 1,
            "{nulls}"
        );
    }
}

#[test]
fn a_window_expression_decides_its_frame_once_and_anew_only_for_other_inputs() {
    let counted = counting(sum_udaf(), Counted::Built);
    let wrapper = ReScanAggregateWindow::new(counted, false, vec![None], false, true);
    let evaluator = |data_type: DataType, ignore_nulls: bool| {
        evaluator_from(&wrapper, &[data_type], ignore_nulls)
    };
    let built = || BUILT.load(AtomicOrdering::SeqCst);
    let before = built();
    evaluator(DataType::Float64, false);
    let decided = built();
    (0..50).for_each(|_| drop(evaluator(DataType::Float64, false)));
    assert!(decided > before);
    assert_eq!(built(), decided);
    evaluator(DataType::Float64, true);
    let ignoring = built();
    assert!(ignoring > decided);
    let mut summed = evaluator(DataType::Int64, false);
    assert!(built() > ignoring);
    let found = answers(summed.as_mut(), &[residue_column('l')], &RESIDUE_FRAMES);
    let spark = recorded("sum l ");
    assert!(agrees_with_spark_rows(&found, spark), "{found:?}");
}

#[test]
fn a_filtered_max_answers_null_once_no_row_that_passes_its_filter_is_left_in_the_frame() {
    let mut filtered = inputs(max_udaf(), DataType::Float64);
    filtered.filtered = true;
    let mask: ArrayRef = Arc::new(BooleanArray::from(vec![
        Some(true),
        Some(false),
        Some(false),
        Some(true),
    ]));
    let values = [doubles(&[Some(5.0), Some(7.0), Some(3.0), Some(9.0)]), mask];
    assert_eq!(
        answers(&mut sliding(filtered), &values, &[0..2, 1..3, 2..4]),
        sums(&[Some(5.0), None, Some(9.0)])
    );
}

static MADE_UP_BUILDS: AtomicUsize = AtomicUsize::new(0);

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct MadeUpSum {
    signature: Signature,
    stale: bool,
}

impl AggregateUDFImpl for MadeUpSum {
    fn name(&self) -> &str {
        if self.stale {
            "made_up_stale_sum"
        } else {
            "made_up_sum"
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DataFusionResult<DataType> {
        Ok(DataType::Int64)
    }

    fn accumulator(&self, _args: AccumulatorArgs) -> DataFusionResult<Box<dyn Accumulator>> {
        MADE_UP_BUILDS.fetch_add(1, AtomicOrdering::SeqCst);
        Ok(Box::new(MadeUpSumAccumulator {
            stale: self.stale,
            ..MadeUpSumAccumulator::default()
        }))
    }

    fn create_sliding_accumulator(
        &self,
        args: AccumulatorArgs,
    ) -> DataFusionResult<Box<dyn Accumulator>> {
        self.accumulator(args)
    }

    fn state_fields(&self, args: StateFieldsArgs) -> DataFusionResult<Vec<FieldRef>> {
        Ok(vec![Arc::new(Field::new(
            format!("{}[sum]", args.name),
            DataType::Int64,
            true,
        ))])
    }
}

#[derive(Debug, Default)]
struct MadeUpSumAccumulator {
    stale: bool,
    sum: i64,
    count: usize,
    last: Option<i64>,
}

impl Accumulator for MadeUpSumAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> DataFusionResult<()> {
        for value in values[0].as_primitive::<Int64Type>().iter().flatten() {
            self.sum += value;
            self.count += 1;
            self.last = Some(self.sum);
        }
        Ok(())
    }

    fn retract_batch(&mut self, values: &[ArrayRef]) -> DataFusionResult<()> {
        for value in values[0].as_primitive::<Int64Type>().iter().flatten() {
            self.sum -= value;
            self.count -= 1;
        }
        Ok(())
    }

    fn supports_retract_batch(&self) -> bool {
        true
    }

    fn evaluate(&mut self) -> DataFusionResult<ScalarValue> {
        Ok(ScalarValue::Int64(match (self.count, self.stale) {
            (0, true) => self.last,
            (0, false) => None,
            _ => Some(self.sum),
        }))
    }

    fn state(&mut self) -> DataFusionResult<Vec<ScalarValue>> {
        Ok(vec![self.evaluate()?])
    }

    fn merge_batch(&mut self, _states: &[ArrayRef]) -> DataFusionResult<()> {
        Ok(())
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self)
    }
}

#[test]
fn a_made_up_retracting_aggregate_restarts_after_its_last_value_left_only_when_it_answers_wrong() {
    let values = [longs(&[Some(5), None, None, Some(7), None])];
    let frames = [0..1, 0..2, 1..3, 2..4, 3..5, 4..5];
    let expected: Vec<ScalarValue> = [Some(5), Some(5), None, Some(7), Some(7), None]
        .into_iter()
        .map(ScalarValue::Int64)
        .collect();
    for (stale, builds) in [(false, 1), (true, 3)] {
        let aggregate = Arc::new(AggregateUDF::new_from_impl(MadeUpSum {
            signature: Signature::exact(vec![DataType::Int64], Volatility::Immutable),
            stale,
        }));
        let mut evaluator = sliding(inputs(aggregate, DataType::Int64));
        let before = MADE_UP_BUILDS.load(AtomicOrdering::SeqCst);
        assert_eq!(
            answers(&mut evaluator, &values, &frames),
            expected,
            "stale {stale}"
        );
        assert_eq!(
            MADE_UP_BUILDS.load(AtomicOrdering::SeqCst) - before,
            builds,
            "stale {stale}"
        );
    }
}

#[test]
fn a_wrapper_from_the_refilling_seat_reverses_as_an_aggregate_whose_answer_ignores_row_order() {
    let reversal = |aggregate: Arc<AggregateUDF>, reversible: bool| {
        ReScanAggregateWindow::new(aggregate, false, vec![None], false, reversible).reverse_expr()
    };
    assert!(matches!(
        reversal(sum_udaf(), true),
        ReversedUDWF::Identical
    ));
    assert!(matches!(
        reversal(min_udaf(), true),
        ReversedUDWF::Identical
    ));
    assert!(matches!(
        reversal(array_agg_udaf(), true),
        ReversedUDWF::NotSupported
    ));
    assert!(matches!(
        reversal(first_value_udaf(), true),
        ReversedUDWF::NotSupported
    ));
    assert!(matches!(
        reversal(sum_udaf(), false),
        ReversedUDWF::NotSupported
    ));
}
