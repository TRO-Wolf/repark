#![allow(clippy::cast_possible_truncation, clippy::cast_precision_loss)]

use std::ops::Range;
use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, BooleanArray, Float64Array};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::Result as DataFusionResult;
use datafusion::functions_aggregate::average::avg_udaf;
use datafusion::functions_aggregate::correlation::corr_udaf;
use datafusion::functions_aggregate::count::count_udaf;
use datafusion::functions_aggregate::regr::{regr_count_udaf, regr_slope_udaf};
use datafusion::functions_aggregate::stddev::stddev_udaf;
use datafusion::functions_aggregate::sum::sum_udaf;
use datafusion::functions_aggregate::variance::var_samp_udaf;
use datafusion::logical_expr::{AggregateUDF, WindowFrame};

use super::super::Door;
use super::super::spark::{Columns, Moving, SPARK_DIGITS_WIDTH, spark_answer};
use super::super::states::{MomentState, PairState, Running, SumState};
use super::{MovingEvaluator, MovingFrameWindow, moving_kind};

fn doubles(values: &[Option<f64>]) -> ArrayRef {
    Arc::new(Float64Array::from(values.to_vec()))
}

fn valued(values: &[f64]) -> ArrayRef {
    Arc::new(Float64Array::from(values.to_vec()))
}

fn fields(data_type: &DataType, count: usize) -> Vec<FieldRef> {
    (0..count)
        .map(|index| Arc::new(Field::new(format!("a{index}"), data_type.clone(), true)))
        .collect()
}

fn preceding(rows: usize, preceding: usize) -> Vec<Range<usize>> {
    (0..rows)
        .map(|row| row.saturating_sub(preceding)..row + 1)
        .collect()
}

fn following(rows: usize, following: usize) -> Vec<Range<usize>> {
    (0..rows)
        .map(|row| row..(row + following + 1).min(rows))
        .collect()
}

fn range_frame() -> WindowFrame {
    WindowFrame::new(Some(false))
}

fn framed<S: Running>(
    kind: Moving,
    filtered: bool,
    ansi: bool,
    reversed: bool,
    frame: &WindowFrame,
) -> MovingEvaluator<S> {
    MovingEvaluator::new(
        &MovingFrameWindow::new(sum_udaf(), kind, filtered, Door::Spark { ansi }, frame),
        reversed,
    )
}

fn evaluator<S: Running>(
    kind: Moving,
    filtered: bool,
    ansi: bool,
    reversed: bool,
) -> MovingEvaluator<S> {
    framed(kind, filtered, ansi, reversed, &range_frame())
}

fn run<S: Running>(
    kind: Moving,
    values: &[ArrayRef],
    frames: &[Range<usize>],
    reversed: bool,
    ansi: bool,
) -> DataFusionResult<Vec<Option<f64>>> {
    let filtered = values.len() > kind.arguments();
    let mut moving = evaluator::<S>(kind, filtered, ansi, reversed);
    frames
        .iter()
        .map(|frame| moving.answer(values, frame))
        .collect()
}

fn bits(answers: &[Option<f64>]) -> Vec<Option<u64>> {
    answers
        .iter()
        .map(|answer| answer.map(f64::to_bits))
        .collect()
}

fn within(found: Option<f64>, expected: Option<f64>, bar: f64) -> bool {
    match (found, expected) {
        (None, None) => true,
        (Some(found), Some(expected)) if expected.is_nan() => found.is_nan(),
        (Some(found), Some(expected)) if expected == 0.0 => found.to_bits() == expected.to_bits(),
        (Some(found), Some(expected)) => {
            found.signum() == expected.signum() && (found - expected).abs() <= bar * expected.abs()
        }
        _ => false,
    }
}

const TENTHS: [f64; 7] = [0.1, 0.2, 0.3, 0.4, 0.5, 0.7, 1.1];

#[test]
fn a_double_aggregate_over_a_moving_frame_takes_the_moving_evaluator_and_an_exact_one_does_not() {
    let double = fields(&DataType::Float64, 1);
    let pair = fields(&DataType::Float64, 2);
    assert_eq!(
        moving_kind(&sum_udaf(), &double, false, true),
        Some(Moving::Sum)
    );
    assert_eq!(
        moving_kind(&avg_udaf(), &double, false, true),
        Some(Moving::Avg)
    );
    assert_eq!(
        moving_kind(&var_samp_udaf(), &double, false, true),
        Some(Moving::VarSamp)
    );
    assert_eq!(
        moving_kind(&stddev_udaf(), &double, false, true),
        Some(Moving::StddevSamp)
    );
    assert_eq!(
        moving_kind(&regr_slope_udaf(), &pair, false, true),
        Some(Moving::RegrSlope)
    );
    assert_eq!(
        moving_kind(&corr_udaf(), &pair, false, true),
        Some(Moving::Corr)
    );
    assert_eq!(moving_kind(&sum_udaf(), &double, true, true), None);
    assert_eq!(
        moving_kind(&sum_udaf(), &fields(&DataType::Int64, 1), false, true),
        None
    );
    assert_eq!(moving_kind(&count_udaf(), &double, false, true), None);
    assert_eq!(moving_kind(&regr_count_udaf(), &pair, false, true), None);
}

#[test]
fn try_sum_and_try_avg_over_a_float_take_the_moving_evaluator_and_over_an_integer_do_not() {
    let double = fields(&DataType::Float64, 1);
    let tried_sum = AggregateUDF::clone(&sum_udaf()).with_aliases(["try_sum"]);
    let tried_avg = AggregateUDF::clone(&avg_udaf()).with_aliases(["try_avg"]);
    assert_eq!(
        moving_kind(&tried_sum, &double, false, true),
        Some(Moving::Sum)
    );
    assert_eq!(
        moving_kind(&tried_avg, &double, false, true),
        Some(Moving::Avg)
    );
    assert_eq!(moving_kind(&tried_sum, &double, false, false), None);
    assert_eq!(moving_kind(&tried_avg, &double, false, false), None);
    assert_eq!(
        moving_kind(&avg_udaf(), &double, false, false),
        Some(Moving::Avg)
    );
}

#[test]
fn a_small_frame_sums_in_sparks_order_to_sparks_last_bit() {
    let values = [valued(&TENTHS)];
    let sums = run::<SumState>(Moving::Sum, &values, &preceding(7, 2), false, true).unwrap();
    let spark = [
        0.1,
        0.300_000_000_000_000_04,
        0.600_000_000_000_000_1,
        0.9,
        1.2,
        1.6,
        2.3,
    ];
    assert_eq!(bits(&sums), bits(&spark.map(Some)));
    let averages = run::<SumState>(Moving::Avg, &values, &preceding(7, 3), false, true).unwrap();
    let spark = [
        0.1,
        0.150_000_000_000_000_02,
        0.200_000_000_000_000_04,
        0.25,
        0.35,
        0.475,
        0.675,
    ];
    assert_eq!(bits(&averages), bits(&spark.map(Some)));
}

#[test]
fn a_reversed_small_frame_sums_from_the_first_row_of_its_frame_in_the_window_order() {
    let values = [valued(&TENTHS)];
    let sums = run::<SumState>(Moving::Sum, &values, &following(7, 2), true, true).unwrap();
    let spark = [0.6, 0.899_999_999_999_999_9, 1.2, 1.6, 2.3, 1.8, 1.1];
    assert_eq!(bits(&sums), bits(&spark.map(Some)));
}

fn absorbed() -> Vec<f64> {
    let mut values = vec![1e16];
    values.extend(std::iter::repeat_n(1.0, 250));
    values.push(-1e16);
    values.extend(std::iter::repeat_n(0.0, 60));
    values
}

fn exact_sum(values: &[f64], frame: &Range<usize>) -> f64 {
    values[frame.clone()]
        .iter()
        .map(|value| *value as i128)
        .sum::<i128>() as f64
}

#[test]
fn a_sum_whose_ones_spark_absorbs_answers_the_exact_sum_of_its_frame() {
    let series = absorbed();
    assert!(series.len() > SPARK_DIGITS_WIDTH + 1);
    let frames = preceding(series.len(), 300);
    let sums = run::<SumState>(Moving::Sum, &[valued(&series)], &frames, false, true).unwrap();
    for (row, (sum, frame)) in sums.iter().zip(&frames).enumerate() {
        let spark = match row {
            0..=250 => 1e16,
            251..=300 => 0.0,
            301 => -9_999_999_999_999_750.0,
            302..=304 => -9_999_999_999_999_752.0,
            305 => -9_999_999_999_999_754.0,
            306..=308 => -9_999_999_999_999_756.0,
            309 => -9_999_999_999_999_758.0,
            _ => -9_999_999_999_999_760.0,
        };
        let exact = exact_sum(&series, frame);
        let expected = if frame.len() <= SPARK_DIGITS_WIDTH {
            spark
        } else {
            exact
        };
        assert_eq!(
            sum.map(f64::to_bits),
            Some(expected.to_bits()),
            "row {row}: {sum:?} where the exact sum is {exact} and Spark answers {spark}"
        );
        assert!((exact - spark).abs() >= (sum.unwrap_or(f64::NAN) - exact).abs());
        if row > 300 {
            assert_eq!(
                spark.to_bits(),
                exact.to_bits(),
                "row {row}: Spark adds the ones before the large value and rounds once"
            );
        }
    }
    assert!(sums[251..=300].iter().all(|sum| *sum == Some(250.0)));
}

fn exact_variance(values: &[f64], frame: &Range<usize>, scale: i32, sample: bool) -> f64 {
    let rows = frame.len() as i128;
    let integers: Vec<i128> = values[frame.clone()]
        .iter()
        .map(|value| (value * 2f64.powi(scale)) as i128)
        .collect();
    let total: i128 = integers.iter().sum();
    let squares: i128 = integers.iter().map(|value| value * value).sum();
    let spread = rows * squares - total * total;
    let divisor = if sample {
        rows * (rows - 1)
    } else {
        rows * rows
    };
    spread as f64 / divisor as f64 / 2f64.powi(2 * scale)
}

fn ulps(found: f64, expected: f64) -> u64 {
    found.to_bits().abs_diff(expected.to_bits())
}

#[test]
fn a_variance_whose_mean_is_far_from_its_spread_answers_the_exact_variance() {
    let far: Vec<f64> = (1..=8).map(|step| 1e9 + 0.1 * f64::from(step)).collect();
    let frames = preceding(8, 2);
    let found = run::<MomentState>(Moving::VarSamp, &[valued(&far)], &frames, false, true).unwrap();
    let spark = [
        None,
        Some(0.005_000_002_384_186_075),
        Some(0.009_999_986_886_985_113),
        Some(0.009_999_992_847_445_09),
        Some(0.010_000_010_728_839_232),
        Some(0.009_999_998_807_907_437),
        Some(0.010_000_010_728_839_232),
        Some(0.009_999_986_886_985_113),
    ];
    assert_eq!(found[0], None);
    for row in 1..8 {
        let exact = exact_variance(&far, &frames[row], 23, true);
        let mine = found[row].unwrap_or(f64::NAN);
        let theirs = spark[row].unwrap_or(f64::NAN);
        assert!(
            ulps(mine, exact) <= 4,
            "row {row}: {mine} where exact is {exact}"
        );
        assert!(
            (theirs - exact).abs() >= (mine - exact).abs(),
            "row {row}: Spark's {theirs} is nearer {exact} than {mine}"
        );
    }
    assert!(
        found
            .iter()
            .zip(spark)
            .skip(1)
            .any(|(mine, theirs)| mine.map(f64::to_bits) != theirs.map(f64::to_bits))
    );
}

#[test]
fn a_frame_holding_an_infinity_answers_as_spark_does() {
    let values = [valued(&[1.0, f64::INFINITY, 2.0, 3.0])];
    let found = run::<MomentState>(Moving::VarPop, &values, &preceding(4, 1), false, true).unwrap();
    assert_eq!(found[0], Some(0.0));
    assert!(found[1].is_some_and(f64::is_nan) && found[2].is_some_and(f64::is_nan));
    assert_eq!(found[3], Some(0.25));
    let found =
        run::<MomentState>(Moving::StddevSamp, &values, &preceding(4, 2), false, true).unwrap();
    assert_eq!(found[0], None);
    assert!(
        found[1..]
            .iter()
            .all(|answer| answer.is_some_and(f64::is_nan))
    );
}

#[test]
fn new_arrays_of_a_frame_without_row_bounds_rebuild_the_state() {
    let before = [valued(&[1.0, 2.0, 4.0, 8.0, 16.0, 32.0])];
    let after = [valued(&[2.0, 4.0, 8.0, 16.0, 32.0, 64.0, 128.0])];
    let mut moving = evaluator::<MomentState>(Moving::VarPop, false, true, false);
    for frame in [0..1, 0..2, 0..3, 1..4] {
        moving.answer(&before, &frame).unwrap();
    }
    let found = moving.answer(&after, &(1..4)).unwrap();
    let fresh = run::<MomentState>(
        Moving::VarPop,
        &after,
        std::slice::from_ref(&(1..4)),
        false,
        true,
    )
    .unwrap();
    assert_eq!(bits(&[found]), bits(&fresh));
    assert!(within(found, Some(224.0 / 9.0), 1e-12), "{found:?}");
}

#[test]
fn a_frame_that_moves_back_over_the_same_arrays_rebuilds_the_state() {
    let values = [valued(&[1.0, 2.0, 4.0, 8.0, 16.0, 32.0])];
    let mut moving = evaluator::<MomentState>(Moving::VarPop, false, true, false);
    moving.answer(&values, &(2..5)).unwrap();
    let found = moving.answer(&values, &(0..3)).unwrap();
    assert!(within(found, Some(14.0 / 9.0), 1e-12), "{found:?}");
}

#[test]
fn a_frame_that_holds_no_row_or_no_valued_row_answers_null() {
    let values = [doubles(&[Some(1.0), None, None, Some(4.0)])];
    let frames = [0..0, 1..3, 0..2, 3..3, 2..4];
    let sums = run::<SumState>(Moving::Sum, &values, &frames, false, true).unwrap();
    assert_eq!(sums, [None, None, Some(1.0), None, Some(4.0)]);
    let variances = run::<MomentState>(Moving::VarSamp, &values, &frames, false, true).unwrap();
    assert_eq!(variances, [None, None, None, None, None]);
}

#[test]
fn a_filtered_row_takes_no_part_in_any_frame() {
    let first = doubles(&[
        Some(1.0),
        Some(100.0),
        Some(3.0),
        None,
        Some(5.0),
        Some(7.0),
    ]);
    let second = doubles(&[
        Some(2.0),
        Some(1.0),
        Some(6.0),
        Some(8.0),
        Some(10.0),
        Some(14.0),
    ]);
    let mask: ArrayRef = Arc::new(BooleanArray::from(vec![
        Some(true),
        Some(false),
        Some(true),
        Some(true),
        None,
        Some(true),
    ]));
    let frames = preceding(6, 2);
    let sums = run::<SumState>(
        Moving::Sum,
        &[Arc::clone(&first), Arc::clone(&mask)],
        &frames,
        false,
        true,
    )
    .unwrap();
    assert_eq!(
        sums,
        [
            Some(1.0),
            Some(1.0),
            Some(4.0),
            Some(3.0),
            Some(3.0),
            Some(7.0)
        ]
    );
    let slopes = run::<PairState>(
        Moving::RegrSlope,
        &[first, second, mask],
        &frames,
        false,
        true,
    )
    .unwrap();
    assert_eq!(slopes, [None, None, Some(0.5), None, None, None]);
}

#[test]
fn corr_under_ansi_raises_divide_by_zero_where_spark_does_and_answers_null_without_it() {
    let y = valued(&[1.0, 1.0, 2.0, 3.5, 3.5, 3.5, 7.25, 0.125]);
    let x = valued(&[1.0, 2.0, 3.0, 5.0, 4.0, 4.0, 4.0, 9.0]);
    let values = [y, x];
    let refused = run::<PairState>(Moving::Corr, &values, &preceding(8, 1), false, true);
    assert!(refused.is_err_and(|error| error.to_string().contains("[DIVIDE_BY_ZERO]")));
    let found = run::<PairState>(Moving::Corr, &values, &preceding(8, 1), false, false).unwrap();
    let spark = [
        None,
        None,
        Some(1.0),
        Some(1.0),
        None,
        None,
        None,
        Some(-1.0),
    ];
    assert!(
        found
            .iter()
            .zip(spark)
            .all(|(found, spark)| within(*found, spark, 1e-9)),
        "{found:?}"
    );
    let found = run::<PairState>(Moving::Corr, &values, &preceding(8, 2), false, false).unwrap();
    let spark = [
        None,
        None,
        Some(0.866_025_403_784_438_5),
        Some(0.997_176_464_952_737_9),
        Some(0.866_025_403_784_438_7),
        None,
        None,
        Some(-0.850_439_434_923_101_9),
    ];
    assert!(
        found
            .iter()
            .zip(spark)
            .all(|(found, spark)| within(*found, spark, 1e-9))
    );
}

const REG_Y: [f64; 10] = [3.3, 1.7, 9.1, 4.4, 0.2, 7.7, 5.5, 2.9, 8.8, 6.1];
const REG_X: [f64; 10] = [0.5, 2.25, 1.75, 3.5, 6.0, 2.0, 4.75, 9.5, 7.0, 8.25];

#[allow(clippy::too_many_lines)]
fn recorded(kind: Moving) -> [Option<f64>; 10] {
    let answers: [f64; 10] = match kind {
        Moving::RegrSlope => [
            f64::NAN,
            -0.914_285_714_285_714_4,
            0.153_846_153_846_153_85,
            -0.043_243_243_243_243_09,
            -1.445_086_705_202_312,
            -2.010_396_716_826_265,
            -1.612_788_632_326_820_1,
            -0.702_097_902_097_902_1,
            -0.458_278_145_695_363_85,
            -0.506_598_984_771_573_8,
        ],
        Moving::RegrIntercept => [
            f64::NAN,
            3.757_142_857_142_857,
            4.469_230_769_230_768_5,
            4.711_486_486_486_486_5,
            8.727_167_630_057_803,
            12.009_439_124_487_002,
            11.001_953_818_827_708,
            7.980_419_580_419_58,
            8.888_741_721_854_302,
            9.561_167_512_690_357,
        ],
        Moving::RegrR2 => [
            f64::NAN,
            1.0,
            0.001_268_520_397_807_996_8,
            0.000_284_612_049_317_927_2,
            0.492_894_122_872_432_2,
            0.981_998_183_580_581_2,
            0.769_641_396_607_358_8,
            0.453_580_710_886_484_4,
            0.315_961_848_457_655_96,
            0.179_668_012_367_459_2,
        ],
        Moving::RegrSxy => [
            0.0,
            -1.4,
            0.25,
            -0.199_999_999_999_998_4,
            -15.624_999_999_999_996,
            -22.9625,
            -14.187_500_000_000_002,
            -20.39375,
            -14.056_249_999_999_999,
            -6.237_499_999_999_999,
        ],
        Moving::RegrSxx => [
            0.0,
            1.53125,
            1.625,
            4.625,
            10.8125,
            11.421_875,
            8.796_875_000_000_002,
            29.046_875,
            30.671_875_000_000_007,
            12.3125,
        ],
        Moving::RegrSyy => [
            0.0,
            1.279_999_999_999_999_8,
            30.32,
            30.3875,
            45.809_999_999_999_99,
            47.010_000_000_000_005,
            29.730_000_000_000_004,
            31.5675,
            20.387_500_000_000_006,
            17.587_500_000_000_006,
        ],
        Moving::RegrAvgx => [
            0.5, 1.375, 1.5, 2.0, 3.375, 3.3125, 4.0625, 5.5625, 5.8125, 7.375,
        ],
        Moving::RegrAvgy | Moving::Avg => [
            3.3,
            2.5,
            4.7,
            4.625,
            3.849_999_999_999_999_6,
            5.35,
            4.45,
            4.075,
            6.225,
            5.825_000_000_000_001,
        ],
        Moving::Corr => [
            f64::NAN,
            -1.0,
            0.035_616_293_993_171_115,
            -0.016_870_448_995_741_85,
            -0.702_064_187_145_614_4,
            -0.990_958_214_850_949_8,
            -0.877_292_081_696_488_8,
            -0.673_484_009_376_974_3,
            -0.562_104_837_603_854_8,
            -0.423_872_636_964_759_96,
        ],
        Moving::VarPop => [
            0.0,
            0.639_999_999_999_999_9,
            10.106_666_666_666_667,
            7.596_875,
            11.452_499_999_999_997,
            11.752_500_000_000_001,
            7.432_500_000_000_001,
            7.891_875,
            5.096_875_000_000_002,
            4.396_875_000_000_001,
        ],
        Moving::VarSamp => [
            f64::NAN,
            1.279_999_999_999_999_8,
            15.16,
            10.129_166_666_666_666,
            15.269_999_999_999_996,
            15.670_000_000_000_002,
            9.910_000_000_000_002,
            10.522_499_999_999_999,
            6.795_833_333_333_335,
            5.862_500_000_000_002,
        ],
        Moving::StddevPop => [
            0.0,
            0.799_999_999_999_999_9,
            3.179_098_404_684_364,
            2.756_242_913_823_090_4,
            3.384_154_251_803_543,
            3.428_191_943_284_389_7,
            2.726_261_176_043_117_5,
            2.809_248_120_049_206_3,
            2.257_625_965_477_896,
            2.096_872_671_384_698_4,
        ],
        Moving::StddevSamp => [
            f64::NAN,
            1.131_370_849_898_476,
            3.893_584_466_786_357,
            3.182_635_176_495_519_4,
            3.907_684_736_515_984,
            3.958_535_082_577_897_3,
            3.148_015_247_739_439,
            3.243_840_316_661_718_7,
            2.606_881_917_796_304,
            2.421_260_002_560_650_5,
        ],
        Moving::Sum => [
            3.3,
            5.0,
            14.1,
            18.5,
            15.399_999_999_999_999,
            21.4,
            17.8,
            16.3,
            24.9,
            23.300_000_000_000_004,
        ],
    };
    answers.map(|answer| (!answer.is_nan()).then_some(answer))
}

const EVERY_KIND: [Moving; 15] = [
    Moving::Sum,
    Moving::Avg,
    Moving::VarPop,
    Moving::VarSamp,
    Moving::StddevPop,
    Moving::StddevSamp,
    Moving::RegrSxx,
    Moving::RegrSyy,
    Moving::RegrAvgx,
    Moving::RegrAvgy,
    Moving::RegrSxy,
    Moving::RegrSlope,
    Moving::RegrIntercept,
    Moving::RegrR2,
    Moving::Corr,
];

fn moving_answers(kind: Moving, values: &[ArrayRef], frames: &[Range<usize>]) -> Vec<Option<f64>> {
    match kind.family() {
        super::super::spark::Family::Sum => run::<SumState>(kind, values, frames, false, false),
        super::super::spark::Family::Moments => {
            run::<MomentState>(kind, values, frames, false, false)
        }
        super::super::spark::Family::Pairs => run::<PairState>(kind, values, frames, false, false),
    }
    .unwrap()
}

#[test]
fn every_kind_answers_sparks_formula_to_the_bit_on_a_re_scan_and_within_the_bar_on_the_running_state()
 {
    let y = valued(&REG_Y);
    let x = valued(&REG_X);
    let frames = preceding(10, 3);
    for kind in EVERY_KIND {
        let values: Vec<ArrayRef> = if kind.arguments() == 2 {
            vec![Arc::clone(&y), Arc::clone(&x)]
        } else {
            vec![Arc::clone(&y)]
        };
        let columns = Columns::new(kind, &values, false).unwrap();
        let spark = recorded(kind);
        let rescanned: Vec<Option<f64>> = frames
            .iter()
            .map(|frame| spark_answer(kind, &columns, frame, false, false).unwrap())
            .collect();
        assert_eq!(bits(&rescanned), bits(&spark), "{kind:?}");
        let found = moving_answers(kind, &values, &frames);
        let bar = if kind.keeps_spark_digits() {
            1e-12
        } else {
            1e-9
        };
        for (row, (found, spark)) in found.iter().zip(spark).enumerate() {
            assert!(
                within(*found, spark, bar),
                "{kind:?} row {row}: {found:?} where Spark answers {spark:?}"
            );
        }
    }
}

fn walk(rows: usize) -> Vec<f64> {
    let mut seed: u64 = 0x2545_f491_4f6c_dd1d;
    let mut price = 100.0;
    (0..rows)
        .map(|_| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            let step =
                f64::from(u32::try_from(seed >> 40).unwrap_or(0)) / f64::from(1u32 << 24) - 0.5;
            price += step;
            price
        })
        .collect()
}

#[test]
fn the_running_state_answers_a_long_walk_within_the_bar_of_sparks_formula_in_every_row() {
    let prices = walk(3000);
    let index: Vec<f64> = (0..3000).map(f64::from).collect();
    for (kind, width) in [
        (Moving::Sum, 499),
        (Moving::Avg, 499),
        (Moving::VarSamp, 49),
        (Moving::StddevPop, 249),
        (Moving::RegrSlope, 49),
        (Moving::RegrR2, 99),
        (Moving::Corr, 99),
    ] {
        let values: Vec<ArrayRef> = if kind.arguments() == 2 {
            vec![valued(&prices), valued(&index)]
        } else {
            vec![valued(&prices)]
        };
        let frames = preceding(3000, width);
        let found = moving_answers(kind, &values, &frames);
        let columns = Columns::new(kind, &values, false).unwrap();
        let bar = if kind.keeps_spark_digits() {
            1e-12
        } else {
            1e-9
        };
        for (row, frame) in frames.iter().enumerate() {
            let spark = spark_answer(kind, &columns, frame, false, false).unwrap();
            assert!(
                within(found[row], spark, bar),
                "{kind:?} row {row}: {:?} where Spark's formula answers {spark:?}",
                found[row]
            );
        }
    }
}
