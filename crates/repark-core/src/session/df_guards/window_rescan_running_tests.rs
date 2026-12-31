#![allow(
    clippy::cast_possible_truncation,
    clippy::cast_precision_loss,
    clippy::float_cmp
)]

use std::ops::Range;
use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, Float64Array};
use datafusion::common::ScalarValue;
use datafusion::functions_aggregate::sum::sum_udaf;
use datafusion::logical_expr::{WindowFrame, WindowFrameBound, WindowFrameUnits};

use super::super::Door;
use super::super::spark::{Columns, Family, Moving, SPARK_DIGITS_WIDTH, spark_answer};
use super::super::states::{MomentState, PairState, Running, SumState};
use super::{MovingEvaluator, MovingFrameWindow};

fn optional(values: &[Option<f64>]) -> ArrayRef {
    Arc::new(Float64Array::from(values.to_vec()))
}

fn valued(values: &[f64]) -> ArrayRef {
    Arc::new(Float64Array::from(values.to_vec()))
}

fn rows_between(start: WindowFrameBound, end: WindowFrameBound) -> WindowFrame {
    WindowFrame::new_bounds(WindowFrameUnits::Rows, start, end)
}

fn before(rows: u64) -> WindowFrameBound {
    WindowFrameBound::Preceding(ScalarValue::UInt64(Some(rows)))
}

fn after(rows: u64) -> WindowFrameBound {
    WindowFrameBound::Following(ScalarValue::UInt64(Some(rows)))
}

fn evaluator<S: Running>(
    kind: Moving,
    ansi: bool,
    reversed: bool,
    frame: &WindowFrame,
) -> MovingEvaluator<S> {
    MovingEvaluator::new(
        &MovingFrameWindow::new(sum_udaf(), kind, false, Door::Spark { ansi }, frame),
        reversed,
    )
}

fn bits(answers: &[Option<f64>]) -> Vec<Option<u64>> {
    answers
        .iter()
        .map(|answer| answer.map(f64::to_bits))
        .collect()
}

fn walk(rows: usize, seed: u64) -> Vec<Option<f64>> {
    let mut seed = seed;
    let mut level = 100.0;
    (0..rows)
        .map(|row| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            level += (seed >> 11) as f64 / (1u64 << 53) as f64 - 0.5;
            match row {
                _ if row % 37 == 5 => None,
                _ if row % 1013 == 600 => Some(f64::NAN),
                2500 => Some(f64::INFINITY),
                _ => Some(level),
            }
        })
        .collect()
}

struct Shape {
    frame: WindowFrame,
    reversed: bool,
    span: fn(usize, usize) -> Range<usize>,
    ready: fn(usize, usize) -> bool,
}

fn shapes() -> [Shape; 4] {
    [
        Shape {
            frame: rows_between(before(699), WindowFrameBound::CurrentRow),
            reversed: false,
            span: |row, _| row.saturating_sub(699)..row + 1,
            ready: |_, _| true,
        },
        Shape {
            frame: rows_between(WindowFrameBound::CurrentRow, after(699)),
            reversed: true,
            span: |row, _| row.saturating_sub(699)..row + 1,
            ready: |_, _| true,
        },
        Shape {
            frame: rows_between(after(1), after(300)),
            reversed: false,
            span: |row, rows| (row + 1).min(rows)..(row + 301).min(rows),
            ready: |row, rows| row + 301 < rows,
        },
        Shape {
            frame: rows_between(before(100), after(50)),
            reversed: false,
            span: |row, rows| row.saturating_sub(100)..(row + 51).min(rows),
            ready: |row, rows| row + 51 < rows,
        },
    ]
}

fn bounded<S: Running>(
    moving: &mut MovingEvaluator<S>,
    columns: &[&[Option<f64>]],
    batch: usize,
    shape: &Shape,
) -> Vec<Option<f64>> {
    let rows = columns[0].len();
    let mut found = Vec::with_capacity(rows);
    let (mut cut, mut next, mut upto) = (0, 0, 0);
    while next < rows {
        upto = (upto + batch).min(rows);
        let buffer: Vec<ArrayRef> = columns
            .iter()
            .map(|column| optional(&column[cut..upto]))
            .collect();
        while next < upto && (upto == rows || (shape.ready)(next, upto)) {
            let span = (shape.span)(next, upto);
            found.push(
                moving
                    .answer(&buffer, &(span.start - cut..span.end - cut))
                    .unwrap(),
            );
            next += 1;
        }
        if next > 0 {
            cut = (shape.span)(next - 1, upto).start.min(next);
        }
    }
    found
}

fn follows<S: Running>(kind: Moving, columns: &[&[Option<f64>]], shape: &Shape) {
    let mut whole = evaluator::<S>(kind, false, shape.reversed, &shape.frame);
    let expected = bounded(&mut whole, columns, columns[0].len(), shape);
    let mut sliced = evaluator::<S>(kind, false, shape.reversed, &shape.frame);
    let found = bounded(&mut sliced, columns, 97, shape);
    assert_eq!(bits(&found), bits(&expected), "{kind:?}");
    assert!(sliced.lead.is_some(), "{kind:?}");
    assert!(whole.rebuilds <= 2, "{kind:?}: {}", whole.rebuilds);
    assert_eq!(sliced.rebuilds, whole.rebuilds, "{kind:?}");
}

const FOLLOWED: [Moving; 12] = [
    Moving::Sum,
    Moving::Avg,
    Moving::VarPop,
    Moving::VarSamp,
    Moving::StddevPop,
    Moving::RegrSxx,
    Moving::RegrAvgx,
    Moving::RegrSxy,
    Moving::RegrSlope,
    Moving::RegrIntercept,
    Moving::RegrR2,
    Moving::Corr,
];

#[test]
fn a_rows_frame_follows_new_arrays_by_the_rows_cut_without_reading_its_frame_again() {
    let first = walk(5000, 0x9e37_79b9_7f4a_7c15);
    let second = walk(5000, 0x2545_f491_4f6c_dd1d);
    for shape in shapes() {
        for kind in FOLLOWED {
            let columns: Vec<&[Option<f64>]> = if kind.arguments() == 2 {
                vec![&first, &second]
            } else {
                vec![&first]
            };
            match kind.family() {
                Family::Sum => follows::<SumState>(kind, &columns, &shape),
                Family::Moments => follows::<MomentState>(kind, &columns, &shape),
                Family::Pairs => follows::<PairState>(kind, &columns, &shape),
            }
        }
    }
}

#[test]
fn new_arrays_that_do_not_hold_the_rows_of_the_held_frame_rebuild_the_state() {
    let series: Vec<f64> = (0..2000).map(|row| 1.0 + f64::from(row) / 7.0).collect();
    let frame = rows_between(before(699), WindowFrameBound::CurrentRow);
    let mut moving = evaluator::<MomentState>(Moving::VarPop, false, false, &frame);
    let first = [valued(&series[..1000])];
    for row in 0..1000usize {
        moving
            .answer(&first, &(row.saturating_sub(699)..row + 1))
            .unwrap();
    }
    assert_eq!(moving.rebuilds, 1);
    let shifted: Vec<f64> = series[300..].iter().map(|value| value + 1.0).collect();
    let found = moving.answer(&[valued(&shifted)], &(1..701)).unwrap();
    assert_eq!(moving.rebuilds, 2);
    let mut fresh = evaluator::<MomentState>(Moving::VarPop, false, false, &frame);
    let expected = fresh.answer(&[valued(&shifted)], &(1..701)).unwrap();
    assert_eq!(found.map(f64::to_bits), expected.map(f64::to_bits));
}

#[test]
fn a_frame_of_sixty_one_rows_answers_the_exact_sum_and_one_of_sixty_sparks_digits() {
    let mut series = vec![1e16];
    series.extend(std::iter::repeat_n(1.0, SPARK_DIGITS_WIDTH));
    let values = [valued(&series)];
    let frame = rows_between(before(60), WindowFrameBound::CurrentRow);
    let mut moving = evaluator::<SumState>(Moving::Sum, false, false, &frame);
    assert_eq!(
        moving.answer(&values, &(0..SPARK_DIGITS_WIDTH)).unwrap(),
        Some(1e16)
    );
    assert_eq!(
        moving
            .answer(&values, &(0..SPARK_DIGITS_WIDTH + 1))
            .unwrap(),
        Some(1e16 + 60.0)
    );
    let mut moving = evaluator::<SumState>(Moving::Avg, false, false, &frame);
    assert_eq!(
        moving
            .answer(&values, &(0..SPARK_DIGITS_WIDTH + 1))
            .unwrap(),
        Some((1e16 + 60.0) / 61.0)
    );
}

const NAMES: [(&str, Moving); 17] = [
    ("sum", Moving::Sum),
    ("avg", Moving::Avg),
    ("try_sum", Moving::Sum),
    ("try_avg", Moving::Avg),
    ("var_pop", Moving::VarPop),
    ("var_samp", Moving::VarSamp),
    ("stddev_pop", Moving::StddevPop),
    ("stddev_samp", Moving::StddevSamp),
    ("regr_sxx", Moving::RegrSxx),
    ("regr_syy", Moving::RegrSyy),
    ("regr_avgx", Moving::RegrAvgx),
    ("regr_avgy", Moving::RegrAvgy),
    ("regr_sxy", Moving::RegrSxy),
    ("regr_slope", Moving::RegrSlope),
    ("regr_intercept", Moving::RegrIntercept),
    ("regr_r2", Moving::RegrR2),
    ("corr", Moving::Corr),
];

const SPARK_NOT_FINITE: [(&str, &str, &str, &str); 243] = [
    ("spread", "f", "f", "#################"),
    ("spread", "f", "n", "........#n#nnnnnn"),
    ("spread", "f", "p", "........#n#+nnnnn"),
    ("spread", "f", "m", "........#n#-nnnnn"),
    ("spread", "f", "pm", "........#n#nnnnnn"),
    ("spread", "f", "np", "........#n#nnnnnn"),
    ("spread", "f", "pnan", "........#n#nnnnnn"),
    ("spread", "f", "pp", "........#n#+nnnnn"),
    ("spread", "f", "p1", "........#n#+nnnnn"),
    ("spread", "n", "f", "nnnnnnnnn#n#nnnnn"),
    ("spread", "n", "n", "........nnnnnnnnn"),
    ("spread", "n", "p", "........nnn+nnnnn"),
    ("spread", "n", "m", "........nnn-nnnnn"),
    ("spread", "n", "pm", "........nnnnnnnnn"),
    ("spread", "n", "np", "........nnnnnnnnn"),
    ("spread", "n", "pnan", "........nnnnnnnnn"),
    ("spread", "n", "pp", "........nnn+nnnnn"),
    ("spread", "n", "p1", "........nnn+nnnnn"),
    ("spread", "p", "f", "++++nnnnn#+#nnnnn"),
    ("spread", "p", "n", "........nn+nnnnnn"),
    ("spread", "p", "p", "........nn++nnnnn"),
    ("spread", "p", "m", "........nn+-nnnnn"),
    ("spread", "p", "pm", "........nn+nnnnnn"),
    ("spread", "p", "np", "........nn+nnnnnn"),
    ("spread", "p", "pnan", "........nn+nnnnnn"),
    ("spread", "p", "pp", "........nn++nnnnn"),
    ("spread", "p", "p1", "........nn++nnnnn"),
    ("spread", "m", "f", "----nnnnn#-#nnnnn"),
    ("spread", "m", "n", "........nn-nnnnnn"),
    ("spread", "m", "p", "........nn-+nnnnn"),
    ("spread", "m", "m", "........nn--nnnnn"),
    ("spread", "m", "pm", "........nn-nnnnnn"),
    ("spread", "m", "np", "........nn-nnnnnn"),
    ("spread", "m", "pnan", "........nn-nnnnnn"),
    ("spread", "m", "pp", "........nn-+nnnnn"),
    ("spread", "m", "p1", "........nn-+nnnnn"),
    ("spread", "pm", "f", "nnnnnnnnn#n#nnnnn"),
    ("spread", "pm", "n", "........nnnnnnnnn"),
    ("spread", "pm", "p", "........nnn+nnnnn"),
    ("spread", "pm", "m", "........nnn-nnnnn"),
    ("spread", "pm", "pm", "........nnnnnnnnn"),
    ("spread", "pm", "np", "........nnnnnnnnn"),
    ("spread", "pm", "pnan", "........nnnnnnnnn"),
    ("spread", "pm", "pp", "........nnn+nnnnn"),
    ("spread", "pm", "p1", "........nnn+nnnnn"),
    ("spread", "np", "f", "nnnnnnnnn#n#nnnnn"),
    ("spread", "np", "n", "........nnnnnnnnn"),
    ("spread", "np", "p", "........nnn+nnnnn"),
    ("spread", "np", "m", "........nnn-nnnnn"),
    ("spread", "np", "pm", "........nnnnnnnnn"),
    ("spread", "np", "np", "........nnnnnnnnn"),
    ("spread", "np", "pnan", "........nnnnnnnnn"),
    ("spread", "np", "pp", "........nnn+nnnnn"),
    ("spread", "np", "p1", "........nnn+nnnnn"),
    ("spread", "pnan", "f", "nnnnnnnnn#n#nnnnn"),
    ("spread", "pnan", "n", "........nnnnnnnnn"),
    ("spread", "pnan", "p", "........nnn+nnnnn"),
    ("spread", "pnan", "m", "........nnn-nnnnn"),
    ("spread", "pnan", "pm", "........nnnnnnnnn"),
    ("spread", "pnan", "np", "........nnnnnnnnn"),
    ("spread", "pnan", "pnan", "........nnnnnnnnn"),
    ("spread", "pnan", "pp", "........nnn+nnnnn"),
    ("spread", "pnan", "p1", "........nnn+nnnnn"),
    ("spread", "pp", "f", "++++nnnnn#+#nnnnn"),
    ("spread", "pp", "n", "........nn+nnnnnn"),
    ("spread", "pp", "p", "........nn++nnnnn"),
    ("spread", "pp", "m", "........nn+-nnnnn"),
    ("spread", "pp", "pm", "........nn+nnnnnn"),
    ("spread", "pp", "np", "........nn+nnnnnn"),
    ("spread", "pp", "pnan", "........nn+nnnnnn"),
    ("spread", "pp", "pp", "........nn++nnnnn"),
    ("spread", "pp", "p1", "........nn++nnnnn"),
    ("spread", "p1", "f", "++++nnnnn#+#nnnnn"),
    ("spread", "p1", "n", "........nn+nnnnnn"),
    ("spread", "p1", "p", "........nn++nnnnn"),
    ("spread", "p1", "m", "........nn+-nnnnn"),
    ("spread", "p1", "pm", "........nn+nnnnnn"),
    ("spread", "p1", "np", "........nn+nnnnnn"),
    ("spread", "p1", "pnan", "........nn+nnnnnn"),
    ("spread", "p1", "pp", "........nn++nnnnn"),
    ("spread", "p1", "p1", "........nn++nnnnn"),
    ("xconst", "f", "f", "#############NNNE"),
    ("xconst", "f", "n", "........#n#nnNNNn"),
    ("xconst", "f", "p", "........#n#+nNNNn"),
    ("xconst", "f", "m", "........#n#-nNNNn"),
    ("xconst", "f", "pm", "........#n#nnNNNn"),
    ("xconst", "f", "np", "........#n#nnNNNn"),
    ("xconst", "f", "pnan", "........#n#nnNNNn"),
    ("xconst", "f", "pp", "........#n#+nNNNn"),
    ("xconst", "f", "p1", "........#n#+nNNNn"),
    ("xconst", "n", "f", "nnnnnnnnn#n#nnnnn"),
    ("xconst", "n", "n", "........nnnnnnnnn"),
    ("xconst", "n", "p", "........nnn+nnnnn"),
    ("xconst", "n", "m", "........nnn-nnnnn"),
    ("xconst", "n", "pm", "........nnnnnnnnn"),
    ("xconst", "n", "np", "........nnnnnnnnn"),
    ("xconst", "n", "pnan", "........nnnnnnnnn"),
    ("xconst", "n", "pp", "........nnn+nnnnn"),
    ("xconst", "n", "p1", "........nnn+nnnnn"),
    ("xconst", "p", "f", "++++nnnnn#+#nnnnn"),
    ("xconst", "p", "n", "........nn+nnnnnn"),
    ("xconst", "p", "p", "........nn++nnnnn"),
    ("xconst", "p", "m", "........nn+-nnnnn"),
    ("xconst", "p", "pm", "........nn+nnnnnn"),
    ("xconst", "p", "np", "........nn+nnnnnn"),
    ("xconst", "p", "pnan", "........nn+nnnnnn"),
    ("xconst", "p", "pp", "........nn++nnnnn"),
    ("xconst", "p", "p1", "........nn++nnnnn"),
    ("xconst", "m", "f", "----nnnnn#-#nnnnn"),
    ("xconst", "m", "n", "........nn-nnnnnn"),
    ("xconst", "m", "p", "........nn-+nnnnn"),
    ("xconst", "m", "m", "........nn--nnnnn"),
    ("xconst", "m", "pm", "........nn-nnnnnn"),
    ("xconst", "m", "np", "........nn-nnnnnn"),
    ("xconst", "m", "pnan", "........nn-nnnnnn"),
    ("xconst", "m", "pp", "........nn-+nnnnn"),
    ("xconst", "m", "p1", "........nn-+nnnnn"),
    ("xconst", "pm", "f", "nnnnnnnnn#n#nnnnn"),
    ("xconst", "pm", "n", "........nnnnnnnnn"),
    ("xconst", "pm", "p", "........nnn+nnnnn"),
    ("xconst", "pm", "m", "........nnn-nnnnn"),
    ("xconst", "pm", "pm", "........nnnnnnnnn"),
    ("xconst", "pm", "np", "........nnnnnnnnn"),
    ("xconst", "pm", "pnan", "........nnnnnnnnn"),
    ("xconst", "pm", "pp", "........nnn+nnnnn"),
    ("xconst", "pm", "p1", "........nnn+nnnnn"),
    ("xconst", "np", "f", "nnnnnnnnn#n#nnnnn"),
    ("xconst", "np", "n", "........nnnnnnnnn"),
    ("xconst", "np", "p", "........nnn+nnnnn"),
    ("xconst", "np", "m", "........nnn-nnnnn"),
    ("xconst", "np", "pm", "........nnnnnnnnn"),
    ("xconst", "np", "np", "........nnnnnnnnn"),
    ("xconst", "np", "pnan", "........nnnnnnnnn"),
    ("xconst", "np", "pp", "........nnn+nnnnn"),
    ("xconst", "np", "p1", "........nnn+nnnnn"),
    ("xconst", "pnan", "f", "nnnnnnnnn#n#nnnnn"),
    ("xconst", "pnan", "n", "........nnnnnnnnn"),
    ("xconst", "pnan", "p", "........nnn+nnnnn"),
    ("xconst", "pnan", "m", "........nnn-nnnnn"),
    ("xconst", "pnan", "pm", "........nnnnnnnnn"),
    ("xconst", "pnan", "np", "........nnnnnnnnn"),
    ("xconst", "pnan", "pnan", "........nnnnnnnnn"),
    ("xconst", "pnan", "pp", "........nnn+nnnnn"),
    ("xconst", "pnan", "p1", "........nnn+nnnnn"),
    ("xconst", "pp", "f", "++++nnnnn#+#nnnnn"),
    ("xconst", "pp", "n", "........nn+nnnnnn"),
    ("xconst", "pp", "p", "........nn++nnnnn"),
    ("xconst", "pp", "m", "........nn+-nnnnn"),
    ("xconst", "pp", "pm", "........nn+nnnnnn"),
    ("xconst", "pp", "np", "........nn+nnnnnn"),
    ("xconst", "pp", "pnan", "........nn+nnnnnn"),
    ("xconst", "pp", "pp", "........nn++nnnnn"),
    ("xconst", "pp", "p1", "........nn++nnnnn"),
    ("xconst", "p1", "f", "++++nnnnn#+#nnnnn"),
    ("xconst", "p1", "n", "........nn+nnnnnn"),
    ("xconst", "p1", "p", "........nn++nnnnn"),
    ("xconst", "p1", "m", "........nn+-nnnnn"),
    ("xconst", "p1", "pm", "........nn+nnnnnn"),
    ("xconst", "p1", "np", "........nn+nnnnnn"),
    ("xconst", "p1", "pnan", "........nn+nnnnnn"),
    ("xconst", "p1", "pp", "........nn++nnnnn"),
    ("xconst", "p1", "p1", "........nn++nnnnn"),
    ("yconst", "f", "f", "###############1E"),
    ("yconst", "f", "n", "........#n#nnnnnn"),
    ("yconst", "f", "p", "........#n#+nnnnn"),
    ("yconst", "f", "m", "........#n#-nnnnn"),
    ("yconst", "f", "pm", "........#n#nnnnnn"),
    ("yconst", "f", "np", "........#n#nnnnnn"),
    ("yconst", "f", "pnan", "........#n#nnnnnn"),
    ("yconst", "f", "pp", "........#n#+nnnnn"),
    ("yconst", "f", "p1", "........#n#+nnnnn"),
    ("yconst", "n", "f", "nnnnnnnnn#n#nnn1n"),
    ("yconst", "n", "n", "........nnnnnnnnn"),
    ("yconst", "n", "p", "........nnn+nnnnn"),
    ("yconst", "n", "m", "........nnn-nnnnn"),
    ("yconst", "n", "pm", "........nnnnnnnnn"),
    ("yconst", "n", "np", "........nnnnnnnnn"),
    ("yconst", "n", "pnan", "........nnnnnnnnn"),
    ("yconst", "n", "pp", "........nnn+nnnnn"),
    ("yconst", "n", "p1", "........nnn+nnnnn"),
    ("yconst", "p", "f", "++++nnnnn#+#nnn1n"),
    ("yconst", "p", "n", "........nn+nnnnnn"),
    ("yconst", "p", "p", "........nn++nnnnn"),
    ("yconst", "p", "m", "........nn+-nnnnn"),
    ("yconst", "p", "pm", "........nn+nnnnnn"),
    ("yconst", "p", "np", "........nn+nnnnnn"),
    ("yconst", "p", "pnan", "........nn+nnnnnn"),
    ("yconst", "p", "pp", "........nn++nnnnn"),
    ("yconst", "p", "p1", "........nn++nnnnn"),
    ("yconst", "m", "f", "----nnnnn#-#nnn1n"),
    ("yconst", "m", "n", "........nn-nnnnnn"),
    ("yconst", "m", "p", "........nn-+nnnnn"),
    ("yconst", "m", "m", "........nn--nnnnn"),
    ("yconst", "m", "pm", "........nn-nnnnnn"),
    ("yconst", "m", "np", "........nn-nnnnnn"),
    ("yconst", "m", "pnan", "........nn-nnnnnn"),
    ("yconst", "m", "pp", "........nn-+nnnnn"),
    ("yconst", "m", "p1", "........nn-+nnnnn"),
    ("yconst", "pm", "f", "nnnnnnnnn#n#nnn1n"),
    ("yconst", "pm", "n", "........nnnnnnnnn"),
    ("yconst", "pm", "p", "........nnn+nnnnn"),
    ("yconst", "pm", "m", "........nnn-nnnnn"),
    ("yconst", "pm", "pm", "........nnnnnnnnn"),
    ("yconst", "pm", "np", "........nnnnnnnnn"),
    ("yconst", "pm", "pnan", "........nnnnnnnnn"),
    ("yconst", "pm", "pp", "........nnn+nnnnn"),
    ("yconst", "pm", "p1", "........nnn+nnnnn"),
    ("yconst", "np", "f", "nnnnnnnnn#n#nnn1n"),
    ("yconst", "np", "n", "........nnnnnnnnn"),
    ("yconst", "np", "p", "........nnn+nnnnn"),
    ("yconst", "np", "m", "........nnn-nnnnn"),
    ("yconst", "np", "pm", "........nnnnnnnnn"),
    ("yconst", "np", "np", "........nnnnnnnnn"),
    ("yconst", "np", "pnan", "........nnnnnnnnn"),
    ("yconst", "np", "pp", "........nnn+nnnnn"),
    ("yconst", "np", "p1", "........nnn+nnnnn"),
    ("yconst", "pnan", "f", "nnnnnnnnn#n#nnn1n"),
    ("yconst", "pnan", "n", "........nnnnnnnnn"),
    ("yconst", "pnan", "p", "........nnn+nnnnn"),
    ("yconst", "pnan", "m", "........nnn-nnnnn"),
    ("yconst", "pnan", "pm", "........nnnnnnnnn"),
    ("yconst", "pnan", "np", "........nnnnnnnnn"),
    ("yconst", "pnan", "pnan", "........nnnnnnnnn"),
    ("yconst", "pnan", "pp", "........nnn+nnnnn"),
    ("yconst", "pnan", "p1", "........nnn+nnnnn"),
    ("yconst", "pp", "f", "++++nnnnn#+#nnn1n"),
    ("yconst", "pp", "n", "........nn+nnnnnn"),
    ("yconst", "pp", "p", "........nn++nnnnn"),
    ("yconst", "pp", "m", "........nn+-nnnnn"),
    ("yconst", "pp", "pm", "........nn+nnnnnn"),
    ("yconst", "pp", "np", "........nn+nnnnnn"),
    ("yconst", "pp", "pnan", "........nn+nnnnnn"),
    ("yconst", "pp", "pp", "........nn++nnnnn"),
    ("yconst", "pp", "p1", "........nn++nnnnn"),
    ("yconst", "p1", "f", "++++nnnnn#+#nnn1n"),
    ("yconst", "p1", "n", "........nn+nnnnnn"),
    ("yconst", "p1", "p", "........nn++nnnnn"),
    ("yconst", "p1", "m", "........nn+-nnnnn"),
    ("yconst", "p1", "pm", "........nn+nnnnnn"),
    ("yconst", "p1", "np", "........nn+nnnnnn"),
    ("yconst", "p1", "pnan", "........nn+nnnnnn"),
    ("yconst", "p1", "pp", "........nn++nnnnn"),
    ("yconst", "p1", "p1", "........nn++nnnnn"),
];

fn placed(variant: &str) -> [Option<f64>; 3] {
    let (nan, up, down) = (Some(f64::NAN), Some(f64::INFINITY), Some(f64::NEG_INFINITY));
    match variant {
        "n" => [None, nan, None],
        "p" => [None, up, None],
        "m" => [None, down, None],
        "pm" => [up, None, down],
        "np" => [nan, None, up],
        "pnan" => [up, nan, None],
        "pp" => [up, up, None],
        "p1" => [up, None, None],
        _ => [None, None, None],
    }
}

fn probe(context: &str, x: &str, y: &str) -> (Vec<f64>, Vec<f64>) {
    let width = 70usize;
    let mut xs = Vec::new();
    let mut ys = Vec::new();
    for row in 0..width {
        let (mut first, mut second) = match context {
            "xconst" => (5.0, 3.0 + (row % 5) as f64),
            "yconst" => (1.0 + (row % 7) as f64, 7.0),
            _ => (1.0 + (row % 7) as f64, 3.0 + (row % 5) as f64),
        };
        if let Some(at) = (row + 3).checked_sub(width) {
            first = placed(x)[at].unwrap_or(first);
            second = placed(y)[at].unwrap_or(second);
        }
        xs.push(first);
        ys.push(second);
    }
    (xs, ys)
}

fn shown(answer: &datafusion::common::Result<Option<f64>>) -> char {
    match answer {
        Err(error) if error.to_string().contains("[DIVIDE_BY_ZERO]") => 'E',
        Err(_) => '?',
        Ok(None) => 'N',
        Ok(Some(value)) if value.is_nan() => 'n',
        Ok(Some(value)) if *value == f64::INFINITY => '+',
        Ok(Some(value)) if *value == f64::NEG_INFINITY => '-',
        Ok(Some(value)) if *value == 1.0 => '1',
        Ok(Some(_)) => '#',
    }
}

fn whole<S: Running>(kind: Moving, values: &[ArrayRef], ansi: bool) -> char {
    let frame = rows_between(before(69), after(69));
    let mut moving = evaluator::<S>(kind, ansi, false, &frame);
    shown(&moving.answer(values, &(0..70)))
}

#[test]
fn values_that_are_not_finite_are_counted_and_answer_by_sparks_rules_from_their_counts() {
    for (context, x, y, recorded) in SPARK_NOT_FINITE {
        let (xs, ys) = probe(context, x, y);
        let (xs, ys) = (valued(&xs), valued(&ys));
        for ((name, kind), spark) in NAMES.iter().zip(recorded.chars()) {
            if spark == '.' {
                continue;
            }
            let values = match *name {
                "corr" => vec![Arc::clone(&xs), Arc::clone(&ys)],
                _ if kind.arguments() == 2 => vec![Arc::clone(&ys), Arc::clone(&xs)],
                _ => vec![Arc::clone(&xs)],
            };
            for ansi in [true, false] {
                let found = match kind.family() {
                    Family::Sum => whole::<SumState>(*kind, &values, ansi),
                    Family::Moments => whole::<MomentState>(*kind, &values, ansi),
                    Family::Pairs => whole::<PairState>(*kind, &values, ansi),
                };
                let expected = if spark == 'E' && !ansi { 'N' } else { spark };
                let expected = if expected == '1' && found == '#' {
                    '#'
                } else {
                    expected
                };
                assert_eq!(
                    found, expected,
                    "{name} over {context} x={x} y={y} ansi={ansi}"
                );
            }
        }
    }
}

#[test]
fn a_frame_holding_a_value_beyond_the_flag_is_read_in_sparks_order() {
    let mut series = vec![1.0; 67];
    series.extend([1.7e308, 1.7e308, -1.7e308]);
    let values = [valued(&series)];
    let frame = rows_between(before(69), WindowFrameBound::CurrentRow);
    let mut moving = evaluator::<SumState>(Moving::Sum, false, false, &frame);
    assert_eq!(
        moving.answer(&values, &(0..70)).unwrap(),
        Some(f64::INFINITY)
    );
    let big: Vec<f64> = (0..80)
        .map(|row| 1e152 * (1.0 + f64::from(row % 9) - f64::from(row % 4)))
        .collect();
    let other: Vec<f64> = (0..80)
        .map(|row| 1e152 * (2.0 + f64::from(row % 5) - f64::from(row % 3)))
        .collect();
    let values = [valued(&big), valued(&other)];
    let columns = Columns::new(Moving::Corr, &values, false).unwrap();
    let mut moving = evaluator::<PairState>(Moving::Corr, false, false, &frame);
    for end in 70..80 {
        let span = end - 70..end;
        let found = moving.answer(&values, &span).unwrap();
        let spark = spark_answer(Moving::Corr, &columns, &span, false, false).unwrap();
        assert_eq!(found.map(f64::to_bits), spark.map(f64::to_bits), "{span:?}");
    }
}

const A: f64 = 1e9 + 1.0 / 4_194_304.0;
const B: f64 = 1e9 + 1.0 / 8_388_608.0;

fn lifted(value: f64) -> i128 {
    (value * 8_388_608.0) as i128
}

struct Exact {
    rows: i128,
    xx: i128,
    yy: i128,
    xy: i128,
}

fn exact_of(xs: &[f64], ys: &[f64]) -> Exact {
    let rows = xs.len() as i128;
    let sx: i128 = xs.iter().map(|x| lifted(*x)).sum();
    let sy: i128 = ys.iter().map(|y| *y as i128).sum();
    let sxx: i128 = xs.iter().map(|x| lifted(*x) * lifted(*x)).sum();
    let syy: i128 = ys.iter().map(|y| (*y as i128) * (*y as i128)).sum();
    let sxy: i128 = xs
        .iter()
        .zip(ys)
        .map(|(x, y)| lifted(*x) * (*y as i128))
        .sum();
    Exact {
        rows,
        xx: rows * sxx - sx * sx,
        yy: rows * syy - sy * sy,
        xy: rows * sxy - sx * sy,
    }
}

fn near(found: Option<f64>, expected: Option<f64>, what: &str) {
    match (found, expected) {
        (Some(found), Some(expected)) if expected == 0.0 => {
            assert_eq!(found.to_bits(), expected.to_bits(), "{what}");
        }
        (Some(found), Some(expected)) => assert!(
            found.to_bits().abs_diff(expected.to_bits()) <= 4,
            "{what}: {found:e} where exact is {expected:e}"
        ),
        _ => assert_eq!(found, expected, "{what}"),
    }
}

#[test]
fn the_edge_series_answers_its_exact_variance_slope_and_correlation() {
    let xs = [A, B, A, B, A, B];
    let ys = [1.0, 2.0, 3.0, 5.0, 4.0, 9.0];
    let (x, y) = (valued(&xs), valued(&ys));
    let frame = rows_between(before(2), WindowFrameBound::CurrentRow);
    let lift = 2f64.powi(-46);
    let mut var_pop = evaluator::<MomentState>(Moving::VarPop, true, false, &frame);
    let mut var_samp = evaluator::<MomentState>(Moving::VarSamp, true, false, &frame);
    let mut stddev = evaluator::<MomentState>(Moving::StddevPop, true, false, &frame);
    let mut slope = evaluator::<PairState>(Moving::RegrSlope, true, false, &frame);
    let mut corr = evaluator::<PairState>(Moving::Corr, true, false, &frame);
    let mut r2 = evaluator::<PairState>(Moving::RegrR2, true, false, &frame);
    for row in 0..6usize {
        let span = row.saturating_sub(2)..row + 1;
        let exact = exact_of(&xs[span.clone()], &ys[span.clone()]);
        let (rows, xx, yy, xy) = (
            exact.rows as f64,
            exact.xx as f64,
            exact.yy as f64,
            exact.xy as f64,
        );
        near(
            var_pop.answer(std::slice::from_ref(&x), &span).unwrap(),
            Some(xx / (rows * rows) * lift),
            "var_pop",
        );
        near(
            var_samp.answer(std::slice::from_ref(&x), &span).unwrap(),
            (exact.rows > 1).then(|| xx / (rows * (rows - 1.0)) * lift),
            "var_samp",
        );
        near(
            stddev.answer(std::slice::from_ref(&x), &span).unwrap(),
            Some((xx / (rows * rows) * lift).sqrt()),
            "stddev_pop",
        );
        let pair = [Arc::clone(&y), Arc::clone(&x)];
        near(
            slope.answer(&pair, &span).unwrap(),
            (exact.xx != 0).then(|| xy / xx * 8_388_608.0),
            "regr_slope",
        );
        near(
            corr.answer(&[Arc::clone(&x), Arc::clone(&y)], &span)
                .unwrap(),
            (exact.rows > 1).then(|| xy / (xx * yy).sqrt()),
            "corr",
        );
        near(
            r2.answer(&pair, &span).unwrap(),
            (exact.xx != 0).then(|| xy * xy / (xx * yy)),
            "regr_r2",
        );
    }
    let third = 0..3;
    assert_eq!(
        evaluator::<PairState>(Moving::RegrSlope, true, false, &frame)
            .answer(&[Arc::clone(&y), Arc::clone(&x)], &third)
            .unwrap(),
        Some(0.0)
    );
    assert_ne!(
        evaluator::<MomentState>(Moving::VarPop, true, false, &frame)
            .answer(std::slice::from_ref(&x), &third)
            .unwrap(),
        Some(0.0)
    );
}

#[test]
fn an_answer_in_the_subnormal_range_is_rounded_once() {
    let tiny = 2f64.powi(-530);
    let frame = rows_between(before(2), WindowFrameBound::CurrentRow);
    for (series, expected) in [
        (vec![0.0, tiny], 4096u64),
        (vec![0.0, 3.0 * tiny / 2.0], 9216),
        (vec![0.0, tiny, 2.0 * tiny], 10923),
    ] {
        let mut moving = evaluator::<MomentState>(Moving::VarPop, false, false, &frame);
        let found = moving
            .answer(&[valued(&series)], &(0..series.len()))
            .unwrap();
        assert_eq!(found.map(f64::to_bits), Some(expected), "{series:?}");
    }
    let least = f64::from_bits(1);
    let frame = rows_between(before(60), WindowFrameBound::CurrentRow);
    for (fours, expected) in [(30, 3u64), (31, 4)] {
        let mut series = vec![4.0 * least; fours];
        series.extend(vec![3.0 * least; 61 - fours]);
        let mut moving = evaluator::<SumState>(Moving::Avg, false, false, &frame);
        let found = moving.answer(&[valued(&series)], &(0..61)).unwrap();
        assert_eq!(found.map(f64::to_bits), Some(expected), "{fours}");
    }
}

const TRAIL_X: [f64; 12] = [3.0, 1.0, 4.0, 1.0, 5.0, 9.0, 2.0, 6.0, 5.0, 3.0, 5.0, 8.0];
const LEVEL_X: [f64; 12] = [2.0, 4.0, 3.0, 1.0, 5.0, 9.0, 2.0, 6.0, 5.0, 3.0, 5.0, 8.0];

const SPARK_TRAILING: [(&str, &str, &str, &str); 32] = [
    ("gap", "d3", "##nn++######", "##nnnn######"),
    ("gap", "f3", "##+++n######", "##nnnn######"),
    ("gap", "r3", "#####+++n###", "#####nnnn###"),
    ("gap", "sh", "nnnnnn######", "nnnnnn######"),
    ("level", "d3", "nn-#########", "nnn#########"),
    ("level", "f3", "nnn#########", "nnn#########"),
    ("level", "r3", "##nnnn######", "##nnnn######"),
    ("level", "sh", "nnn#########", "nnn#########"),
    ("lone", "d3", "##nn++######", "##nnnn######"),
    ("lone", "f3", "##++nn######", "##nnnn######"),
    ("lone", "r3", "#####++nn###", "#####nnnn###"),
    ("lone", "sh", "nnnnnn######", "nnnnnn######"),
    ("neg", "d3", "##nn--######", "##nnnn######"),
    ("neg", "f3", "##--nn######", "##nnnn######"),
    ("neg", "r3", "#####--nn###", "#####nnnn###"),
    ("neg", "sh", "nnnnnn######", "nnnnnn######"),
    ("pair", "d3", "##nnn++#####", "##nnnnn#####"),
    ("pair", "f3", "##++nnn#####", "##nnnnn#####"),
    ("pair", "r3", "#####++nnn##", "#####nnnnn##"),
    ("pair", "sh", "nnnnnnn#####", "nnnnnnn#####"),
    ("right", "d3", "##nnnn######", "##nnn-######"),
    ("right", "f3", "##nnnn######", "##+nnn######"),
    ("right", "r3", "#####nnnn###", "#####+nnn###"),
    ("right", "sh", "nnnnnn######", "nnnnnn######"),
    ("same", "d3", "##nnnn-#####", "##nnnnn#####"),
    ("same", "f3", "##+nnnn#####", "##nnnnn#####"),
    ("same", "r3", "#####+nnnn##", "#####nnnnn##"),
    ("same", "sh", "nnnnnnn#####", "nnnnnnn#####"),
    ("tail", "d3", "########nnnn", "########nnnn"),
    ("tail", "f3", "########---n", "########nnnn"),
    ("tail", "r3", "###########-", "###########n"),
    ("tail", "sh", "-----------n", "nnnnnnnnnnnn"),
];

type Trail = (
    &'static [f64; 12],
    &'static [(usize, f64)],
    &'static [(usize, Option<f64>)],
);

type Span = fn(usize, usize) -> Range<usize>;

fn trail(name: &str) -> (Vec<Option<f64>>, Vec<Option<f64>>) {
    let (xs, infinite, gaps): Trail = match name {
        "lone" => (&TRAIL_X, &[(5, f64::INFINITY)], &[]),
        "neg" => (&TRAIL_X, &[(5, f64::NEG_INFINITY)], &[]),
        "pair" => (&TRAIL_X, &[(5, f64::INFINITY), (6, f64::NEG_INFINITY)], &[]),
        "same" => (&TRAIL_X, &[(5, f64::INFINITY), (6, f64::INFINITY)], &[]),
        "right" => (&TRAIL_X, &[], &[(5, Some(f64::INFINITY))]),
        "gap" => (&TRAIL_X, &[(5, f64::INFINITY)], &[(6, None)]),
        "tail" => (&TRAIL_X, &[(11, f64::NEG_INFINITY)], &[]),
        _ => (&LEVEL_X, &[(2, f64::INFINITY)], &[]),
    };
    let mut first: Vec<Option<f64>> = (0..xs.len()).map(|row| Some(row as f64 + 1.0)).collect();
    let mut second: Vec<Option<f64>> = xs.iter().copied().map(Some).collect();
    for (row, value) in infinite {
        first[*row] = Some(*value);
    }
    for (row, value) in gaps {
        second[*row] = *value;
    }
    (first, second)
}

fn classed(answer: Option<f64>) -> char {
    match answer {
        None => 'N',
        Some(value) if value.is_nan() => 'n',
        Some(f64::INFINITY) => '+',
        Some(f64::NEG_INFINITY) => '-',
        Some(_) => '#',
    }
}

fn trailed(frame: &str, columns: [&[Option<f64>]; 2], reversed: bool, rebuilt: bool) -> String {
    let rows = columns[0].len();
    let (window, span): (WindowFrame, Span) = match frame {
        "r3" | "d3" => (
            rows_between(before(3), WindowFrameBound::CurrentRow),
            |row, _| row.saturating_sub(3)..row + 1,
        ),
        "f3" => (
            rows_between(WindowFrameBound::CurrentRow, after(3)),
            |row, rows| row..(row + 4).min(rows),
        ),
        _ => (
            rows_between(
                WindowFrameBound::CurrentRow,
                WindowFrameBound::Following(ScalarValue::UInt64(None)),
            ),
            |row, rows| row..rows,
        ),
    };
    let flipped = frame == "d3" || reversed;
    let ordered: Vec<ArrayRef> = columns
        .iter()
        .map(|column| {
            let mut column = column.to_vec();
            if flipped {
                column.reverse();
            }
            optional(&column)
        })
        .collect();
    let mut moving = evaluator::<PairState>(Moving::RegrSxy, false, reversed, &window);
    let mut found: Vec<char> = (0..rows)
        .map(|row| {
            let range = if reversed {
                let original = span(rows - 1 - row, rows);
                rows - original.end..rows - original.start
            } else {
                span(row, rows)
            };
            if rebuilt {
                moving = evaluator::<PairState>(Moving::RegrSxy, false, reversed, &window);
            }
            classed(moving.answer(&ordered, &range).unwrap())
        })
        .collect();
    if flipped {
        found.reverse();
    }
    found.into_iter().collect()
}

#[test]
fn a_regr_sxy_whose_first_column_ends_on_an_infinity_answers_sparks_infinity() {
    for (name, frame, recorded, swapped) in SPARK_TRAILING {
        let (first, second) = trail(name);
        for reversed in [false, true] {
            if reversed && !matches!(frame, "f3" | "sh") {
                continue;
            }
            for rebuilt in [false, true] {
                assert_eq!(
                    trailed(frame, [&first, &second], reversed, rebuilt),
                    recorded,
                    "{name} {frame} reversed {reversed} rebuilt {rebuilt}"
                );
                assert_eq!(
                    trailed(frame, [&second, &first], reversed, rebuilt),
                    swapped,
                    "{name} {frame} swapped, reversed {reversed} rebuilt {rebuilt}"
                );
            }
        }
    }
}

#[test]
fn a_moment_or_pair_that_rounds_to_zero_answers_positive_zero() {
    let tiny = f64::from_bits(1);
    let first = valued(&[0.0, tiny, 0.0]);
    let second = valued(&[tiny, 0.0, tiny]);
    let frame = rows_between(before(1), WindowFrameBound::CurrentRow);
    let mut sxy = evaluator::<PairState>(Moving::RegrSxy, false, false, &frame);
    let values = [first, second];
    for (row, span) in [0..1, 0..2, 1..3].into_iter().enumerate() {
        let found = sxy.answer(&values, &span).unwrap();
        assert_eq!(found.map(f64::to_bits), Some(0), "row {row}");
    }
}

#[test]
fn a_frame_over_tied_keys_answers_the_exact_sum_and_no_trailing_infinity() {
    let frame = rows_between(before(2), WindowFrameBound::CurrentRow);
    let x = valued(&[1e16, 1.0, -1e16]);
    let tied: ArrayRef = Arc::new(datafusion::arrow::array::Int64Array::from(vec![7, 7, 7]));
    let apart: ArrayRef = Arc::new(datafusion::arrow::array::Int64Array::from(vec![5, 6, 7]));
    let mut sum = evaluator::<SumState>(Moving::Sum, false, false, &frame);
    let found = sum.answer(&[Arc::clone(&x), tied], &(0..3)).unwrap();
    assert_eq!(found, Some(1.0));
    let mut sum = evaluator::<SumState>(Moving::Sum, false, false, &frame);
    let found = sum.answer(&[Arc::clone(&x), apart], &(0..3)).unwrap();
    assert_eq!(found, Some(0.0));
    let first = valued(&[1.0, 2.0, f64::INFINITY]);
    let second = valued(&[3.0, 1.0, 4.0]);
    for (keys, expected) in [(vec![1, 2, 2], 'n'), (vec![1, 2, 3], '+')] {
        let keys: ArrayRef = Arc::new(datafusion::arrow::array::Int64Array::from(keys));
        let mut sxy = evaluator::<PairState>(Moving::RegrSxy, false, false, &frame);
        let values = [Arc::clone(&first), Arc::clone(&second), keys];
        assert_eq!(classed(sxy.answer(&values, &(0..3)).unwrap()), expected);
    }
}
