#![allow(clippy::cast_possible_truncation, clippy::cast_precision_loss)]

use std::ops::Range;
use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, Float64Array, Int64Array};
use datafusion::common::ScalarValue;
use datafusion::functions_aggregate::sum::sum_udaf;
use datafusion::logical_expr::{WindowFrame, WindowFrameBound, WindowFrameUnits};

use super::super::Door;
use super::super::spark::{Family, Moving};
use super::super::states::{MomentState, PairState, Running, SumState};
use super::{MovingEvaluator, MovingFrameWindow};

struct Seeds(u64);

impl Seeds {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
}

fn walk(rows: usize, seed: u64) -> Vec<f64> {
    let mut seeds = Seeds(seed);
    let mut level = 100.0;
    (0..rows)
        .map(|_| {
            level += (seeds.next() >> 11) as f64 / (1u64 << 53) as f64 - 0.5;
            level
        })
        .collect()
}

fn ascending(rows: usize, seed: u64, tied: u64) -> Vec<i64> {
    let mut seeds = Seeds(seed);
    let mut key = 0i64;
    (0..rows)
        .map(|_| {
            if seeds.next() % 100 >= tied {
                key += 1 + (seeds.next() % 3).cast_signed();
            }
            key
        })
        .collect()
}

fn between(units: WindowFrameUnits, start: WindowFrameBound, end: WindowFrameBound) -> WindowFrame {
    WindowFrame::new_bounds(units, start, end)
}

fn back(units: WindowFrameUnits, rows: i64) -> WindowFrameBound {
    WindowFrameBound::Preceding(if units == WindowFrameUnits::Groups {
        ScalarValue::UInt64(Some(rows.cast_unsigned()))
    } else {
        ScalarValue::Int64(Some(rows))
    })
}

fn ahead(rows: i64) -> WindowFrameBound {
    WindowFrameBound::Following(ScalarValue::Int64(Some(rows)))
}

#[derive(Clone, Copy)]
enum Span {
    Behind(i64),
    Ahead(i64),
    Groups(usize),
}

impl Span {
    fn of(self, keys: &[i64], row: usize) -> Range<usize> {
        let first = keys.partition_point(|key| *key < keys[row]);
        let last = keys.partition_point(|key| *key <= keys[row]);
        match self {
            Self::Behind(width) => keys.partition_point(|key| *key < keys[row] - width)..last,
            Self::Ahead(width) => first..keys.partition_point(|key| *key <= keys[row] + width),
            Self::Groups(groups) => {
                let mut start = first;
                for _ in 0..groups {
                    if start == 0 {
                        break;
                    }
                    start = keys.partition_point(|key| *key < keys[start - 1]);
                }
                start..last
            }
        }
    }
}

struct Shape {
    frame: WindowFrame,
    reversed: bool,
    span: Span,
    kept: usize,
}

fn shapes() -> Vec<Shape> {
    let range = WindowFrameUnits::Range;
    let groups = WindowFrameUnits::Groups;
    vec![
        Shape {
            frame: between(range, back(range, 400), WindowFrameBound::CurrentRow),
            reversed: false,
            span: Span::Behind(400),
            kept: 0,
        },
        Shape {
            frame: between(range, back(range, 400), WindowFrameBound::CurrentRow),
            reversed: false,
            span: Span::Behind(400),
            kept: 13,
        },
        Shape {
            frame: between(range, WindowFrameBound::CurrentRow, ahead(400)),
            reversed: false,
            span: Span::Ahead(400),
            kept: 0,
        },
        Shape {
            frame: between(range, back(range, 400), WindowFrameBound::CurrentRow),
            reversed: true,
            span: Span::Ahead(400),
            kept: 0,
        },
        Shape {
            frame: between(groups, back(groups, 100), WindowFrameBound::CurrentRow),
            reversed: false,
            span: Span::Groups(100),
            kept: 0,
        },
    ]
}

fn evaluator<S: Running>(kind: Moving, shape: &Shape) -> MovingEvaluator<S> {
    MovingEvaluator::new(
        &MovingFrameWindow::new(
            sum_udaf(),
            kind,
            false,
            Door::Spark { ansi: true },
            &shape.frame,
        ),
        shape.reversed,
    )
}

fn bits(answers: &[Option<f64>]) -> Vec<Option<u64>> {
    answers
        .iter()
        .map(|answer| answer.map(f64::to_bits))
        .collect()
}

struct Run {
    answers: Vec<Option<f64>>,
    batches: usize,
    rebuilds: usize,
}

fn bounded<S: Running>(
    kind: Moving,
    columns: &[&[f64]],
    keys: &[i64],
    floats: bool,
    batch: usize,
    shape: &Shape,
) -> Run {
    let mut moving = evaluator::<S>(kind, shape);
    let rows = keys.len();
    let order: Vec<i64> = if shape.reversed {
        keys.iter().map(|key| -key).collect()
    } else {
        keys.to_vec()
    };
    let mut answers = Vec::with_capacity(rows);
    let (mut cut, mut next, mut upto, mut batches) = (0, 0, 0, 0);
    while next < rows {
        upto = (upto + batch).min(rows);
        let mut buffer: Vec<ArrayRef> = columns
            .iter()
            .map(|column| Arc::new(Float64Array::from(column[cut..upto].to_vec())) as ArrayRef)
            .collect();
        buffer.push(if floats {
            Arc::new(Float64Array::from_iter_values(
                keys[cut..upto].iter().map(|key| *key as f64),
            ))
        } else {
            Arc::new(Int64Array::from(keys[cut..upto].to_vec()))
        });
        let answered = next;
        while next < upto {
            let span = shape.span.of(&order, next);
            if upto < rows && span.end >= upto {
                break;
            }
            answers.push(
                moving
                    .answer(&buffer, &(span.start - cut..span.end - cut))
                    .unwrap(),
            );
            next += 1;
        }
        batches += usize::from(next > answered);
        if next > 0 {
            let start = shape.span.of(&order, next - 1).start;
            cut = start.saturating_sub(shape.kept).min(next).max(cut);
        }
    }
    Run {
        answers,
        batches,
        rebuilds: moving.rebuilds,
    }
}

fn reversed(values: &[f64]) -> Vec<f64> {
    values.iter().rev().copied().collect()
}

fn follows<S: Running>(kind: Moving, columns: &[&[f64]], keys: &[i64], shape: &Shape) {
    let whole = bounded::<S>(kind, columns, keys, false, keys.len(), shape);
    let sliced = bounded::<S>(kind, columns, keys, false, 97, shape);
    let floated = bounded::<S>(kind, columns, keys, true, 97, shape);
    assert_eq!(bits(&sliced.answers), bits(&whole.answers), "{kind:?}");
    assert_eq!(bits(&floated.answers), bits(&whole.answers), "{kind:?}");
    assert!(
        sliced.rebuilds * 4 < floated.rebuilds,
        "{kind:?}: {} rebuilds over integer keys, {} over float keys",
        sliced.rebuilds,
        floated.rebuilds
    );
    assert!(
        floated.rebuilds >= floated.batches,
        "{kind:?}: {} rebuilds in {} batches over float keys",
        floated.rebuilds,
        floated.batches
    );
}

const FOLLOWED: [Moving; 8] = [
    Moving::Sum,
    Moving::Avg,
    Moving::VarPop,
    Moving::StddevSamp,
    Moving::RegrSxy,
    Moving::RegrSlope,
    Moving::RegrIntercept,
    Moving::Corr,
];

#[test]
fn a_range_or_groups_frame_follows_new_arrays_by_the_cut_its_current_row_gives() {
    let keys = ascending(4000, 0x9e37_79b9_7f4a_7c15, 12);
    let first = walk(4000, 0x2545_f491_4f6c_dd1d);
    let second = walk(4000, 0x5851_f42d_4c95_7f2d);
    for shape in shapes() {
        let (keys, first, second) = if shape.reversed {
            (
                keys.iter().rev().copied().collect(),
                reversed(&first),
                reversed(&second),
            )
        } else {
            (keys.clone(), first.clone(), second.clone())
        };
        for kind in FOLLOWED {
            let columns: Vec<&[f64]> = if kind.arguments() == 2 {
                vec![&first, &second]
            } else {
                vec![&first]
            };
            match kind.family() {
                Family::Sum => follows::<SumState>(kind, &columns, &keys, &shape),
                Family::Moments => follows::<MomentState>(kind, &columns, &keys, &shape),
                Family::Pairs => follows::<PairState>(kind, &columns, &keys, &shape),
            }
        }
    }
}

#[test]
fn a_range_frame_whose_edge_rows_are_tied_rebuilds_on_new_arrays_and_answers_the_same() {
    let series = walk(3000, 0x9e37_79b9_7f4a_7c15);
    let shape = &shapes()[0];
    for tied in [85, 100] {
        let keys = ascending(3000, 0x2545_f491_4f6c_dd1d, tied);
        let whole = bounded::<MomentState>(Moving::VarPop, &[&series], &keys, false, 3000, shape);
        let sliced = bounded::<MomentState>(Moving::VarPop, &[&series], &keys, false, 97, shape);
        assert_eq!(bits(&sliced.answers), bits(&whole.answers), "{tied}");
        assert!(tied == 100 || sliced.rebuilds > 1, "{tied}");
    }
}
