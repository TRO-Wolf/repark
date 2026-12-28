use std::fmt::Debug;

use datafusion::common::Result as DataFusionResult;

use super::exact::{Exact, PRODUCT_CELLS, PRODUCT_SCALE, SUM_CELLS, SUM_SCALE, Scaled, Wide};
use super::spark::{Columns, HUGE, Moving, SUM_HUGE, divide_by_zero};

pub(super) trait Running: Debug + Send + Sync + 'static {
    fn new(kind: Moving) -> Self;

    fn step(&mut self, columns: &Columns<'_>, row: usize, taken: bool);

    fn clear(&mut self);

    fn flagged(&self) -> bool;

    fn answer(&mut self, kind: Moving, ansi: bool) -> DataFusionResult<Option<f64>>;
}

#[inline]
fn signed(taken: bool) -> i64 {
    if taken { -1 } else { 1 }
}

#[derive(Debug, Clone, Copy, Default)]
struct Loose {
    nan: i64,
    up: i64,
    down: i64,
}

impl Loose {
    #[inline]
    fn count(&mut self, value: f64, sign: i64) {
        if value.is_nan() {
            self.nan += sign;
        } else if value > 0.0 {
            self.up += sign;
        } else {
            self.down += sign;
        }
    }

    fn summed(self) -> Option<f64> {
        if self.nan != 0 || (self.up != 0 && self.down != 0) {
            Some(f64::NAN)
        } else if self.up != 0 {
            Some(f64::INFINITY)
        } else if self.down != 0 {
            Some(f64::NEG_INFINITY)
        } else {
            None
        }
    }
}

fn comoment(
    rows: u64,
    left: &Wide,
    right: &Wide,
    products: &Wide,
    square: &mut Wide,
    scaled: &mut Wide,
    out: &mut Wide,
) {
    square.product(left, right);
    scaled.scaled(products, rows);
    out.difference(scaled, square);
}

#[derive(Debug, Default)]
pub(super) struct SumState {
    rows: i64,
    flagged: i64,
    loose: Loose,
    sum: Exact<SUM_CELLS>,
    total: Wide,
    work: Wide,
}

impl Running for SumState {
    fn new(_kind: Moving) -> Self {
        Self::default()
    }

    #[inline]
    fn step(&mut self, columns: &Columns<'_>, row: usize, taken: bool) {
        let value = columns.picked(row);
        let sign = signed(taken);
        self.rows += sign;
        if value.is_finite() {
            if value.abs() > SUM_HUGE {
                self.flagged += sign;
            }
            self.sum.add(value, taken);
        } else {
            self.loose.count(value, sign);
        }
    }

    fn clear(&mut self) {
        self.rows = 0;
        self.flagged = 0;
        self.loose = Loose::default();
        self.sum.clear();
    }

    fn flagged(&self) -> bool {
        self.flagged != 0
    }

    fn answer(&mut self, kind: Moving, _ansi: bool) -> DataFusionResult<Option<f64>> {
        if self.rows == 0 {
            return Ok(None);
        }
        if let Some(value) = self.loose.summed() {
            return Ok(Some(value));
        }
        self.sum.wide(SUM_SCALE, &mut self.total);
        Ok(Some(if kind == Moving::Sum {
            self.total.rounded()
        } else {
            self.total
                .quotient(self.rows.unsigned_abs(), &mut self.work)
        }))
    }
}

#[derive(Debug, Default)]
pub(super) struct MomentState {
    rows: i64,
    flagged: i64,
    loose: i64,
    sum: Exact<SUM_CELLS>,
    squares: Exact<PRODUCT_CELLS>,
    total: Wide,
    power: Wide,
    square: Wide,
    scaled: Wide,
    spread: Wide,
}

impl Running for MomentState {
    fn new(_kind: Moving) -> Self {
        Self::default()
    }

    #[inline]
    fn step(&mut self, columns: &Columns<'_>, row: usize, taken: bool) {
        let value = columns.picked(row);
        let sign = signed(taken);
        self.rows += sign;
        if value.is_finite() {
            if value.abs() > HUGE {
                self.flagged += sign;
            }
            self.sum.add(value, taken);
            self.squares.add_product(value, value, taken);
        } else {
            self.loose += sign;
        }
    }

    fn clear(&mut self) {
        self.rows = 0;
        self.flagged = 0;
        self.loose = 0;
        self.sum.clear();
        self.squares.clear();
    }

    fn flagged(&self) -> bool {
        self.flagged != 0
    }

    fn answer(&mut self, kind: Moving, _ansi: bool) -> DataFusionResult<Option<f64>> {
        let rows = self.rows.unsigned_abs();
        let sample = matches!(kind, Moving::VarSamp | Moving::StddevSamp);
        if rows == 0 || (sample && rows == 1) {
            return Ok(None);
        }
        if self.loose != 0 {
            return Ok(Some(f64::NAN));
        }
        self.sum.wide(SUM_SCALE, &mut self.total);
        self.squares.wide(PRODUCT_SCALE, &mut self.power);
        comoment(
            rows,
            &self.total,
            &self.total,
            &self.power,
            &mut self.square,
            &mut self.scaled,
            &mut self.spread,
        );
        let spread = self.spread.scale();
        let count = Scaled::count(rows);
        let divisor = match kind {
            Moving::RegrSxx | Moving::RegrSyy => count,
            Moving::VarPop | Moving::StddevPop => count.times(count),
            _ => count.times(Scaled::count(rows - 1)),
        };
        let variance = spread.over(divisor);
        Ok(Some(match kind {
            Moving::StddevPop | Moving::StddevSamp => variance.root().value(),
            _ => variance.value(),
        }))
    }
}

#[derive(Debug, Default)]
struct PairWork {
    first: Wide,
    second: Wide,
    firsts: Wide,
    seconds: Wide,
    cross: Wide,
    square: Wide,
    scaled: Wide,
    spread_first: Wide,
    spread_second: Wide,
    spread_cross: Wide,
    lean: Wide,
}

#[derive(Debug, Default)]
pub(super) struct PairState {
    rows: i64,
    flagged: i64,
    loose_first: i64,
    loose_second: i64,
    squares_first: bool,
    squares_second: bool,
    first: Exact<SUM_CELLS>,
    second: Exact<SUM_CELLS>,
    firsts: Exact<PRODUCT_CELLS>,
    seconds: Exact<PRODUCT_CELLS>,
    cross: Exact<PRODUCT_CELLS>,
    work: PairWork,
}

impl PairState {
    fn spread_second(&mut self, rows: u64) -> bool {
        self.seconds.wide(PRODUCT_SCALE, &mut self.work.seconds);
        let work = &mut self.work;
        comoment(
            rows,
            &work.second,
            &work.second,
            &work.seconds,
            &mut work.square,
            &mut work.scaled,
            &mut work.spread_second,
        );
        work.spread_second.is_zero()
    }

    fn spread_first(&mut self, rows: u64) -> bool {
        self.firsts.wide(PRODUCT_SCALE, &mut self.work.firsts);
        let work = &mut self.work;
        comoment(
            rows,
            &work.first,
            &work.first,
            &work.firsts,
            &mut work.square,
            &mut work.scaled,
            &mut work.spread_first,
        );
        work.spread_first.is_zero()
    }

    fn spread_cross(&mut self, rows: u64) {
        self.cross.wide(PRODUCT_SCALE, &mut self.work.cross);
        let work = &mut self.work;
        comoment(
            rows,
            &work.second,
            &work.first,
            &work.cross,
            &mut work.square,
            &mut work.scaled,
            &mut work.spread_cross,
        );
    }

    fn intercept(&mut self, rows: u64) -> f64 {
        let work = &mut self.work;
        work.square.product(&work.first, &work.spread_second);
        work.scaled.product(&work.second, &work.spread_cross);
        work.lean.difference(&work.square, &work.scaled);
        work.lean
            .scale()
            .over(Scaled::count(rows).times(work.spread_second.scale()))
            .value()
    }
}

impl Running for PairState {
    fn new(kind: Moving) -> Self {
        Self {
            squares_first: matches!(kind, Moving::RegrR2 | Moving::Corr),
            squares_second: !matches!(kind, Moving::RegrSxy),
            ..Self::default()
        }
    }

    #[inline]
    fn step(&mut self, columns: &Columns<'_>, row: usize, taken: bool) {
        let (first, second) = (columns.first(row), columns.second(row));
        let sign = signed(taken);
        self.rows += sign;
        let first_fine = first.is_finite();
        let second_fine = second.is_finite();
        if (first_fine && first.abs() > HUGE) || (second_fine && second.abs() > HUGE) {
            self.flagged += sign;
        }
        if first_fine {
            self.first.add(first, taken);
            if self.squares_first {
                self.firsts.add_product(first, first, taken);
            }
        } else {
            self.loose_first += sign;
        }
        if second_fine {
            self.second.add(second, taken);
            if self.squares_second {
                self.seconds.add_product(second, second, taken);
            }
        } else {
            self.loose_second += sign;
        }
        if first_fine && second_fine {
            self.cross.add_product(second, first, taken);
        }
    }

    fn clear(&mut self) {
        self.rows = 0;
        self.flagged = 0;
        self.loose_first = 0;
        self.loose_second = 0;
        self.first.clear();
        self.second.clear();
        self.firsts.clear();
        self.seconds.clear();
        self.cross.clear();
    }

    fn flagged(&self) -> bool {
        self.flagged != 0
    }

    fn answer(&mut self, kind: Moving, ansi: bool) -> DataFusionResult<Option<f64>> {
        let rows = self.rows.unsigned_abs();
        if rows == 0 || (kind == Moving::Corr && rows < 2) {
            return Ok(None);
        }
        let loose = self.loose_first != 0 || self.loose_second != 0;
        self.first.wide(SUM_SCALE, &mut self.work.first);
        self.second.wide(SUM_SCALE, &mut self.work.second);
        let flat_second = self.squares_second && self.loose_second == 0 && self.spread_second(rows);
        if matches!(
            kind,
            Moving::RegrSlope | Moving::RegrIntercept | Moving::RegrR2
        ) && flat_second
        {
            return Ok(None);
        }
        let flat_first = self.squares_first && self.loose_first == 0 && self.spread_first(rows);
        if kind == Moving::RegrR2 && flat_first {
            return Ok(Some(1.0));
        }
        if loose {
            return Ok(Some(f64::NAN));
        }
        if kind == Moving::Corr && (flat_first || flat_second) {
            return divide_by_zero(ansi);
        }
        self.spread_cross(rows);
        let cross = self.work.spread_cross.scale();
        Ok(Some(match kind {
            Moving::RegrSxy => cross.over(Scaled::count(rows)).value(),
            Moving::RegrSlope => cross.over(self.work.spread_second.scale()).value(),
            Moving::RegrIntercept => self.intercept(rows),
            Moving::RegrR2 => cross
                .times(cross)
                .over(
                    self.work
                        .spread_second
                        .scale()
                        .times(self.work.spread_first.scale()),
                )
                .value(),
            _ => cross
                .over(
                    self.work
                        .spread_second
                        .scale()
                        .times(self.work.spread_first.scale())
                        .root(),
                )
                .value(),
        }))
    }
}
