use std::fmt::Debug;
use std::ops::Range;

use datafusion::common::Result as DataFusionResult;

use super::exact::{
    Exact, NEAR_STEPS, Near, PRODUCT_CELLS, PRODUCT_SCALE, SUM_CELLS, SUM_SCALE, Scaled, Wide,
    Window, comoment_window, near_comoment, near_value,
};
use super::spark::{Columns, HUGE, Moving, SUM_HUGE, divide_by_zero};

pub(super) trait Running: Debug + Send + Sync + 'static {
    fn new(kind: Moving) -> Self;

    fn step(&mut self, columns: &Columns<'_>, row: usize, taken: bool);

    fn clear(&mut self);

    fn flagged(&self) -> bool;

    fn answer(
        &mut self,
        kind: Moving,
        ansi: bool,
        frame: &Frame<'_, '_>,
    ) -> DataFusionResult<Option<f64>>;
}

pub(super) struct Frame<'a, 'b> {
    pub(super) columns: &'a Columns<'b>,
    pub(super) range: &'a Range<usize>,
    pub(super) reversed: bool,
    pub(super) tied: bool,
}

impl Frame<'_, '_> {
    fn last_two(&self) -> Option<(usize, usize)> {
        let mut found = [0; 2];
        let mut count = 0;
        let mut visit = |row: usize| {
            if self.columns.valued(row) {
                found[count] = row;
                count += 1;
            }
            count == 2
        };
        if self.reversed {
            for row in self.range.clone() {
                if visit(row) {
                    break;
                }
            }
        } else {
            for row in self.range.clone().rev() {
                if visit(row) {
                    break;
                }
            }
        }
        (count == 2).then_some((found[0], found[1]))
    }
}

#[inline]
fn signed(taken: bool) -> i64 {
    if taken { -1 } else { 1 }
}

const NEAR_MISSES: u8 = 8;

#[derive(Debug, Clone, Copy)]
struct Quick {
    on: bool,
    steps: u64,
    misses: u8,
}

impl Default for Quick {
    fn default() -> Self {
        Self {
            on: true,
            steps: 0,
            misses: 0,
        }
    }
}

impl Quick {
    #[inline]
    fn takes(&mut self, within: bool) -> bool {
        if !self.on {
            return false;
        }
        if !within {
            self.on = false;
            return false;
        }
        self.steps += 1;
        true
    }

    #[inline]
    fn ready(self, rows: u64) -> bool {
        self.on && self.steps < NEAR_STEPS && rows < NEAR_STEPS
    }

    #[inline]
    fn count(&mut self, decided: bool) {
        if decided {
            self.misses = 0;
        } else {
            self.misses += 1;
            if self.misses >= NEAR_MISSES {
                self.on = false;
            }
        }
    }
}

fn near_of(window: Option<Window>) -> Option<Near> {
    window.and_then(Window::near)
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

    fn any(self) -> bool {
        self.nan != 0 || self.up != 0 || self.down != 0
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

fn finished(kind: Moving, rows: u64, cross: Scaled, second: Scaled, first: Scaled) -> f64 {
    match kind {
        Moving::RegrSxy => cross.over(Scaled::count(rows)).value(),
        Moving::RegrSlope => cross.over(second).value(),
        Moving::RegrR2 => cross.times(cross).over(second.times(first)).value(),
        _ => cross.over(second.times(first).root()).value(),
    }
}

fn agree(left: &DataFusionResult<Option<f64>>, right: &DataFusionResult<Option<f64>>) -> bool {
    match (left, right) {
        (Ok(left), Ok(right)) => left.map(f64::to_bits) == right.map(f64::to_bits),
        (Err(_), Err(_)) => true,
        _ => false,
    }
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

    fn answer(
        &mut self,
        kind: Moving,
        _ansi: bool,
        _frame: &Frame<'_, '_>,
    ) -> DataFusionResult<Option<f64>> {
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
    quick: Quick,
    near_sum: Near,
    near_squares: Near,
    total: Wide,
    power: Wide,
    square: Wide,
    scaled: Wide,
    spread: Wide,
}

impl MomentState {
    fn exact_spread(&mut self, rows: u64) -> Scaled {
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
        self.spread.scale()
    }

    fn quick_spread(&mut self, rows: u64) -> Option<Scaled> {
        if !self.quick.ready(rows) {
            return None;
        }
        let spread = near_comoment(rows, self.near_sum, self.near_sum, self.near_squares);
        self.quick.count(spread.is_some());
        spread
    }

    fn reseed(&mut self) {
        if !self.quick.on {
            return;
        }
        if let (Some(sum), Some(squares)) = (
            near_of(self.sum.window(SUM_SCALE)),
            near_of(self.squares.window(PRODUCT_SCALE)),
        ) {
            self.near_sum = sum;
            self.near_squares = squares;
            self.quick.steps = 0;
        }
    }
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
            if self.quick.takes(near_value(value)) {
                self.near_sum.add(value, taken);
                self.near_squares.add_square(value, taken);
            }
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
        self.quick = Quick::default();
        self.near_sum = Near::default();
        self.near_squares = Near::default();
    }

    fn flagged(&self) -> bool {
        self.flagged != 0
    }

    fn answer(
        &mut self,
        kind: Moving,
        _ansi: bool,
        _frame: &Frame<'_, '_>,
    ) -> DataFusionResult<Option<f64>> {
        let rows = self.rows.unsigned_abs();
        let sample = matches!(kind, Moving::VarSamp | Moving::StddevSamp);
        if rows == 0 || (sample && rows == 1) {
            return Ok(None);
        }
        if self.loose != 0 {
            return Ok(Some(f64::NAN));
        }
        let spread = if let Some(spread) = self.quick_spread(rows) {
            debug_assert_eq!(spread, self.exact_spread(rows));
            spread
        } else {
            let filtered = match (
                self.sum.window(SUM_SCALE),
                self.squares.window(PRODUCT_SCALE),
            ) {
                (Some(sum), Some(squares)) => comoment_window(rows, sum, sum, squares),
                _ => None,
            };
            let spread = match filtered {
                Some(spread) => {
                    debug_assert_eq!(spread, self.exact_spread(rows));
                    spread
                }
                None => self.exact_spread(rows),
            };
            self.reseed();
            spread
        };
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
    single: Wide,
}

#[derive(Debug, Default)]
pub(super) struct PairState {
    rows: i64,
    flagged: i64,
    loose_first: Loose,
    loose_second: Loose,
    squares_first: bool,
    squares_second: bool,
    first: Exact<SUM_CELLS>,
    second: Exact<SUM_CELLS>,
    firsts: Exact<PRODUCT_CELLS>,
    seconds: Exact<PRODUCT_CELLS>,
    cross: Exact<PRODUCT_CELLS>,
    quick_kind: bool,
    quick: Quick,
    near_first: Near,
    near_second: Near,
    near_firsts: Near,
    near_seconds: Near,
    near_cross: Near,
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

    fn side(&mut self, rows: u64, value: f64, total: &Wide) -> i32 {
        let mut single = Exact::<SUM_CELLS>::default();
        single.add(value, false);
        single.wide(SUM_SCALE, &mut self.work.single);
        self.work.scaled.scaled(&self.work.single, rows);
        self.work.lean.difference(&self.work.scaled, total);
        self.work.lean.signum()
    }

    fn trailing(&mut self, rows: u64, frame: &Frame<'_, '_>) -> f64 {
        let infinite = self.loose_first.up + self.loose_first.down;
        if frame.tied
            || self.loose_first.nan != 0
            || self.loose_second.any()
            || !(1..=2).contains(&infinite)
        {
            return f64::NAN;
        }
        let Some((last, before)) = frame.last_two() else {
            return f64::NAN;
        };
        let columns = frame.columns;
        let (left_last, left_before) = (columns.first(last), columns.first(before));
        let (right_last, right_before) = (columns.second(last), columns.second(before));
        let sign = |value: f64| if value.is_sign_negative() { -1 } else { 1 };
        let total = std::mem::take(&mut self.work.second);
        let entered = if left_last.is_infinite() && left_before.is_finite() && infinite == 1 {
            sign(left_last) * self.side(rows, right_last, &total)
        } else if left_before.is_infinite()
            && ((left_last.is_finite() && infinite == 1)
                || (left_last.is_infinite() && sign(left_last) != sign(left_before)))
        {
            let after = -sign(left_before) * self.side(rows, right_last, &total);
            let mut single = Exact::<SUM_CELLS>::default();
            single.add(right_last, false);
            single.wide(SUM_SCALE, &mut self.work.single);
            let mut held = Wide::default();
            held.difference(&total, &self.work.single);
            let entered = sign(left_before) * self.side(rows - 1, right_before, &held);
            if entered == after { entered } else { 0 }
        } else {
            0
        };
        self.work.second = total;
        if entered == 0 {
            f64::NAN
        } else {
            f64::from(entered) * f64::INFINITY
        }
    }

    fn filtered(
        &mut self,
        kind: Moving,
        ansi: bool,
        rows: u64,
    ) -> Option<DataFusionResult<Option<f64>>> {
        let first = self.first.window(SUM_SCALE)?;
        let second = self.second.window(SUM_SCALE)?;
        let spread_second = if self.squares_second {
            comoment_window(rows, second, second, self.seconds.window(PRODUCT_SCALE)?)?
        } else {
            Scaled::ZERO
        };
        let flat_second = self.squares_second && spread_second.is_zero();
        if matches!(
            kind,
            Moving::RegrSlope | Moving::RegrIntercept | Moving::RegrR2
        ) && flat_second
        {
            return Some(Ok(None));
        }
        let spread_first = if self.squares_first {
            comoment_window(rows, first, first, self.firsts.window(PRODUCT_SCALE)?)?
        } else {
            Scaled::ZERO
        };
        let flat_first = self.squares_first && spread_first.is_zero();
        if kind == Moving::RegrR2 && flat_first {
            return Some(Ok(Some(1.0)));
        }
        if kind == Moving::Corr && (flat_first || flat_second) {
            return Some(divide_by_zero(ansi));
        }
        let cross = comoment_window(rows, second, first, self.cross.window(PRODUCT_SCALE)?)?;
        Some(Ok(Some(finished(
            kind,
            rows,
            cross,
            spread_second,
            spread_first,
        ))))
    }

    fn exact(
        &mut self,
        kind: Moving,
        ansi: bool,
        frame: &Frame<'_, '_>,
        rows: u64,
        loose: bool,
    ) -> DataFusionResult<Option<f64>> {
        self.first.wide(SUM_SCALE, &mut self.work.first);
        self.second.wide(SUM_SCALE, &mut self.work.second);
        let flat_second =
            self.squares_second && !self.loose_second.any() && self.spread_second(rows);
        if matches!(
            kind,
            Moving::RegrSlope | Moving::RegrIntercept | Moving::RegrR2
        ) && flat_second
        {
            return Ok(None);
        }
        let flat_first = self.squares_first && !self.loose_first.any() && self.spread_first(rows);
        if kind == Moving::RegrR2 && flat_first {
            return Ok(Some(1.0));
        }
        if loose {
            return Ok(Some(if kind == Moving::RegrSxy {
                self.trailing(rows, frame)
            } else {
                f64::NAN
            }));
        }
        if kind == Moving::Corr && (flat_first || flat_second) {
            return divide_by_zero(ansi);
        }
        self.spread_cross(rows);
        let cross = self.work.spread_cross.scale();
        Ok(Some(if kind == Moving::RegrIntercept {
            self.intercept(rows)
        } else {
            finished(
                kind,
                rows,
                cross,
                self.work.spread_second.scale(),
                self.work.spread_first.scale(),
            )
        }))
    }

    fn quick_answer(&mut self, kind: Moving, rows: u64) -> Option<f64> {
        if !self.quick.ready(rows) {
            return None;
        }
        let found = self.quick_parts(kind, rows);
        self.quick.count(found.is_some());
        found
    }

    fn quick_parts(&self, kind: Moving, rows: u64) -> Option<f64> {
        let spread_second = if self.squares_second {
            near_comoment(rows, self.near_second, self.near_second, self.near_seconds)?
        } else {
            Scaled::ZERO
        };
        let spread_first = if self.squares_first {
            near_comoment(rows, self.near_first, self.near_first, self.near_firsts)?
        } else {
            Scaled::ZERO
        };
        let cross = near_comoment(rows, self.near_second, self.near_first, self.near_cross)?;
        Some(finished(kind, rows, cross, spread_second, spread_first))
    }

    fn reseed(&mut self) {
        if !self.quick.on {
            return;
        }
        let first = near_of(self.first.window(SUM_SCALE));
        let second = near_of(self.second.window(SUM_SCALE));
        let cross = near_of(self.cross.window(PRODUCT_SCALE));
        let firsts = if self.squares_first {
            near_of(self.firsts.window(PRODUCT_SCALE))
        } else {
            Some(Near::default())
        };
        let seconds = if self.squares_second {
            near_of(self.seconds.window(PRODUCT_SCALE))
        } else {
            Some(Near::default())
        };
        if let (Some(first), Some(second), Some(cross), Some(firsts), Some(seconds)) =
            (first, second, cross, firsts, seconds)
        {
            self.near_first = first;
            self.near_second = second;
            self.near_cross = cross;
            self.near_firsts = firsts;
            self.near_seconds = seconds;
            self.quick.steps = 0;
        }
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
            quick_kind: kind != Moving::RegrIntercept,
            quick: Quick {
                on: kind != Moving::RegrIntercept,
                ..Quick::default()
            },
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
        let near = self
            .quick
            .takes((!first_fine || near_value(first)) && (!second_fine || near_value(second)));
        if first_fine {
            self.first.add(first, taken);
            if near {
                self.near_first.add(first, taken);
            }
            if self.squares_first {
                self.firsts.add_product(first, first, taken);
                if near {
                    self.near_firsts.add_square(first, taken);
                }
            }
        } else {
            self.loose_first.count(first, sign);
        }
        if second_fine {
            self.second.add(second, taken);
            if near {
                self.near_second.add(second, taken);
            }
            if self.squares_second {
                self.seconds.add_product(second, second, taken);
                if near {
                    self.near_seconds.add_square(second, taken);
                }
            }
        } else {
            self.loose_second.count(second, sign);
        }
        if first_fine && second_fine {
            self.cross.add_product(second, first, taken);
            if near {
                self.near_cross.add_product(second, first, taken);
            }
        }
    }

    fn clear(&mut self) {
        self.rows = 0;
        self.flagged = 0;
        self.loose_first = Loose::default();
        self.loose_second = Loose::default();
        self.first.clear();
        self.second.clear();
        self.firsts.clear();
        self.seconds.clear();
        self.cross.clear();
        self.quick = Quick {
            on: self.quick_kind,
            ..Quick::default()
        };
        self.near_first = Near::default();
        self.near_second = Near::default();
        self.near_firsts = Near::default();
        self.near_seconds = Near::default();
        self.near_cross = Near::default();
    }

    fn flagged(&self) -> bool {
        self.flagged != 0
    }

    fn answer(
        &mut self,
        kind: Moving,
        ansi: bool,
        frame: &Frame<'_, '_>,
    ) -> DataFusionResult<Option<f64>> {
        let rows = self.rows.unsigned_abs();
        if rows == 0 || (kind == Moving::Corr && rows < 2) {
            return Ok(None);
        }
        let loose = self.loose_first.any() || self.loose_second.any();
        if !loose && kind != Moving::RegrIntercept {
            if let Some(value) = self.quick_answer(kind, rows) {
                let answer = Ok(Some(value));
                debug_assert!(agree(&answer, &self.exact(kind, ansi, frame, rows, loose)));
                return answer;
            }
            let filtered = self.filtered(kind, ansi, rows);
            self.reseed();
            if let Some(answer) = filtered {
                debug_assert!(agree(&answer, &self.exact(kind, ansi, frame, rows, loose)));
                return answer;
            }
        }
        self.exact(kind, ansi, frame, rows, loose)
    }
}
