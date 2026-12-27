use std::fmt::Debug;
use std::ops::Range;
use std::sync::{Arc, Weak};

use datafusion::arrow::array::{Array, ArrayRef};
use datafusion::arrow::datatypes::{DataType, FieldRef};
use datafusion::common::{Result as DataFusionResult, ScalarValue};
use datafusion::logical_expr::function::{PartitionEvaluatorArgs, WindowUDFFieldArgs};
use datafusion::logical_expr::{
    AggregateUDF, PartitionEvaluator, ReversedUDWF, Signature, Volatility, WindowUDF, WindowUDFImpl,
};

use super::same_columns;
use super::spark::{
    Columns, Family, HUGE, Moving, PairAnswer, SPARK_DIGITS_WIDTH, SUM_HUGE, UNIT_ROUNDOFF,
    answer_moments, answer_pairs, answer_sum, spark_answer,
};

pub(super) fn moving_kind(
    aggregate: &AggregateUDF,
    fields: &[FieldRef],
    distinct: bool,
) -> Option<Moving> {
    if distinct
        || fields
            .iter()
            .any(|field| field.data_type() != &DataType::Float64)
    {
        return None;
    }
    let kind = std::iter::once(aggregate.name())
        .chain(aggregate.aliases().iter().map(String::as_str))
        .find_map(|name| Moving::named(name, fields.len()))?;
    aggregate
        .return_field(fields)
        .ok()
        .filter(|field| field.data_type() == &DataType::Float64)
        .map(|_| kind)
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) struct MovingFrameWindow {
    aggregate: Arc<AggregateUDF>,
    kind: Moving,
    signature: Signature,
    filtered: bool,
    ansi: bool,
}

impl MovingFrameWindow {
    pub(super) fn new(
        aggregate: Arc<AggregateUDF>,
        kind: Moving,
        filtered: bool,
        ansi: bool,
    ) -> Self {
        Self {
            aggregate,
            kind,
            signature: Signature::variadic_any(Volatility::Immutable),
            filtered,
            ansi,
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

impl WindowUDFImpl for MovingFrameWindow {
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
        let reversed = args.is_reversed();
        Ok(match self.kind.family() {
            Family::Sum => Box::new(MovingEvaluator::<SumState>::new(self, reversed)),
            Family::Moments => Box::new(MovingEvaluator::<MomentState>::new(self, reversed)),
            Family::Pairs => Box::new(MovingEvaluator::<PairState>::new(self, reversed)),
        })
    }

    fn reverse_expr(&self) -> ReversedUDWF {
        ReversedUDWF::Reversed(Arc::new(WindowUDF::new_from_impl(self.clone())))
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

pub(super) trait Stacked: Copy + Debug + Send + Sync + 'static {
    const ZERO: Self;

    fn single(columns: &Columns<'_>, row: usize) -> Self;

    fn merge(self, later: Self) -> Self;

    fn append(self, columns: &Columns<'_>, row: usize) -> Self;

    fn flagged(&self) -> bool;

    fn ill(&self, kind: Moving) -> bool;

    fn answer(&self, kind: Moving, ansi: bool) -> DataFusionResult<Option<f64>>;
}

fn beyond(value: f64, huge: f64) -> bool {
    !value.is_finite() || value.abs() > huge
}

fn err_m2(n: f64, mean: f64, m2: f64) -> f64 {
    4.0 * UNIT_ROUNDOFF * n.sqrt() * (n * mean * mean / m2).sqrt() + 2.0 * UNIT_ROUNDOFF * n
}

#[derive(Debug, Clone, Copy)]
pub(super) struct SumState {
    n: f64,
    sum: f64,
    magnitude: f64,
    flagged: usize,
}

impl Stacked for SumState {
    const ZERO: Self = Self {
        n: 0.0,
        sum: 0.0,
        magnitude: 0.0,
        flagged: 0,
    };

    #[inline]
    fn single(columns: &Columns<'_>, row: usize) -> Self {
        let value = columns.picked(row);
        Self {
            n: 1.0,
            sum: 0.0 + value,
            magnitude: 0.0 + value.abs(),
            flagged: usize::from(beyond(value, SUM_HUGE)),
        }
    }

    #[inline]
    fn merge(self, later: Self) -> Self {
        if self.n == 0.0 {
            return later;
        }
        if later.n == 0.0 {
            return self;
        }
        Self {
            n: self.n + later.n,
            sum: self.sum + later.sum,
            magnitude: self.magnitude + later.magnitude,
            flagged: self.flagged + later.flagged,
        }
    }

    #[inline]
    fn append(self, columns: &Columns<'_>, row: usize) -> Self {
        if self.n == 0.0 {
            return Self::single(columns, row);
        }
        let value = columns.picked(row);
        Self {
            n: self.n + 1.0,
            sum: self.sum + value,
            magnitude: self.magnitude + value.abs(),
            flagged: self.flagged + usize::from(beyond(value, SUM_HUGE)),
        }
    }

    fn flagged(&self) -> bool {
        self.flagged > 0
    }

    fn ill(&self, kind: Moving) -> bool {
        if self.sum == 0.0 {
            return self.magnitude != 0.0;
        }
        4.0 * UNIT_ROUNDOFF * self.n.sqrt() * self.magnitude > kind.bar() * self.sum.abs()
    }

    fn answer(&self, kind: Moving, _ansi: bool) -> DataFusionResult<Option<f64>> {
        Ok(answer_sum(kind, self.n, self.sum))
    }
}

#[derive(Debug, Clone, Copy)]
pub(super) struct MomentState {
    n: f64,
    mean: f64,
    m2: f64,
    flagged: usize,
}

impl Stacked for MomentState {
    const ZERO: Self = Self {
        n: 0.0,
        mean: 0.0,
        m2: 0.0,
        flagged: 0,
    };

    #[inline]
    fn single(columns: &Columns<'_>, row: usize) -> Self {
        let value = columns.picked(row);
        Self {
            n: 1.0,
            mean: value,
            m2: 0.0,
            flagged: usize::from(beyond(value, HUGE)),
        }
    }

    #[inline]
    fn merge(self, later: Self) -> Self {
        if self.n == 0.0 {
            return later;
        }
        if later.n == 0.0 {
            return self;
        }
        let n = self.n + later.n;
        let delta = later.mean - self.mean;
        Self {
            n,
            mean: self.mean + delta * later.n / n,
            m2: self.m2 + later.m2 + delta * delta * self.n * later.n / n,
            flagged: self.flagged + later.flagged,
        }
    }

    #[inline]
    fn append(self, columns: &Columns<'_>, row: usize) -> Self {
        if self.n == 0.0 {
            return Self::single(columns, row);
        }
        let value = columns.picked(row);
        let n = self.n + 1.0;
        let delta = value - self.mean;
        let mean = self.mean + delta / n;
        Self {
            n,
            mean,
            m2: self.m2 + delta * (value - mean),
            flagged: self.flagged + usize::from(beyond(value, HUGE)),
        }
    }

    fn flagged(&self) -> bool {
        self.flagged > 0
    }

    fn ill(&self, kind: Moving) -> bool {
        self.m2 != 0.0 && err_m2(self.n, self.mean, self.m2) > kind.bar()
    }

    fn answer(&self, kind: Moving, _ansi: bool) -> DataFusionResult<Option<f64>> {
        Ok(answer_moments(kind, self.n, self.m2))
    }
}

#[derive(Debug, Clone, Copy)]
pub(super) struct PairState {
    n: f64,
    mean_x: f64,
    mean_y: f64,
    m2_x: f64,
    m2_y: f64,
    c: f64,
    flagged: usize,
}

impl PairState {
    fn spread_error(&self) -> Option<f64> {
        if self.c == 0.0 {
            return (self.m2_x == 0.0 || self.m2_y == 0.0).then_some(0.0);
        }
        let root = self.n.sqrt();
        let lean = self.mean_x.abs() * (self.n * self.m2_y).sqrt()
            + self.mean_y.abs() * (self.n * self.m2_x).sqrt();
        Some(
            4.0 * UNIT_ROUNDOFF * root * lean / self.c.abs()
                + 2.0 * UNIT_ROUNDOFF * self.n * (self.m2_x * self.m2_y).sqrt() / self.c.abs(),
        )
    }
}

impl Stacked for PairState {
    const ZERO: Self = Self {
        n: 0.0,
        mean_x: 0.0,
        mean_y: 0.0,
        m2_x: 0.0,
        m2_y: 0.0,
        c: 0.0,
        flagged: 0,
    };

    #[inline]
    fn single(columns: &Columns<'_>, row: usize) -> Self {
        let (y, x) = (columns.first(row), columns.second(row));
        Self {
            n: 1.0,
            mean_x: x,
            mean_y: y,
            m2_x: 0.0,
            m2_y: 0.0,
            c: 0.0,
            flagged: usize::from(beyond(x, HUGE) || beyond(y, HUGE)),
        }
    }

    #[inline]
    fn merge(self, later: Self) -> Self {
        if self.n == 0.0 {
            return later;
        }
        if later.n == 0.0 {
            return self;
        }
        let n = self.n + later.n;
        let dx = later.mean_x - self.mean_x;
        let dy = later.mean_y - self.mean_y;
        let weight = self.n * later.n / n;
        Self {
            n,
            mean_x: self.mean_x + dx * later.n / n,
            mean_y: self.mean_y + dy * later.n / n,
            m2_x: self.m2_x + later.m2_x + dx * dx * weight,
            m2_y: self.m2_y + later.m2_y + dy * dy * weight,
            c: self.c + later.c + dx * dy * weight,
            flagged: self.flagged + later.flagged,
        }
    }

    #[inline]
    fn append(self, columns: &Columns<'_>, row: usize) -> Self {
        if self.n == 0.0 {
            return Self::single(columns, row);
        }
        let (y, x) = (columns.first(row), columns.second(row));
        let n = self.n + 1.0;
        let dx = x - self.mean_x;
        let dy = y - self.mean_y;
        let mean_x = self.mean_x + dx / n;
        let mean_y = self.mean_y + dy / n;
        Self {
            n,
            mean_x,
            mean_y,
            m2_x: self.m2_x + dx * (x - mean_x),
            m2_y: self.m2_y + dy * (y - mean_y),
            c: self.c + dx * (y - mean_y),
            flagged: self.flagged + usize::from(beyond(x, HUGE) || beyond(y, HUGE)),
        }
    }

    fn flagged(&self) -> bool {
        self.flagged > 0
    }

    fn ill(&self, kind: Moving) -> bool {
        if self.n == 0.0 {
            return false;
        }
        let bar = kind.bar();
        let ex = if self.m2_x == 0.0 {
            0.0
        } else {
            err_m2(self.n, self.mean_x, self.m2_x)
        };
        let ey = if self.m2_y == 0.0 {
            0.0
        } else {
            err_m2(self.n, self.mean_y, self.m2_y)
        };
        let Some(ec) = self.spread_error() else {
            return true;
        };
        let spread = self.m2_x != 0.0 && self.m2_y != 0.0;
        match kind {
            Moving::RegrSxy => ec > bar,
            Moving::RegrSlope => self.m2_x != 0.0 && ec + ex > bar,
            Moving::RegrIntercept => {
                if self.m2_x == 0.0 {
                    return false;
                }
                let slope = self.c / self.m2_x;
                let intercept = self.mean_y - slope * self.mean_x;
                if intercept == 0.0 {
                    return true;
                }
                let lean = (self.mean_y.abs() + (slope * self.mean_x).abs()) / intercept.abs();
                lean * (ec + ex + 4.0 * UNIT_ROUNDOFF * self.n.sqrt()) > bar
            }
            Moving::RegrR2 => spread && 2.0 * ec + ex + ey > bar,
            Moving::Corr => spread && ec + 0.5 * (ex + ey) > bar,
            _ => false,
        }
    }

    fn answer(&self, kind: Moving, ansi: bool) -> DataFusionResult<Option<f64>> {
        answer_pairs(
            kind,
            &PairAnswer {
                n: self.n,
                c: self.c,
                m2_first: self.m2_y,
                m2_second: self.m2_x,
                mean_first: self.mean_y,
                mean_second: self.mean_x,
            },
            ansi,
        )
    }
}

#[derive(Debug)]
pub(super) struct Stacks<S: Stacked> {
    front: Vec<S>,
    base: usize,
    boundary: usize,
    start: usize,
    end: usize,
    back: S,
    live: bool,
}

impl<S: Stacked> Default for Stacks<S> {
    fn default() -> Self {
        Self {
            front: Vec::new(),
            base: 0,
            boundary: 0,
            start: 0,
            end: 0,
            back: S::ZERO,
            live: false,
        }
    }
}

impl<S: Stacked> Stacks<S> {
    pub(super) fn forget(&mut self) {
        self.live = false;
    }

    fn reset(&mut self, start: usize) {
        self.front.clear();
        self.base = start;
        self.boundary = start;
        self.start = start;
        self.end = start;
        self.back = S::ZERO;
        self.live = true;
    }

    pub(super) fn total(&mut self, columns: &Columns<'_>, range: &Range<usize>) -> S {
        if !self.live || range.start < self.start || range.start > self.end || range.end < self.end
        {
            self.reset(range.start);
        }
        while self.end < range.end {
            if columns.valued(self.end) {
                self.back = self.back.append(columns, self.end);
            }
            self.end += 1;
        }
        self.start = range.start;
        if self.start >= self.boundary {
            self.refill_front(columns);
        }
        if self.start < self.boundary {
            self.front[self.start - self.base].merge(self.back)
        } else {
            self.back
        }
    }

    fn refill_front(&mut self, columns: &Columns<'_>) {
        self.front.clear();
        self.front.resize(self.end - self.start, S::ZERO);
        let mut gathered = S::ZERO;
        for row in (self.start..self.end).rev() {
            if columns.valued(row) {
                gathered = S::single(columns, row).merge(gathered);
            }
            self.front[row - self.start] = gathered;
        }
        self.base = self.start;
        self.boundary = self.end;
        self.back = S::ZERO;
    }
}

#[derive(Debug)]
struct MovingEvaluator<S: Stacked> {
    kind: Moving,
    filtered: bool,
    ansi: bool,
    reversed: bool,
    held: Vec<Weak<dyn Array>>,
    stacks: Stacks<S>,
}

impl<S: Stacked> MovingEvaluator<S> {
    fn new(window: &MovingFrameWindow, reversed: bool) -> Self {
        Self {
            kind: window.kind,
            filtered: window.filtered,
            ansi: window.ansi,
            reversed,
            held: Vec::new(),
            stacks: Stacks::default(),
        }
    }

    fn follow(&mut self, values: &[ArrayRef]) {
        let inputs = &values[..values
            .len()
            .min(self.kind.arguments() + usize::from(self.filtered))];
        if !same_columns(&self.held, inputs) {
            self.held = inputs.iter().map(Arc::downgrade).collect();
            self.stacks.forget();
        }
    }

    fn answer(
        &mut self,
        values: &[ArrayRef],
        range: &Range<usize>,
    ) -> DataFusionResult<Option<f64>> {
        if range.end <= range.start {
            self.stacks.forget();
            return Ok(None);
        }
        let columns = Columns::new(self.kind, values, self.filtered)?;
        if self.kind.keeps_spark_digits() && range.end - range.start <= SPARK_DIGITS_WIDTH {
            return spark_answer(self.kind, &columns, range, self.reversed, self.ansi);
        }
        self.follow(values);
        let total = self.stacks.total(&columns, range);
        if total.flagged() || total.ill(self.kind) {
            return spark_answer(self.kind, &columns, range, self.reversed, self.ansi);
        }
        total.answer(self.kind, self.ansi)
    }
}

impl<S: Stacked> PartitionEvaluator for MovingEvaluator<S> {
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
        Ok(ScalarValue::Float64(self.answer(values, range)?))
    }
}

#[cfg(test)]
#[path = "window_rescan_moving_tests.rs"]
mod tests;
