use std::ops::Range;

use datafusion::arrow::array::{Array, ArrayRef, BooleanArray, Float64Array};
use datafusion::arrow::datatypes::{DataType, FieldRef};
use datafusion::common::{DataFusionError, Result as DataFusionResult};
use datafusion::logical_expr::{AggregateUDF, WindowFrame, WindowFrameBound, WindowFrameUnits};

pub(super) const SUM_HUGE: f64 = 1e300;
pub(super) const HUGE: f64 = 1e150;
pub(super) const SPARK_DIGITS_WIDTH: usize = 60;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(super) enum Moving {
    Sum,
    Avg,
    VarPop,
    VarSamp,
    StddevPop,
    StddevSamp,
    RegrSxx,
    RegrSyy,
    RegrAvgx,
    RegrAvgy,
    RegrSxy,
    RegrSlope,
    RegrIntercept,
    RegrR2,
    Corr,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Family {
    Sum,
    Moments,
    Pairs,
}

impl Moving {
    pub(super) fn named(name: &str, arguments: usize) -> Option<Self> {
        let kind = match name {
            "sum" | "try_sum" => Self::Sum,
            "avg" | "mean" | "try_avg" => Self::Avg,
            "var_pop" | "var_population" => Self::VarPop,
            "var" | "var_samp" | "var_sample" => Self::VarSamp,
            "stddev_pop" => Self::StddevPop,
            "stddev" | "stddev_samp" => Self::StddevSamp,
            "regr_sxx" => Self::RegrSxx,
            "regr_syy" => Self::RegrSyy,
            "regr_avgx" => Self::RegrAvgx,
            "regr_avgy" => Self::RegrAvgy,
            "regr_sxy" => Self::RegrSxy,
            "regr_slope" => Self::RegrSlope,
            "regr_intercept" => Self::RegrIntercept,
            "regr_r2" => Self::RegrR2,
            "corr" => Self::Corr,
            _ => return None,
        };
        (kind.arguments() == arguments).then_some(kind)
    }

    pub(super) fn tried(name: &str) -> bool {
        matches!(name, "try_sum" | "try_avg")
    }

    pub(super) fn arguments(self) -> usize {
        match self {
            Self::Sum
            | Self::Avg
            | Self::VarPop
            | Self::VarSamp
            | Self::StddevPop
            | Self::StddevSamp => 1,
            _ => 2,
        }
    }

    pub(super) fn family(self) -> Family {
        match self {
            Self::Sum | Self::Avg | Self::RegrAvgx | Self::RegrAvgy => Family::Sum,
            Self::VarPop
            | Self::VarSamp
            | Self::StddevPop
            | Self::StddevSamp
            | Self::RegrSxx
            | Self::RegrSyy => Family::Moments,
            Self::RegrSxy | Self::RegrSlope | Self::RegrIntercept | Self::RegrR2 | Self::Corr => {
                Family::Pairs
            }
        }
    }

    pub(super) fn keeps_spark_digits(self) -> bool {
        matches!(self, Self::Sum | Self::Avg)
    }

    pub(super) fn keeps_near_spark_digits(self) -> bool {
        matches!(self, Self::Corr | Self::RegrR2)
    }

    fn reads_second(self) -> bool {
        matches!(self, Self::RegrAvgx | Self::RegrSxx)
    }
}

#[derive(Debug, Clone, Copy)]
pub(super) struct Columns<'a> {
    first: &'a Float64Array,
    second: Option<&'a Float64Array>,
    filter: Option<&'a BooleanArray>,
    picks_second: bool,
}

impl<'a> Columns<'a> {
    pub(super) fn new(
        kind: Moving,
        values: &'a [ArrayRef],
        filtered: bool,
    ) -> DataFusionResult<Self> {
        let arguments = kind.arguments();
        let first = double(values.first())?;
        let second = if arguments == 2 {
            Some(double(values.get(1))?)
        } else {
            None
        };
        let filter = if filtered {
            Some(
                values
                    .get(arguments)
                    .and_then(|column| column.as_any().downcast_ref::<BooleanArray>())
                    .ok_or_else(|| {
                        DataFusionError::Internal(
                            "a moving window FILTER predicate must evaluate to BOOLEAN".to_string(),
                        )
                    })?,
            )
        } else {
            None
        };
        Ok(Self {
            first,
            second,
            filter,
            picks_second: kind.reads_second(),
        })
    }

    #[inline]
    pub(super) fn valued(&self, row: usize) -> bool {
        self.first.is_valid(row)
            && self.second.is_none_or(|column| column.is_valid(row))
            && self
                .filter
                .is_none_or(|mask| mask.is_valid(row) && mask.value(row))
    }

    pub(super) fn len(&self) -> usize {
        self.first.len()
    }

    #[inline]
    pub(super) fn print(&self, row: usize) -> u64 {
        let mut print = self.first.value(row).to_bits() ^ u64::from(self.first.is_valid(row));
        if let Some(second) = self.second {
            print = print.rotate_left(29)
                ^ second.value(row).to_bits()
                ^ (u64::from(second.is_valid(row)) << 1);
        }
        if let Some(mask) = self.filter {
            print ^= u64::from(mask.is_valid(row) && mask.value(row)) << 2;
        }
        print
    }

    #[inline]
    pub(super) fn first(&self, row: usize) -> f64 {
        self.first.value(row)
    }

    #[inline]
    pub(super) fn second(&self, row: usize) -> f64 {
        self.second.map_or(0.0, |column| column.value(row))
    }

    #[inline]
    pub(super) fn picked(&self, row: usize) -> f64 {
        if self.picks_second {
            self.second(row)
        } else {
            self.first(row)
        }
    }
}

fn double(column: Option<&ArrayRef>) -> DataFusionResult<&Float64Array> {
    column
        .and_then(|column| column.as_any().downcast_ref::<Float64Array>())
        .ok_or_else(|| {
            DataFusionError::Internal(
                "the moving frame evaluator takes DOUBLE arguments only".to_string(),
            )
        })
}

#[derive(Debug, Clone, Copy, Default)]
struct PairAnswer {
    n: f64,
    c: f64,
    m2_first: f64,
    m2_second: f64,
    mean_first: f64,
    mean_second: f64,
}

fn answer_sum(kind: Moving, n: f64, sum: f64) -> Option<f64> {
    if n == 0.0 {
        return None;
    }
    Some(match kind {
        Moving::Sum => sum,
        _ => sum / n,
    })
}

fn answer_moments(kind: Moving, n: f64, m2: f64) -> Option<f64> {
    if n == 0.0 {
        return None;
    }
    match kind {
        Moving::VarPop => Some(m2 / n),
        Moving::StddevPop => Some((m2 / n).sqrt()),
        Moving::VarSamp => (n >= 2.0).then(|| m2 / (n - 1.0)),
        Moving::StddevSamp => (n >= 2.0).then(|| (m2 / (n - 1.0)).sqrt()),
        _ => Some(m2),
    }
}

fn answer_pairs(kind: Moving, pair: &PairAnswer, ansi: bool) -> DataFusionResult<Option<f64>> {
    match kind {
        Moving::RegrSxy => Ok((pair.n != 0.0).then_some(pair.c)),
        Moving::RegrSlope => Ok((pair.m2_second != 0.0).then(|| pair.c / pair.m2_second)),
        Moving::RegrIntercept => Ok((pair.m2_second != 0.0)
            .then(|| pair.mean_first - pair.c / pair.m2_second * pair.mean_second)),
        Moving::RegrR2 => {
            if pair.m2_second == 0.0 {
                return Ok(None);
            }
            if pair.m2_first == 0.0 {
                return Ok(Some(1.0));
            }
            Ok(
                divide(pair.c, (pair.m2_first * pair.m2_second).sqrt(), ansi)?
                    .map(|correlation| correlation * correlation),
            )
        }
        Moving::Corr => {
            if pair.n < 2.0 {
                return Ok(None);
            }
            divide(pair.c, (pair.m2_first * pair.m2_second).sqrt(), ansi)
        }
        _ => Ok(None),
    }
}

pub(super) fn divide_by_zero(ansi: bool) -> DataFusionResult<Option<f64>> {
    if ansi {
        return Err(DataFusionError::Execution(
            "[DIVIDE_BY_ZERO] Division by zero. Use try_divide to tolerate divisor being 0 \
             and return NULL instead. If necessary set \"spark.sql.ansi.enabled\" to \"false\" \
             to bypass this error. (ArithmeticException)"
                .to_string(),
        ));
    }
    Ok(None)
}

fn divide(numerator: f64, divisor: f64, ansi: bool) -> DataFusionResult<Option<f64>> {
    if divisor == 0.0 {
        return divide_by_zero(ansi);
    }
    Ok(Some(numerator / divisor))
}

#[derive(Debug, Clone, Copy, Default)]
struct Welford {
    n: f64,
    avg: f64,
    m2: f64,
}

impl Welford {
    #[inline]
    fn update(&mut self, value: f64) {
        let grown = self.n + 1.0;
        let delta = value - self.avg;
        let step = delta / grown;
        self.avg += step;
        self.m2 += delta * (delta - step);
        self.n = grown;
    }
}

#[derive(Debug, Clone, Copy, Default)]
struct Pearson {
    n: f64,
    x_avg: f64,
    y_avg: f64,
    ck: f64,
    x_mk: f64,
    y_mk: f64,
}

impl Pearson {
    #[inline]
    fn update(&mut self, x: f64, y: f64) {
        let grown = self.n + 1.0;
        let dx = x - self.x_avg;
        let dy = y - self.y_avg;
        self.x_avg += dx / grown;
        self.y_avg += dy / grown;
        self.ck += dx * (y - self.y_avg);
        self.x_mk += dx * (x - self.x_avg);
        self.y_mk += dy * (y - self.y_avg);
        self.n = grown;
    }
}

#[derive(Debug, Clone, Copy, Default)]
struct Covariance {
    n: f64,
    left_avg: f64,
    right_avg: f64,
    ck: f64,
}

impl Covariance {
    #[inline]
    fn update(&mut self, left: f64, right: f64) {
        let grown = self.n + 1.0;
        let dx = left - self.left_avg;
        let dy = right - self.right_avg;
        self.left_avg += dx / grown;
        self.right_avg += dy / grown;
        self.ck += dx * (right - self.right_avg);
        self.n = grown;
    }
}

fn each_valued(
    columns: &Columns<'_>,
    range: &Range<usize>,
    reversed: bool,
    mut visit: impl FnMut(usize),
) {
    if reversed {
        for row in range.clone().rev() {
            if columns.valued(row) {
                visit(row);
            }
        }
    } else {
        for row in range.clone() {
            if columns.valued(row) {
                visit(row);
            }
        }
    }
}

pub(super) fn spark_answer(
    kind: Moving,
    columns: &Columns<'_>,
    range: &Range<usize>,
    reversed: bool,
    ansi: bool,
) -> DataFusionResult<Option<f64>> {
    match kind.family() {
        Family::Sum => {
            let (mut n, mut sum) = (0.0, 0.0);
            each_valued(columns, range, reversed, |row| {
                sum += columns.picked(row);
                n += 1.0;
            });
            Ok(answer_sum(kind, n, sum))
        }
        Family::Moments => {
            let mut moments = Welford::default();
            each_valued(columns, range, reversed, |row| {
                moments.update(columns.picked(row));
            });
            Ok(answer_moments(kind, moments.n, moments.m2))
        }
        Family::Pairs => answer_pairs(kind, &spark_pairs(kind, columns, range, reversed), ansi),
    }
}

fn spark_pairs(
    kind: Moving,
    columns: &Columns<'_>,
    range: &Range<usize>,
    reversed: bool,
) -> PairAnswer {
    match kind {
        Moving::Corr | Moving::RegrR2 => {
            let mut pearson = Pearson::default();
            each_valued(columns, range, reversed, |row| {
                pearson.update(columns.first(row), columns.second(row));
            });
            PairAnswer {
                n: pearson.n,
                c: pearson.ck,
                m2_first: pearson.x_mk,
                m2_second: pearson.y_mk,
                mean_first: pearson.x_avg,
                mean_second: pearson.y_avg,
            }
        }
        Moving::RegrSxy => {
            let mut covariance = Covariance::default();
            each_valued(columns, range, reversed, |row| {
                covariance.update(columns.first(row), columns.second(row));
            });
            PairAnswer {
                n: covariance.n,
                c: covariance.ck,
                mean_first: covariance.left_avg,
                mean_second: covariance.right_avg,
                ..PairAnswer::default()
            }
        }
        _ => {
            let mut covariance = Covariance::default();
            let mut spread = Welford::default();
            each_valued(columns, range, reversed, |row| {
                let (y, x) = (columns.first(row), columns.second(row));
                covariance.update(x, y);
                spread.update(x);
            });
            PairAnswer {
                n: covariance.n,
                c: covariance.ck,
                m2_second: spread.m2,
                mean_first: covariance.right_avg,
                mean_second: covariance.left_avg,
                ..PairAnswer::default()
            }
        }
    }
}

pub(super) fn lists_rows_between_offsets(
    aggregate: &AggregateUDF,
    fields: &[FieldRef],
    frame: &WindowFrame,
) -> bool {
    frame.units == WindowFrameUnits::Rows
        && offset_bound(&frame.start_bound)
        && offset_bound(&frame.end_bound)
        && aggregate
            .return_field(fields)
            .is_ok_and(|field| matches!(field.data_type(), DataType::List(_)))
}

fn offset_bound(bound: &WindowFrameBound) -> bool {
    match bound {
        WindowFrameBound::CurrentRow => true,
        WindowFrameBound::Preceding(offset) | WindowFrameBound::Following(offset) => {
            !offset.is_null()
        }
    }
}
