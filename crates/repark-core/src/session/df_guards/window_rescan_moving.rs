use std::cmp::Ordering;
use std::ops::Range;
use std::sync::{Arc, Weak};

use datafusion::arrow::array::{Array, ArrayRef, make_comparator};
use datafusion::arrow::buffer::BooleanBuffer;
use datafusion::arrow::compute::SortOptions;
use datafusion::arrow::compute::kernels::cmp::not_distinct;
use datafusion::arrow::datatypes::{DataType, FieldRef};
use datafusion::common::{Result as DataFusionResult, ScalarValue};
use datafusion::logical_expr::function::{PartitionEvaluatorArgs, WindowUDFFieldArgs};
use datafusion::logical_expr::{
    AggregateUDF, PartitionEvaluator, ReversedUDWF, Signature, Volatility, WindowFrame,
    WindowFrameBound, WindowFrameUnits, WindowUDF, WindowUDFImpl,
};

use super::spark::{Columns, Family, Moving, SPARK_DIGITS_WIDTH, spark_answer};
use super::states::{Frame, MomentState, PairState, Running, SumState};
use super::{Door, same_columns};

const NEAR_SPARK_ULPS: u64 = 16;

fn ulps_apart(first: f64, second: f64) -> Option<u64> {
    if !first.is_finite() || !second.is_finite() {
        return None;
    }
    let key = |value: f64| {
        let bits = value.to_bits();
        if bits >> 63 == 0 {
            bits | (1 << 63)
        } else {
            !bits
        }
    };
    Some(key(first).abs_diff(key(second)))
}

pub(super) fn moving_kind(
    aggregate: &AggregateUDF,
    fields: &[FieldRef],
    distinct: bool,
    float_sources: bool,
) -> Option<Moving> {
    let names =
        || std::iter::once(aggregate.name()).chain(aggregate.aliases().iter().map(String::as_str));
    if distinct
        || fields
            .iter()
            .any(|field| field.data_type() != &DataType::Float64)
        || (!float_sources && names().any(Moving::tried))
    {
        return None;
    }
    let kind = names().find_map(|name| Moving::named(name, fields.len()))?;
    aggregate
        .return_field(fields)
        .ok()
        .filter(|field| field.data_type() == &DataType::Float64)
        .map(|_| kind)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Lead {
    Behind(usize),
    Here,
    Ahead(usize),
    First,
}

impl Lead {
    #[inline]
    fn at(self, row: usize) -> usize {
        match self {
            Self::Behind(rows) => row.saturating_sub(rows),
            Self::Here => row,
            Self::Ahead(rows) => row.saturating_add(rows),
            Self::First => 0,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Peer {
    Start,
    End,
}

impl Peer {
    fn pruned(self, row: usize, range: &Range<usize>, keys: &[ArrayRef]) -> Option<usize> {
        let rows = keys.first()?.len();
        let at = match self {
            Self::Start => range.start,
            Self::End => range.end.checked_sub(1)?,
        };
        if at >= rows {
            return None;
        }
        let alone = match self {
            Self::Start => at + 1 >= rows || differ(keys, at, at + 1)?,
            Self::End => at == 0 || differ(keys, at - 1, at)?,
        };
        if alone { row.checked_sub(at) } else { None }
    }
}

fn exactly_ordered(data_type: &DataType) -> bool {
    data_type.is_integer()
        || matches!(
            data_type,
            DataType::Boolean
                | DataType::Date32
                | DataType::Date64
                | DataType::Time32(_)
                | DataType::Time64(_)
                | DataType::Timestamp(_, _)
                | DataType::Decimal32(_, _)
                | DataType::Decimal64(_, _)
                | DataType::Decimal128(_, _)
                | DataType::Decimal256(_, _)
                | DataType::Utf8
                | DataType::LargeUtf8
                | DataType::Utf8View
        )
}

fn differ(keys: &[ArrayRef], left: usize, right: usize) -> Option<bool> {
    for key in keys {
        if !exactly_ordered(key.data_type()) {
            return None;
        }
        let compare = make_comparator(key.as_ref(), key.as_ref(), SortOptions::default()).ok()?;
        if compare(left, right) != Ordering::Equal {
            return Some(true);
        }
    }
    Some(false)
}

fn peers(frame: &WindowFrame) -> (Option<Peer>, Option<Peer>) {
    if frame.units == WindowFrameUnits::Rows {
        return (None, None);
    }
    let start = matches!(frame.start_bound, WindowFrameBound::CurrentRow);
    let end = matches!(frame.end_bound, WindowFrameBound::CurrentRow);
    let pick = |near: bool, far: bool| {
        if near {
            Some(Peer::End)
        } else if far {
            Some(Peer::Start)
        } else {
            None
        }
    };
    (pick(end, start), pick(start, end))
}

fn offset(value: &ScalarValue) -> Option<usize> {
    match value.cast_to(&DataType::UInt64).ok()? {
        ScalarValue::UInt64(Some(rows)) => usize::try_from(rows).ok(),
        _ => None,
    }
}

fn behind(value: &ScalarValue) -> Option<Lead> {
    if value.is_null() {
        Some(Lead::First)
    } else {
        offset(value).map(Lead::Behind)
    }
}

fn ahead(value: &ScalarValue) -> Option<Lead> {
    if value.is_null() {
        None
    } else {
        offset(value).map(Lead::Ahead)
    }
}

#[derive(Debug, Default)]
struct Ties {
    words: Vec<u64>,
    ranks: Vec<u32>,
    pairs: usize,
}

impl Ties {
    fn of(keys: &[ArrayRef]) -> Self {
        let rows = keys.first().map_or(0, Array::len);
        if rows < 2 {
            return Self::default();
        }
        let mut peers: Option<BooleanBuffer> = None;
        for key in keys {
            let Ok(same) = not_distinct(&key.slice(1, rows - 1), &key.slice(0, rows - 1)) else {
                return Self::default();
            };
            let same = same.values().clone();
            peers = Some(match peers {
                Some(prior) => &prior & &same,
                None => same,
            });
        }
        let Some(peers) = peers else {
            return Self::default();
        };
        let chunks = peers.bit_chunks();
        let mut words: Vec<u64> = chunks.iter().collect();
        if chunks.remainder_len() > 0 {
            words.push(chunks.remainder_bits());
        }
        let mut ranks = Vec::with_capacity(words.len() + 1);
        let mut count = 0u32;
        ranks.push(count);
        for word in &words {
            count += word.count_ones();
            ranks.push(count);
        }
        Self {
            words,
            ranks,
            pairs: rows - 1,
        }
    }

    fn rank(&self, pair: usize) -> u32 {
        let (word, bit) = (pair / 64, pair % 64);
        let below = if bit == 0 {
            0
        } else {
            (self.words[word] & ((1u64 << bit) - 1)).count_ones()
        };
        self.ranks[word] + below
    }

    fn tied(&self, range: &Range<usize>) -> bool {
        let last = range.end - 1;
        last <= self.pairs && range.start <= last && self.rank(last) > self.rank(range.start)
    }
}

fn leads(frame: &WindowFrame) -> (Option<Lead>, Option<Lead>) {
    if frame.units != WindowFrameUnits::Rows {
        return (None, None);
    }
    let forward = match &frame.start_bound {
        WindowFrameBound::Preceding(value) => behind(value),
        WindowFrameBound::CurrentRow => Some(Lead::Here),
        WindowFrameBound::Following(value) => ahead(value),
    };
    let backward = match &frame.end_bound {
        WindowFrameBound::Preceding(value) => ahead(value),
        WindowFrameBound::CurrentRow => Some(Lead::Here),
        WindowFrameBound::Following(value) => behind(value),
    };
    (forward, backward)
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) struct MovingFrameWindow {
    aggregate: Arc<AggregateUDF>,
    kind: Moving,
    signature: Signature,
    filtered: bool,
    ansi: bool,
    near_spark: Option<u64>,
    forward: Option<Lead>,
    backward: Option<Lead>,
    peer_forward: Option<Peer>,
    peer_backward: Option<Peer>,
}

impl MovingFrameWindow {
    pub(super) fn new(
        aggregate: Arc<AggregateUDF>,
        kind: Moving,
        filtered: bool,
        door: Door,
        frame: &WindowFrame,
    ) -> Self {
        let (forward, backward) = leads(frame);
        let (peer_forward, peer_backward) = peers(frame);
        Self {
            aggregate,
            kind,
            signature: Signature::variadic_any(Volatility::Immutable),
            filtered,
            ansi: door.ansi(),
            near_spark: (matches!(door, Door::Spark { .. }) && kind.keeps_near_spark_digits())
                .then_some(NEAR_SPARK_ULPS),
            forward,
            backward,
            peer_forward,
            peer_backward,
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

#[derive(Debug)]
struct MovingEvaluator<S: Running> {
    kind: Moving,
    filtered: bool,
    ansi: bool,
    reversed: bool,
    near_spark: Option<u64>,
    lead: Option<Lead>,
    peer: Option<Peer>,
    attempts: u8,
    calls: usize,
    held: Vec<Weak<dyn Array>>,
    pruned: Option<usize>,
    frame: Range<usize>,
    prints: [u64; 2],
    keyed: Vec<Weak<dyn Array>>,
    ties: Ties,
    state: S,
    #[cfg(test)]
    rebuilds: usize,
}

impl<S: Running> MovingEvaluator<S> {
    fn new(window: &MovingFrameWindow, reversed: bool) -> Self {
        Self {
            kind: window.kind,
            filtered: window.filtered,
            ansi: window.ansi,
            reversed,
            near_spark: window.near_spark,
            lead: if reversed {
                window.backward
            } else {
                window.forward
            },
            peer: if reversed {
                window.peer_backward
            } else {
                window.peer_forward
            },
            attempts: 0,
            calls: 0,
            held: Vec::new(),
            pruned: None,
            frame: 0..0,
            prints: [0; 2],
            keyed: Vec::new(),
            ties: Ties::default(),
            state: S::new(window.kind),
            #[cfg(test)]
            rebuilds: 0,
        }
    }

    fn answer(
        &mut self,
        values: &[ArrayRef],
        range: &Range<usize>,
    ) -> DataFusionResult<Option<f64>> {
        let row = self.calls;
        self.calls += 1;
        if range.end <= range.start {
            return Ok(None);
        }
        let columns = Columns::new(self.kind, values, self.filtered)?;
        if self.kind.keeps_spark_digits()
            && range.end - range.start <= SPARK_DIGITS_WIDTH
            && !self.tied(values, range)
        {
            return spark_answer(self.kind, &columns, range, self.reversed, self.ansi);
        }
        self.follow(&columns, values, row, range);
        if self.state.flagged() {
            return spark_answer(self.kind, &columns, range, self.reversed, self.ansi);
        }
        let tied = self.kind == Moving::RegrSxy && self.tied(values, range);
        let exact = self.state.answer(
            self.kind,
            self.ansi,
            &Frame {
                columns: &columns,
                range,
                reversed: self.reversed,
                tied,
            },
        )?;
        if let Some(bound) = self.near_spark
            && range.end - range.start <= SPARK_DIGITS_WIDTH
            && let Some(exact_value) = exact
            && !self.tied(values, range)
            && let Ok(Some(spark)) = spark_answer(self.kind, &columns, range, self.reversed, false)
            && ulps_apart(spark, exact_value).is_some_and(|apart| apart <= bound)
        {
            return Ok(Some(spark));
        }
        Ok(exact)
    }

    fn tied(&mut self, values: &[ArrayRef], range: &Range<usize>) -> bool {
        let keys = &values[values
            .len()
            .min(self.kind.arguments() + usize::from(self.filtered))..];
        if keys.is_empty() || range.end - range.start < 2 {
            return false;
        }
        if !same_columns(&self.keyed, keys) {
            self.keyed = keys.iter().map(Arc::downgrade).collect();
            self.ties = Ties::of(keys);
        }
        self.ties.tied(range)
    }

    fn follow(
        &mut self,
        columns: &Columns<'_>,
        values: &[ArrayRef],
        row: usize,
        range: &Range<usize>,
    ) {
        let arguments = values
            .len()
            .min(self.kind.arguments() + usize::from(self.filtered));
        let inputs = &values[..arguments];
        let same = same_columns(&self.held, inputs);
        if !same {
            self.attempts = 0;
        }
        let pruned = match (self.lead, self.peer) {
            (Some(lead), _) => lead.at(row).checked_sub(range.start),
            (None, Some(peer)) if self.attempts < 8 && (!same || self.pruned.is_none()) => {
                self.attempts += 1;
                peer.pruned(row, range, &values[arguments..])
            }
            _ => None,
        };
        if same {
            if self.lead.is_some() {
                if pruned != self.pruned {
                    self.lead = None;
                    self.pruned = None;
                }
            } else if self.pruned.is_none() {
                self.pruned = pruned;
            }
            self.slide(columns, range);
            return;
        }
        let mapped = match (pruned, self.pruned) {
            (Some(now), Some(before)) if now >= before => {
                let cut = now - before;
                self.frame
                    .start
                    .checked_sub(cut)
                    .map(|start| start..self.frame.end - cut)
            }
            _ => None,
        };
        self.held = inputs.iter().map(Arc::downgrade).collect();
        self.pruned = pruned;
        match mapped {
            Some(frame) if self.marked(columns, &frame) => {
                self.frame = frame;
                self.slide(columns, range);
            }
            _ => self.rebuild(columns, range),
        }
    }

    fn slide(&mut self, columns: &Columns<'_>, range: &Range<usize>) {
        let held = self.frame.clone();
        let moved = held.start.abs_diff(range.start) + held.end.abs_diff(range.end);
        if held.end <= range.start || range.end <= held.start || moved >= range.end - range.start {
            self.rebuild(columns, range);
            return;
        }
        if held.start < range.start {
            self.change(columns, held.start..range.start, true);
        } else {
            self.change(columns, range.start..held.start, false);
        }
        if held.end < range.end {
            self.change(columns, held.end..range.end, false);
        } else {
            self.change(columns, range.end..held.end, true);
        }
        self.frame = range.clone();
        self.mark(columns);
    }

    fn rebuild(&mut self, columns: &Columns<'_>, range: &Range<usize>) {
        #[cfg(test)]
        {
            self.rebuilds += 1;
        }
        self.state.clear();
        self.change(columns, range.clone(), false);
        self.frame = range.clone();
        self.mark(columns);
    }

    #[inline]
    fn change(&mut self, columns: &Columns<'_>, rows: Range<usize>, taken: bool) {
        for row in rows {
            if columns.valued(row) {
                self.state.step(columns, row, taken);
            }
        }
    }

    #[inline]
    fn mark(&mut self, columns: &Columns<'_>) {
        if self.frame.start < self.frame.end {
            self.prints = [
                columns.print(self.frame.start),
                columns.print(self.frame.end - 1),
            ];
        }
    }

    fn marked(&self, columns: &Columns<'_>, frame: &Range<usize>) -> bool {
        frame.start >= frame.end
            || (frame.end <= columns.len()
                && columns.print(frame.start) == self.prints[0]
                && columns.print(frame.end - 1) == self.prints[1])
    }
}

impl<S: Running> PartitionEvaluator for MovingEvaluator<S> {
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

#[cfg(test)]
#[path = "window_rescan_running_tests.rs"]
mod running_tests;

#[cfg(test)]
#[path = "window_rescan_range_tests.rs"]
mod range_tests;
