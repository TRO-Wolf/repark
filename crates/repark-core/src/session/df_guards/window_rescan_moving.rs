use std::ops::Range;
use std::sync::{Arc, Weak};

use datafusion::arrow::array::{Array, ArrayRef};
use datafusion::arrow::compute::kernels::cmp::not_distinct;
use datafusion::arrow::datatypes::{DataType, FieldRef};
use datafusion::common::{Result as DataFusionResult, ScalarValue};
use datafusion::logical_expr::function::{PartitionEvaluatorArgs, WindowUDFFieldArgs};
use datafusion::logical_expr::{
    AggregateUDF, PartitionEvaluator, ReversedUDWF, Signature, Volatility, WindowFrame,
    WindowFrameBound, WindowFrameUnits, WindowUDF, WindowUDFImpl,
};

use super::same_columns;
use super::spark::{Columns, Family, Moving, SPARK_DIGITS_WIDTH, spark_answer};
use super::states::{Frame, MomentState, PairState, Running, SumState};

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

fn ties(keys: &[ArrayRef]) -> Vec<u32> {
    let rows = keys.first().map_or(0, Array::len);
    let mut peers = vec![true; rows.saturating_sub(1)];
    if rows > 1 {
        for key in keys {
            let Ok(same) = not_distinct(&key.slice(1, rows - 1), &key.slice(0, rows - 1)) else {
                return Vec::new();
            };
            for (index, peer) in peers.iter_mut().enumerate() {
                *peer &= same.value(index);
            }
        }
    }
    let mut prefix = Vec::with_capacity(rows);
    prefix.push(0);
    let mut count = 0;
    for peer in peers {
        count += u32::from(peer);
        prefix.push(count);
    }
    prefix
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
    forward: Option<Lead>,
    backward: Option<Lead>,
}

impl MovingFrameWindow {
    pub(super) fn new(
        aggregate: Arc<AggregateUDF>,
        kind: Moving,
        filtered: bool,
        ansi: bool,
        frame: &WindowFrame,
    ) -> Self {
        let (forward, backward) = leads(frame);
        Self {
            aggregate,
            kind,
            signature: Signature::variadic_any(Volatility::Immutable),
            filtered,
            ansi,
            forward,
            backward,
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
    lead: Option<Lead>,
    calls: usize,
    held: Vec<Weak<dyn Array>>,
    pruned: Option<usize>,
    frame: Range<usize>,
    prints: [u64; 2],
    keyed: Vec<Weak<dyn Array>>,
    ties: Vec<u32>,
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
            lead: if reversed {
                window.backward
            } else {
                window.forward
            },
            calls: 0,
            held: Vec::new(),
            pruned: None,
            frame: 0..0,
            prints: [0; 2],
            keyed: Vec::new(),
            ties: Vec::new(),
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
        self.state.answer(
            self.kind,
            self.ansi,
            &Frame {
                columns: &columns,
                range,
                reversed: self.reversed,
                tied,
            },
        )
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
            self.ties = ties(keys);
        }
        match (self.ties.get(range.end - 1), self.ties.get(range.start)) {
            (Some(end), Some(start)) => end > start,
            _ => false,
        }
    }

    fn follow(
        &mut self,
        columns: &Columns<'_>,
        values: &[ArrayRef],
        row: usize,
        range: &Range<usize>,
    ) {
        let inputs = &values[..values
            .len()
            .min(self.kind.arguments() + usize::from(self.filtered))];
        let pruned = self
            .lead
            .and_then(|lead| lead.at(row).checked_sub(range.start));
        if same_columns(&self.held, inputs) {
            if pruned != self.pruned {
                self.lead = None;
                self.pruned = None;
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
