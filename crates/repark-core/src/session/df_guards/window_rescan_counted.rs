use std::any::Any;
use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef};
use datafusion::arrow::datatypes::{DataType, FieldRef};
use datafusion::common::{Result as DataFusionResult, ScalarValue};
use datafusion::logical_expr::expr::{AggregateFunctionParams, WindowFunctionParams};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::utils::AggregateOrderSensitivity;
use datafusion::logical_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, Documentation, GroupsAccumulator, ReversedUDAF,
    SetMonotonicity, Signature,
};

pub(super) fn counts_valued_rows(aggregate: &AggregateUDF, distinct: bool, filtered: bool) -> bool {
    !distinct
        && match aggregate.name() {
            "min" | "bit_xor" => true,
            "max" => filtered,
            _ => false,
        }
}

pub(super) fn guarded(aggregate: &AggregateUDF) -> bool {
    let inner: &dyn Any = aggregate.inner().as_ref();
    inner.is::<SlidingGuard>()
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct SlidingGuard {
    inner: Arc<AggregateUDF>,
    counts: bool,
    over_no_rows: Option<ScalarValue>,
}

impl SlidingGuard {
    pub(super) fn new(
        inner: Arc<AggregateUDF>,
        counts: bool,
        over_no_rows: Option<ScalarValue>,
    ) -> Self {
        Self {
            inner,
            counts,
            over_no_rows,
        }
    }
}

impl AggregateUDFImpl for SlidingGuard {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn aliases(&self) -> &[String] {
        self.inner.aliases()
    }

    fn schema_name(&self, params: &AggregateFunctionParams) -> DataFusionResult<String> {
        self.inner.inner().schema_name(params)
    }

    fn human_display(&self, params: &AggregateFunctionParams) -> DataFusionResult<String> {
        self.inner.inner().human_display(params)
    }

    fn window_function_schema_name(
        &self,
        params: &WindowFunctionParams,
    ) -> DataFusionResult<String> {
        self.inner.inner().window_function_schema_name(params)
    }

    fn display_name(&self, params: &AggregateFunctionParams) -> DataFusionResult<String> {
        self.inner.inner().display_name(params)
    }

    fn window_function_display_name(
        &self,
        params: &WindowFunctionParams,
    ) -> DataFusionResult<String> {
        self.inner.inner().window_function_display_name(params)
    }

    fn signature(&self) -> &Signature {
        self.inner.signature()
    }

    fn return_type(&self, arg_types: &[DataType]) -> DataFusionResult<DataType> {
        self.inner.return_type(arg_types)
    }

    fn return_field(&self, arg_fields: &[FieldRef]) -> DataFusionResult<FieldRef> {
        self.inner.return_field(arg_fields)
    }

    fn is_nullable(&self) -> bool {
        self.inner.is_nullable()
    }

    fn accumulator(&self, acc_args: AccumulatorArgs) -> DataFusionResult<Box<dyn Accumulator>> {
        self.inner.accumulator(acc_args)
    }

    fn state_fields(&self, args: StateFieldsArgs) -> DataFusionResult<Vec<FieldRef>> {
        self.inner.state_fields(args)
    }

    fn groups_accumulator_supported(&self, args: AccumulatorArgs) -> bool {
        self.inner.groups_accumulator_supported(args)
    }

    fn create_groups_accumulator(
        &self,
        args: AccumulatorArgs,
    ) -> DataFusionResult<Box<dyn GroupsAccumulator>> {
        self.inner.create_groups_accumulator(args)
    }

    fn create_sliding_accumulator(
        &self,
        args: AccumulatorArgs,
    ) -> DataFusionResult<Box<dyn Accumulator>> {
        let none = ScalarValue::try_from(args.return_field.data_type())?;
        let sliding = self.inner.create_sliding_accumulator(args)?;
        if !self.counts {
            return Ok(sliding);
        }
        Ok(Box::new(ValuedRows {
            inner: sliding,
            valued: 0,
            none,
        }))
    }

    fn order_sensitivity(&self) -> AggregateOrderSensitivity {
        self.inner.inner().order_sensitivity()
    }

    fn reverse_expr(&self) -> ReversedUDAF {
        match self.inner.reverse_udf() {
            ReversedUDAF::Identical => ReversedUDAF::Identical,
            ReversedUDAF::NotSupported => ReversedUDAF::NotSupported,
            ReversedUDAF::Reversed(reversed) => {
                ReversedUDAF::Reversed(Arc::new(AggregateUDF::new_from_impl(Self::new(
                    reversed,
                    self.counts,
                    self.over_no_rows.clone(),
                ))))
            }
        }
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> DataFusionResult<Vec<DataType>> {
        self.inner.coerce_types(arg_types)
    }

    fn is_descending(&self) -> Option<bool> {
        self.inner.is_descending()
    }

    fn default_value(&self, data_type: &DataType) -> DataFusionResult<ScalarValue> {
        match &self.over_no_rows {
            Some(answer) => Ok(answer.clone()),
            None => self.inner.default_value(data_type),
        }
    }

    fn supports_null_handling_clause(&self) -> bool {
        self.inner.inner().supports_null_handling_clause()
    }

    fn documentation(&self) -> Option<&Documentation> {
        self.inner.documentation()
    }

    fn set_monotonicity(&self, data_type: &DataType) -> SetMonotonicity {
        self.inner.inner().set_monotonicity(data_type)
    }
}

#[derive(Debug)]
struct ValuedRows {
    inner: Box<dyn Accumulator>,
    valued: usize,
    none: ScalarValue,
}

fn valued(values: &[ArrayRef]) -> usize {
    values
        .first()
        .map_or(0, |column| column.len() - column.logical_null_count())
}

impl Accumulator for ValuedRows {
    fn update_batch(&mut self, values: &[ArrayRef]) -> DataFusionResult<()> {
        self.valued += valued(values);
        self.inner.update_batch(values)
    }

    fn retract_batch(&mut self, values: &[ArrayRef]) -> DataFusionResult<()> {
        self.valued = self.valued.saturating_sub(valued(values));
        self.inner.retract_batch(values)
    }

    fn evaluate(&mut self) -> DataFusionResult<ScalarValue> {
        if self.valued == 0 {
            return Ok(self.none.clone());
        }
        self.inner.evaluate()
    }

    fn state(&mut self) -> DataFusionResult<Vec<ScalarValue>> {
        self.inner.state()
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> DataFusionResult<()> {
        self.inner.merge_batch(states)
    }

    fn size(&self) -> usize {
        size_of::<Self>() + self.inner.size()
    }

    fn supports_retract_batch(&self) -> bool {
        self.inner.supports_retract_batch()
    }
}
