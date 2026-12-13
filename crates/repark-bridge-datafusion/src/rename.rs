use std::collections::BTreeSet;
use std::sync::Arc;

use datafusion::arrow::datatypes::{Field, Schema};
use datafusion::arrow::error::ArrowError;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::DataFusionError;
use datafusion::logical_expr::{LogicalPlan, LogicalPlanBuilder};
use repark_plan_logical::OutputColumn;

use crate::names::Naming;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Rename {
    Planned,
    Batches(Vec<(usize, String)>),
}

pub(crate) fn finish(
    naming: Naming,
    plan: LogicalPlan,
    columns: &[OutputColumn],
) -> Result<(LogicalPlan, Rename), DataFusionError> {
    let names: BTreeSet<&str> = columns.iter().map(|column| column.name.as_str()).collect();
    if names.len() == columns.len() {
        let named = columns
            .iter()
            .map(|column| naming.column(column.id).alias(column.name.clone()));
        let plan = LogicalPlanBuilder::from(plan).project(named)?.build()?;
        return Ok((plan, Rename::Planned));
    }
    let mut ids = Vec::new();
    let mut positions = Vec::with_capacity(columns.len());
    for column in columns {
        let at = match ids.iter().position(|known| *known == column.id) {
            Some(at) => at,
            None => {
                ids.push(column.id);
                ids.len() - 1
            }
        };
        positions.push((at, column.name.clone()));
    }
    let kept = ids.iter().map(|id| naming.column(*id));
    let plan = LogicalPlanBuilder::from(plan).project(kept)?.build()?;
    Ok((plan, Rename::Batches(positions)))
}

pub fn rename_batch(batch: &RecordBatch, rename: &Rename) -> Result<RecordBatch, ArrowError> {
    let Rename::Batches(positions) = rename else {
        return Ok(batch.clone());
    };
    let schema = batch.schema();
    let mut fields = Vec::with_capacity(positions.len());
    let mut columns = Vec::with_capacity(positions.len());
    for (at, name) in positions {
        let field = schema
            .fields()
            .get(*at)
            .ok_or_else(|| ArrowError::SchemaError(format!("the result has no column at {at}")))?;
        let column = batch
            .columns()
            .get(*at)
            .ok_or_else(|| ArrowError::SchemaError(format!("the result has no column at {at}")))?;
        fields.push(Field::new(
            name,
            field.data_type().clone(),
            field.is_nullable(),
        ));
        columns.push(Arc::clone(column));
    }
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
}
