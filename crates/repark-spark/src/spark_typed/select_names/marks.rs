use std::collections::BTreeMap;
use std::sync::Arc;

use datafusion::arrow::datatypes::FieldRef;
use datafusion::common::metadata::FieldMetadata;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{DFSchema, DFSchemaRef, Result, TableReference};
use datafusion::logical_expr::{Expr, LogicalPlan, Projection};
use datafusion::prelude::DataFrame;

use super::AUTO_ALIAS_KEY;

#[allow(clippy::missing_errors_doc)]
pub fn take_auto_alias_marks(frame: DataFrame) -> Result<(DataFrame, Vec<String>)> {
    let marked: Vec<String> = frame
        .schema()
        .fields()
        .iter()
        .filter(|field| field.metadata().contains_key(AUTO_ALIAS_KEY))
        .map(|field| field.name().clone())
        .collect();
    if marked.is_empty() {
        return Ok((frame, marked));
    }
    let (state, plan) = frame.into_parts();
    let plan = without_marks(plan)?.data;
    Ok((DataFrame::new(state, plan), marked))
}

fn without_marks(plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
    if !carries(plan.schema()) {
        return Ok(Transformed::no(plan));
    }
    let below = plan.map_children(without_marks)?;
    let moved = below.transformed;
    let stripped = below.data.map_expressions(|expr| {
        Ok(match expr {
            Expr::Alias(mut alias) if marked(alias.metadata.as_ref()) => {
                alias.metadata = None;
                Transformed::yes(Expr::Alias(alias))
            }
            other => Transformed::no(other),
        })
    })?;
    if !(moved || stripped.transformed) {
        return Ok(stripped);
    }
    Ok(Transformed::yes(match stripped.data {
        LogicalPlan::Projection(projection) if !carries(projection.input.schema()) => {
            let schema = unmarked(&projection.schema)?;
            LogicalPlan::Projection(Projection::try_new_with_schema(
                projection.expr,
                projection.input,
                schema,
            )?)
        }
        plan => plan.recompute_schema()?,
    }))
}

fn carries(schema: &DFSchema) -> bool {
    schema
        .fields()
        .iter()
        .any(|field| field.metadata().contains_key(AUTO_ALIAS_KEY))
}

fn marked(metadata: Option<&FieldMetadata>) -> bool {
    metadata.is_some_and(|metadata| metadata.inner().contains_key(AUTO_ALIAS_KEY))
}

pub(super) fn auto_alias_metadata() -> FieldMetadata {
    FieldMetadata::new(BTreeMap::from([(
        AUTO_ALIAS_KEY.to_string(),
        "true".to_string(),
    )]))
}

fn unmarked(schema: &DFSchema) -> Result<DFSchemaRef> {
    let fields = schema
        .iter()
        .map(|(qualifier, field)| {
            let field = if field.metadata().contains_key(AUTO_ALIAS_KEY) {
                let mut metadata = field.metadata().clone();
                metadata.remove(AUTO_ALIAS_KEY);
                Arc::new(field.as_ref().clone().with_metadata(metadata))
            } else {
                Arc::clone(field)
            };
            (qualifier.cloned(), field)
        })
        .collect();
    derived_schema(fields, schema)
}

pub(super) fn renamed_field(
    field: &FieldRef,
    name: &str,
    mark: Option<&FieldMetadata>,
) -> FieldRef {
    let mut metadata = field.metadata().clone();
    if let Some(mark) = mark {
        metadata.extend(mark.to_hashmap());
    }
    Arc::new(
        field
            .as_ref()
            .clone()
            .with_name(name)
            .with_metadata(metadata),
    )
}

pub(super) fn derived_schema(
    fields: Vec<(Option<TableReference>, FieldRef)>,
    schema: &DFSchema,
) -> Result<DFSchemaRef> {
    let derived = DFSchema::new_with_metadata(fields, schema.metadata().clone())?
        .with_functional_dependencies(schema.functional_dependencies().clone())?;
    Ok(Arc::new(derived))
}
