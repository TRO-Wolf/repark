use std::ops::ControlFlow;
use std::sync::Arc;

use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{Column, DFSchema, Result, ScalarValue};
use datafusion::datasource::provider_as_source;
use datafusion::execution::SessionState;
use datafusion::logical_expr::dml::InsertOp;
use datafusion::logical_expr::logical_plan::builder::project;
use datafusion::logical_expr::{DmlStatement, Expr, ExprSchemable, LogicalPlan, Union, WriteOp};
use datafusion::sql::parser::Statement as DfStatement;
use datafusion::sql::planner::{IdentNormalizer, object_name_to_table_reference};
use datafusion::sql::sqlparser::ast::{
    Insert, ObjectName, Query, SetExpr, Statement, TableObject, Visit, Visitor,
};
use repark_core::column_resolution::plan_statement_with_column_repair;
use repark_iceberg::write::insert_defaults::query_has_default_marker;

pub(crate) fn takes_seat(statement: &Statement) -> bool {
    let Statement::Insert(insert) = statement else {
        return false;
    };
    insert.source.as_ref().is_some_and(|source| {
        source.visit(&mut ValuesFinder).is_break() && !query_has_default_marker(source)
    }) && plain_append(insert)
}

fn plain_append(insert: &Insert) -> bool {
    matches!(insert.table, TableObject::TableName(_))
        && !(insert.overwrite || insert.replace_into || insert.ignore)
        && insert.or.is_none()
        && insert.partitioned.is_none()
        && insert.after_columns.is_empty()
        && insert.on.is_none()
        && insert.returning.is_none()
        && insert.table_alias.is_none()
        && insert.priority.is_none()
        && insert.insert_alias.is_none()
        && insert.assignments.is_empty()
        && insert.settings.is_none()
        && insert.format_clause.is_none()
        && insert.optimizer_hints.is_empty()
        && insert.output.is_none()
        && insert.multi_table_insert_type.is_none()
        && insert.multi_table_into_clauses.is_empty()
        && insert.multi_table_when_clauses.is_empty()
        && insert.multi_table_else_clause.is_none()
}

struct ValuesFinder;

impl Visitor for ValuesFinder {
    type Break = ();

    fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<Self::Break> {
        if holds_values(&query.body) {
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    }
}

fn holds_values(body: &SetExpr) -> bool {
    match body {
        SetExpr::Values(_) => true,
        SetExpr::SetOperation { left, right, .. } => holds_values(left) || holds_values(right),
        _ => false,
    }
}

pub(crate) async fn plan_values_insert(
    state: &SessionState,
    statement: DfStatement,
    case_insensitive: bool,
    seat: bool,
) -> Result<LogicalPlan> {
    if seat
        && let DfStatement::Statement(inner) = &statement
        && let Statement::Insert(insert) = inner.as_ref()
        && let Some(plan) = seated_plan(state, insert, case_insensitive).await
    {
        return Ok(plan);
    }
    plan_statement_with_column_repair(state, statement, case_insensitive).await
}

async fn seated_plan(
    state: &SessionState,
    insert: &Insert,
    case_insensitive: bool,
) -> Option<LogicalPlan> {
    let (TableObject::TableName(name), Some(source)) = (&insert.table, &insert.source) else {
        return None;
    };
    let query = DfStatement::Statement(Box::new(Statement::Query(source.clone())));
    let Ok(planned) = plan_statement_with_column_repair(state, query, case_insensitive).await
    else {
        return declined("G1", name);
    };
    if text_beside_non_text_union(&planned) {
        return declined("G4", name);
    }
    let normalize =
        case_insensitive && state.config_options().sql_parser.enable_ident_normalization;
    let plan = conform(state, name, &insert.columns, planned, normalize).await;
    plan.or_else(|| declined("G3", name))
}

fn declined(guard: &str, table: &ObjectName) -> Option<LogicalPlan> {
    tracing::debug!(guard, %table, "VALUES insert keeps the planner's target typing");
    None
}

fn text_beside_non_text_union(plan: &LogicalPlan) -> bool {
    let mut found = false;
    let _ = plan.apply_with_subqueries(|node| {
        found |= matches!(node, LogicalPlan::Union(union) if mixed_text(union));
        Ok(TreeNodeRecursion::Continue)
    });
    found
}

fn mixed_text(union: &Union) -> bool {
    (0..union.schema.fields().len()).any(|column| {
        let (mut text, mut other) = (false, false);
        for input in &union.inputs {
            if let Some(field) = input.schema().fields().get(column) {
                text |= field.data_type().is_string();
                other |= !field.data_type().is_string() && !field.data_type().is_null();
            }
        }
        text && other
    })
}

async fn conform(
    state: &SessionState,
    name: &ObjectName,
    columns: &[ObjectName],
    source: LogicalPlan,
    normalize: bool,
) -> Option<LogicalPlan> {
    let table_name = object_name_to_table_reference(name.clone(), normalize).ok()?;
    let schema = state.schema_for_ref(table_name.clone()).ok()?;
    let table_source = provider_as_source(schema.table(table_name.table()).await.ok()??);
    let table_schema = DFSchema::try_from(table_source.schema()).ok()?;
    let width = table_schema.fields().len();
    let mut indices = vec![None; width];
    let normalizer = IdentNormalizer::new(normalize);
    for (position, column) in columns.iter().enumerate() {
        let [part] = column.0.as_slice() else {
            return None;
        };
        let name = normalizer.normalize(part.as_ident()?.clone());
        let slot = indices.get_mut(table_schema.index_of_column_by_name(None, &name)?)?;
        if slot.replace(position).is_some() {
            return None;
        }
    }
    if columns.is_empty() {
        indices = (0..width).map(Some).collect();
    }
    if indices.iter().flatten().count() != source.schema().fields().len() {
        return None;
    }
    let mut exprs = Vec::with_capacity(indices.len());
    for (field, index) in table_schema.fields().iter().zip(indices) {
        let value = match index {
            Some(index) => Expr::Column(Column::from(source.schema().qualified_field(index)))
                .cast_to(field.data_type(), source.schema()),
            None => table_source
                .get_column_default(field.name())
                .cloned()
                .unwrap_or(Expr::Literal(ScalarValue::Null, None))
                .cast_to(field.data_type(), &DFSchema::empty()),
        };
        exprs.push(value.ok()?.alias(field.name()));
    }
    let input = project(source, exprs).ok()?;
    let op = WriteOp::Insert(InsertOp::Append);
    let dml = DmlStatement::new(table_name, table_source, op, Arc::new(input));
    Some(LogicalPlan::Dml(dml))
}
