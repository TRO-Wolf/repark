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
    Expr as SqlExpr, Insert, ObjectName, Query, SetExpr, SetOperator::Union as SetUnion, Statement,
    TableObject, Value, Values, Visit, Visitor,
};
use repark_core::column_resolution::plan_statement_with_column_repair;
use repark_functions::timestamp_ntz_cast::TIMESTAMP_NTZ_LITERAL_NAME as NTZ_LITERAL;
use repark_functions::timestamp_type::spark_timestamp_type_from_options;
use repark_iceberg::write::insert_defaults::query_has_default_marker;

pub(crate) fn takes_seat(statement: &Statement, state: &SessionState) -> bool {
    let Statement::Insert(insert) = statement else {
        return false;
    };
    let (TableObject::TableName(name), Some(source)) = (&insert.table, &insert.source) else {
        return false;
    };
    let unlike = || finds(source, |body| values_where(body, rows_unlike));
    finds(source, any_values)
        && !query_has_default_marker(source)
        && plain_append(insert)
        && (!unlike() || declined::<()>("G1", name).is_some())
        && (!finds(source, set_operation_values) || declined::<()>("G5", name).is_some())
        && !(spark_timestamp_type_from_options(state.config_options()).is_ntz()
            && finds(source, |body| values_where(body, holds_timestamp))
            && declined::<()>("G1-ntz", name).is_none())
}

fn plain_append(insert: &Insert) -> bool {
    !(insert.overwrite || insert.replace_into || insert.ignore)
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

struct BodyFinder(fn(&SetExpr) -> bool);

impl Visitor for BodyFinder {
    type Break = ();

    fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<Self::Break> {
        if (self.0)(&query.body) {
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    }
}

fn finds(query: &Query, test: fn(&SetExpr) -> bool) -> bool {
    query.visit(&mut BodyFinder(test)).is_break()
}

fn any_values(body: &SetExpr) -> bool {
    values_where(body, |_| true)
}

fn set_operation_values(body: &SetExpr) -> bool {
    let SetExpr::SetOperation { left, right, .. } = body else {
        return false;
    };
    let union = matches!(body, SetExpr::SetOperation { op: SetUnion, .. });
    let holds =
        |side: &SetExpr| any_values(side) || side.visit(&mut BodyFinder(any_values)).is_break();
    (!union && (holds(left) || holds(right)))
        || set_operation_values(left)
        || set_operation_values(right)
}

fn values_where(body: &SetExpr, test: fn(&Values) -> bool) -> bool {
    match body {
        SetExpr::Values(values) => test(values),
        SetExpr::SetOperation { left, right, .. } => {
            values_where(left, test) || values_where(right, test)
        }
        _ => false,
    }
}

fn rows_unlike(values: &Values) -> bool {
    let width = values.rows.first().map_or(0, |row| row.content.len());
    (0..width).any(|column| {
        let mut first = None;
        let mut cells = values.rows.iter().filter_map(|row| row.content.get(column));
        cells.any(|cell| match constant_kind(cell) {
            Some(kind) if kind.is_empty() => false,
            Some(kind) => *first.get_or_insert_with(|| kind.clone()) != kind,
            None => true,
        })
    })
}

fn holds_timestamp(values: &Values) -> bool {
    let mut cells = values.rows.iter().flat_map(|row| &row.content);
    cells.any(|cell| constant_kind(cell).is_some_and(|kind| timed(&kind)))
}

fn timed(kind: &str) -> bool {
    kind.to_ascii_uppercase().contains("TIMESTAMP")
}

fn constant_kind(cell: &SqlExpr) -> Option<String> {
    match cell {
        SqlExpr::Value(value) if value.value == Value::Null => Some(String::new()),
        SqlExpr::Value(value) => Some(format!("{:?}", std::mem::discriminant(&value.value))),
        SqlExpr::TypedString(typed) => Some(typed.data_type.to_string()),
        SqlExpr::Cast {
            expr, data_type, ..
        } => constant_kind(expr)
            .filter(|kind| !timed(kind) || timed(&data_type.to_string()))
            .map(|_| data_type.to_string()),
        SqlExpr::Function(f) if f.name.to_string() == NTZ_LITERAL => Some(NTZ_LITERAL.into()),
        SqlExpr::UnaryOp { expr, .. } => constant_kind(expr),
        SqlExpr::Nested(inner) => constant_kind(inner),
        _ => None,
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

async fn seated_plan(state: &SessionState, insert: &Insert, fold: bool) -> Option<LogicalPlan> {
    let (TableObject::TableName(name), Some(source)) = (&insert.table, &insert.source) else {
        return None;
    };
    let query = DfStatement::Statement(Box::new(Statement::Query(source.clone())));
    let Ok(planned) = plan_statement_with_column_repair(state, query, fold).await else {
        return declined("G1", name);
    };
    if union_arms_differ(&planned) {
        return declined("G4", name);
    }
    let normalize = fold && state.config_options().sql_parser.enable_ident_normalization;
    let plan = conform(state, name, &insert.columns, planned, normalize).await;
    plan.or_else(|| declined("G3", name))
}

fn declined<T>(guard: &str, table: &ObjectName) -> Option<T> {
    tracing::debug!(guard, %table, "VALUES insert keeps the planner's target typing");
    None
}

fn union_arms_differ(plan: &LogicalPlan) -> bool {
    let mut found = false;
    let _ = plan.apply_with_subqueries(|node| {
        found |= matches!(node, LogicalPlan::Union(union) if arms_differ(union));
        Ok(TreeNodeRecursion::Continue)
    });
    found
}

fn arms_differ(union: &Union) -> bool {
    (0..union.schema.fields().len()).any(|column| {
        let mut kinds = union.inputs.iter().filter_map(|input| {
            let kind = input.schema().fields().get(column)?.data_type();
            (!kind.is_null()).then_some(kind)
        });
        kinds
            .next()
            .is_some_and(|first| kinds.any(|kind| kind != first))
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
        let kind = index.map(|i| source.schema().field(i).data_type());
        let text =
            matches!(kind, Some(kind) if kind.is_string()) && field.data_type().is_floating();
        let flat = kind.is_some_and(|kind| !kind.is_nested()) && field.data_type().is_nested();
        (!text && !flat).then_some(())?;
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
