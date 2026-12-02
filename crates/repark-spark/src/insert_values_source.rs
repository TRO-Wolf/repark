use std::ops::ControlFlow;
use std::sync::Arc;

use datafusion::arrow::datatypes::DataType;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{Column, DFSchema, Result, ScalarValue};
use datafusion::datasource::provider_as_source;
use datafusion::execution::SessionState;
use datafusion::logical_expr::dml::InsertOp;
use datafusion::logical_expr::logical_plan::builder::project;
use datafusion::logical_expr::{
    Distinct, DmlStatement, Expr, ExprSchemable, LogicalPlan, Union, WriteOp,
};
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
use repark_iceberg::write::insert_gate::text_origin;

use crate::view_ddl::temp_view::definition_plan;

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
        && (!finds(source, set_operation) || declined::<()>("G5", name).is_some())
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

fn set_operation(body: &SetExpr) -> bool {
    match body {
        SetExpr::SetOperation {
            op: SetUnion,
            left,
            right,
            ..
        } => set_operation(left) || set_operation(right),
        SetExpr::SetOperation { .. } => true,
        _ => false,
    }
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
    let dated = |text: String| "DATE TIME NOW TODAY".split(' ').any(|w| text.contains(w));
    (0..width).any(|column| {
        let mut first = None;
        let mut cells = values.rows.iter().filter_map(|row| row.content.get(column));
        cells.any(|cell| match constant_kind(cell) {
            Some(kind) if kind.is_empty() => false,
            Some(kind) => *first.get_or_insert_with(|| kind.clone()) != kind,
            None => first.replace("".into()).is_some() || dated(cell.to_string().to_uppercase()),
        })
    })
}

fn holds_timestamp(values: &Values) -> bool {
    let mut cells = values.rows.iter().flat_map(|row| &row.content);
    cells.any(|cell| constant_kind(cell).is_none_or(|kind| timed(&kind)))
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
    let guard = match (values_typed_alone(&planned), union_arms_differ(&planned)) {
        (false, _) => Some("G1"),
        (true, true) => Some("G4"),
        (true, false) => None,
    };
    let normalize = fold && state.config_options().sql_parser.enable_ident_normalization;
    match conform(state, name, &insert.columns, planned, normalize).await {
        Some((plan, true)) => Some(plan),
        Some((plan, false)) if guard.is_none() => Some(plan),
        _ => declined(guard.unwrap_or("G3"), name),
    }
}

fn declined<T>(guard: &str, table: &ObjectName) -> Option<T> {
    tracing::debug!(guard, %table, "VALUES insert keeps the planner's target typing");
    None
}

pub(crate) fn values_typed_alone(plan: &LogicalPlan) -> bool {
    let ty = |expr: &Expr| expr.get_type(&DFSchema::empty()).ok();
    let mut holds = true;
    let _ = plan.apply_with_subqueries(|node| {
        if let LogicalPlan::Values(values) = node {
            for cell in values.values.iter().flatten() {
                let fits = |e: &Expr| ty(e).is_some_and(|t| t.is_null() || Some(t) == ty(cell));
                datafusion::common::tree_node::TreeNode::apply(cell, |leaf| {
                    holds &= match leaf {
                        Expr::Literal(..) | Expr::TryCast(_) => fits(leaf),
                        Expr::Cast(cast) if !cast.field.data_type().is_nested() => fits(leaf),
                        Expr::ScalarFunction(f) if f.name() == "nullif" => false,
                        Expr::ScalarFunction(f) if f.name() == NTZ_LITERAL => fits(leaf),
                        _ => return Ok(TreeNodeRecursion::Continue),
                    };
                    Ok(TreeNodeRecursion::Jump)
                })?;
            }
        }
        Ok(TreeNodeRecursion::Continue)
    });
    holds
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
        let mut kinds = Vec::new();
        let arms = &union.inputs;
        let seen = arms.iter().all(|arm| leaf_kinds(arm, column, &mut kinds));
        !seen || kinds.windows(2).any(|pair| pair[0] != pair[1])
    })
}

fn leaf_kinds(plan: &LogicalPlan, column: usize, kinds: &mut Vec<DataType>) -> bool {
    let Some(field) = plan.schema().fields().get(column) else {
        return false;
    };
    if !field.data_type().is_null() {
        kinds.push(field.data_type().clone());
        return true;
    }
    match plan {
        LogicalPlan::Values(_) => true,
        LogicalPlan::Projection(projection) => {
            let mut expr = projection.expr.get(column);
            while let Some(Expr::Alias(alias)) = expr {
                expr = Some(&alias.expr);
            }
            match expr {
                Some(Expr::Literal(ScalarValue::Null, _)) => true,
                Some(Expr::Column(name)) => {
                    let input = projection.input.as_ref();
                    let index = input.schema().index_of_column(name);
                    index.is_ok_and(|index| leaf_kinds(input, index, kinds))
                }
                _ => false,
            }
        }
        LogicalPlan::Union(_)
        | LogicalPlan::SubqueryAlias(_)
        | LogicalPlan::Filter(_)
        | LogicalPlan::Sort(_)
        | LogicalPlan::Limit(_)
        | LogicalPlan::Distinct(Distinct::All(_)) => {
            let arms = plan.inputs();
            arms.into_iter().all(|arm| leaf_kinds(arm, column, kinds))
        }
        _ => false,
    }
}

fn leaves_agree(source: &DataType, target: &DataType) -> bool {
    match (source, target) {
        (
            DataType::List(s) | DataType::LargeList(s),
            DataType::List(t) | DataType::LargeList(t),
        ) => leaves_agree(s.data_type(), t.data_type()),
        (DataType::Map(s, _), DataType::Map(t, _)) => {
            fields_agree(s.data_type(), t.data_type(), false)
        }
        (DataType::Struct(_), DataType::Struct(_)) => fields_agree(source, target, true),
        _ => source == target || (source.is_string() && target.is_string()),
    }
}

fn fields_agree(source: &DataType, target: &DataType, named: bool) -> bool {
    let (DataType::Struct(source), DataType::Struct(target)) = (source, target) else {
        return false;
    };
    source.len() == target.len()
        && source.iter().zip(target.iter()).all(|(s, t)| {
            (!named || s.name() == t.name()) && leaves_agree(s.data_type(), t.data_type())
        })
}

async fn conform(
    state: &SessionState,
    name: &ObjectName,
    columns: &[ObjectName],
    source: LogicalPlan,
    normalize: bool,
) -> Option<(LogicalPlan, bool)> {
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
    let mut refused = false;
    for (field, index) in table_schema.fields().iter().zip(indices) {
        let kind = index.map(|i| source.schema().field(i).data_type());
        let text =
            matches!(kind, Some(kind) if kind.is_string()) && field.data_type().is_floating();
        let modeled = text && index.is_some_and(|i| text_origin(&source, i, definition_plan));
        refused |= modeled;
        let target = field.data_type();
        let nested = target.is_nested() && kind.is_some_and(|kind| !leaves_agree(kind, target));
        (text == modeled && !nested).then_some(())?;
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
    Some((LogicalPlan::Dml(dml), refused))
}
