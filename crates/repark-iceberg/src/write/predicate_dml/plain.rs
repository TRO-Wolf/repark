use std::ops::ControlFlow;
use std::sync::Arc;

use datafusion::error::{DataFusionError, Result};
use datafusion::sql::sqlparser::ast::{Expr, Statement, Visit, Visitor};
use datafusion::sql::sqlparser::dialect::GenericDialect;
use datafusion::sql::sqlparser::parser::Parser;
use iceberg::spec::{PrimitiveType, Schema, Type};
use iceberg::{Catalog, NamespaceIdent, TableIdent};

use super::{
    AllowedDeleteIn, PredicateDmlSpec, delete_target_and_alias, expression_contains_subquery,
    object_name_parts, rewrite_target_refs_in_expr,
};
use crate::write::conflict_filter::top_level_field;

#[allow(clippy::missing_errors_doc)]
pub fn try_allowed_plain_identity(statement: &Statement) -> Result<Option<AllowedDeleteIn>> {
    super::target_scope::refuse_aliased_target_name(statement)?;
    crate::write::qualifier_capture::refuse_capture(statement)?;
    let Statement::Delete(delete) = statement else {
        return Ok(None);
    };
    if delete.using.is_some()
        || delete.returning.is_some()
        || delete.output.is_some()
        || delete.limit.is_some()
        || !delete.order_by.is_empty()
        || !delete.tables.is_empty()
    {
        return Ok(None);
    }
    let Some(selection) = delete.selection.as_ref() else {
        return Ok(None);
    };
    if !is_scalar_comparison(selection) {
        return Ok(None);
    }
    let Some((object_name, alias)) = delete_target_and_alias(delete) else {
        return Ok(None);
    };
    allowed_from_target(object_name, alias, selection)
}

#[must_use]
pub fn selection_refs_needs_fork(selection_sql: &str, target_alias: &str, schema: &Schema) -> bool {
    let mut refs = ColumnRefs {
        target_alias,
        names: Vec::new(),
    };
    let Ok(parsed) = Parser::new(&GenericDialect {})
        .try_with_sql(selection_sql)
        .map(|mut parser| parser.parse_expr())
    else {
        return false;
    };
    let Ok(selection) = parsed else {
        return false;
    };
    let _ = selection.visit(&mut refs);
    refs.names.iter().any(|name| {
        top_level_field(schema, name).is_some_and(|field| {
            !matches!(field.field_type.as_ref(), Type::Primitive(_))
                || matches!(
                    field.field_type.as_ref(),
                    Type::Primitive(PrimitiveType::Uuid)
                )
        })
    })
}

pub async fn plain_identity_needs_fork(
    catalog: &Arc<dyn Catalog>,
    spec: &PredicateDmlSpec,
) -> bool {
    let Ok(table) = catalog.load_table(&spec.target).await else {
        return false;
    };
    let schema = table.metadata().current_schema();
    if selection_refs_needs_fork(&spec.selection_sql, &spec.target_alias, schema) {
        return true;
    }
    spec.assignments.as_ref().is_some_and(|assignments| {
        assignments.iter().any(|(name, _)| {
            top_level_field(schema, name).is_some_and(|field| carries_uuid(&field.field_type))
        })
    })
}

fn carries_uuid(field_type: &Type) -> bool {
    match field_type {
        Type::Primitive(primitive) => matches!(primitive, PrimitiveType::Uuid),
        Type::Struct(fields) => fields
            .fields()
            .iter()
            .any(|field| carries_uuid(&field.field_type)),
        Type::List(list) => carries_uuid(&list.element_field.field_type),
        Type::Map(map) => {
            carries_uuid(&map.key_field.field_type) || carries_uuid(&map.value_field.field_type)
        }
        Type::Variant => false,
    }
}

struct ColumnRefs<'a> {
    target_alias: &'a str,
    names: Vec<String>,
}

impl Visitor for ColumnRefs<'_> {
    type Break = ();

    fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<Self::Break> {
        match expr {
            Expr::Identifier(ident) => self.names.push(ident.value.clone()),
            Expr::CompoundIdentifier(parts)
                if parts.len() >= 2
                    && parts[0].value.eq_ignore_ascii_case(self.target_alias)
                    && let Some(column) = parts.last() =>
            {
                self.names.push(column.value.clone());
            }
            _ => {}
        }
        ControlFlow::Continue(())
    }
}

pub(super) fn is_scalar_comparison(expr: &Expr) -> bool {
    match expr {
        Expr::BinaryOp { left, right, .. } => {
            !expression_contains_subquery(left) && !expression_contains_subquery(right)
        }
        Expr::Nested(inner) | Expr::UnaryOp { expr: inner, .. } => is_scalar_comparison(inner),
        _ => false,
    }
}

#[must_use]
pub fn split_branch_parts(parts: &[String]) -> (Vec<String>, Option<String>) {
    if parts.len() == 4
        && let Some(name) = parts[3].strip_prefix("branch_")
        && !name.is_empty()
    {
        return (parts[..3].to_vec(), Some(name.to_string()));
    }
    (parts.to_vec(), None)
}

fn allowed_from_target(
    object_name: &datafusion::sql::sqlparser::ast::ObjectName,
    alias: Option<String>,
    selection: &Expr,
) -> Result<Option<AllowedDeleteIn>> {
    if object_name.0.len() != 3 && object_name.0.len() != 4 {
        return Ok(None);
    }
    let (parts, branch) = split_branch_parts(&object_name_parts(object_name));
    if parts.len() != 3 {
        return Ok(None);
    }
    let catalog_name = parts[0].clone();
    let table_name = parts[parts.len() - 1].clone();
    let namespace = parts[1..parts.len() - 1].to_vec();
    let namespace = NamespaceIdent::from_vec(namespace).map_err(|error| {
        DataFusionError::Plan(format!(
            "DML target `{object_name}` has an invalid namespace: {error}"
        ))
    })?;
    let target_alias = alias.unwrap_or_else(|| table_name.clone());
    let mut scratch_selection = selection.clone();
    if !rewrite_target_refs_in_expr(&mut scratch_selection, &parts, &target_alias) {
        return Ok(None);
    }
    Ok(Some(AllowedDeleteIn {
        catalog_name,
        spec: PredicateDmlSpec {
            target: TableIdent::new(namespace, table_name),
            target_alias,
            selection_sql: crate::write::sql_text::render_for_reparse(&mut scratch_selection),
            assignments: None,
            case_insensitive: true,
            branch,
        },
    }))
}

#[allow(clippy::missing_errors_doc)]
pub fn try_allowed_update_in(statement: &Statement) -> Result<Option<AllowedDeleteIn>> {
    allowed_update_with(statement, super::is_allowed_positive_uncorrelated_in)
}

#[allow(clippy::missing_errors_doc)]
pub fn try_allowed_plain_identity_or_update(
    statement: &Statement,
) -> Result<Option<AllowedDeleteIn>> {
    if let Some(allowed) = try_allowed_plain_identity(statement)? {
        return Ok(Some(allowed));
    }
    try_allowed_plain_update(statement)
}

#[allow(clippy::missing_errors_doc)]
pub fn try_allowed_plain_update(statement: &Statement) -> Result<Option<AllowedDeleteIn>> {
    allowed_update_with(statement, is_scalar_comparison)
}

fn allowed_update_with(
    statement: &Statement,
    accepts_selection: fn(&Expr) -> bool,
) -> Result<Option<AllowedDeleteIn>> {
    super::target_scope::refuse_aliased_target_name(statement)?;
    crate::write::qualifier_capture::refuse_capture(statement)?;
    let Statement::Update(update) = statement else {
        return Ok(None);
    };
    if update.from.is_some()
        || update.returning.is_some()
        || update.output.is_some()
        || update.limit.is_some()
        || !update.order_by.is_empty()
        || !update.table.joins.is_empty()
        || update.assignments.is_empty()
    {
        return Ok(None);
    }
    let Some(selection) = update.selection.as_ref() else {
        return Ok(None);
    };
    if !accepts_selection(selection) {
        return Ok(None);
    }
    let Some((object_name, alias)) = super::update_target_and_alias(update) else {
        return Ok(None);
    };
    let (parts, branch) = split_branch_parts(&object_name_parts(object_name));
    if parts.len() < 3 {
        return Ok(None);
    }
    let catalog_name = parts[0].clone();
    let table_name = parts[parts.len() - 1].clone();
    let namespace = parts[1..parts.len() - 1].to_vec();
    let namespace = NamespaceIdent::from_vec(namespace).map_err(|error| {
        DataFusionError::Plan(format!(
            "UPDATE target `{object_name}` has an invalid namespace: {error}"
        ))
    })?;
    let target_alias = alias.unwrap_or_else(|| table_name.clone());
    let Some(assignments) = super::scalar_set_assignments(update, &parts, &target_alias) else {
        if update.assignments.iter().any(|assignment| {
            super::target_scope::rewrite_rebinds(&assignment.value, &parts, &target_alias)
        }) {
            return Err(DataFusionError::Plan(
                super::subquery_where::SET_SUBQUERY_REFUSAL.into(),
            ));
        }
        return Ok(None);
    };
    let mut scratch_selection = selection.clone();
    if !rewrite_target_refs_in_expr(&mut scratch_selection, &parts, &target_alias) {
        return Ok(None);
    }
    Ok(Some(AllowedDeleteIn {
        catalog_name,
        spec: PredicateDmlSpec {
            target: TableIdent::new(namespace, table_name),
            target_alias,
            selection_sql: crate::write::sql_text::render_for_reparse(&mut scratch_selection),
            assignments: Some(assignments),
            case_insensitive: true,
            branch,
        },
    }))
}
