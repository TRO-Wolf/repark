use std::ops::ControlFlow;

use datafusion::common::{DFSchema, TableReference};
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::Expr;
use datafusion::sql::sqlparser::ast::{Expr as SqlExpr, Visit, Visitor};
use datafusion::sql::sqlparser::dialect::GenericDialect;
use datafusion::sql::sqlparser::parser::Parser;

const CARD: &str = "QUALIFIER-ALIAS-STRUCT-PATH-1";

fn reference(parts: &[String]) -> Option<TableReference> {
    match parts {
        [table] => Some(TableReference::bare(table.as_str())),
        [schema, table] => Some(TableReference::partial(schema.as_str(), table.as_str())),
        [catalog, schema, table] => Some(TableReference::full(
            catalog.as_str(),
            schema.as_str(),
            table.as_str(),
        )),
        _ => None,
    }
}

fn width(reference: &TableReference) -> usize {
    match reference {
        TableReference::Bare { .. } => 1,
        TableReference::Partial { .. } => 2,
        TableReference::Full { .. } => 3,
    }
}

fn captured(schema: &DFSchema, parts: &[String]) -> bool {
    let reach = parts.len().saturating_sub(1).min(3);
    for written in (2..=reach).rev() {
        let (Some(qualifier), Some(name)) =
            (parts.get(..written).and_then(reference), parts.get(written))
        else {
            continue;
        };
        let Ok((Some(found), _)) = schema.qualified_field_with_name(Some(&qualifier), name)
        else {
            continue;
        };
        if width(found) >= written {
            return false;
        }
        let head = parts.get(..written - 1).and_then(reference);
        return parts.get(written - 1).is_some_and(|column| {
            schema
                .qualified_field_with_name(head.as_ref(), column)
                .is_ok()
        });
    }
    false
}

fn refusal(parts: &[String]) -> DataFusionError {
    DataFusionError::Plan(format!(
        "The column name {} is refused: a later part of it is also the alias of a DataFrame in \
         this plan, so RePark would read that DataFrame's column where Spark reads the nested \
         field of the column the name starts with ({CARD})",
        parts.join(".")
    ))
}

pub(crate) fn refuse_columns(expr: &Expr, schema: &DFSchema) -> Result<()> {
    for column in expr.column_refs() {
        if let Some(relation) = &column.relation {
            let mut parts = relation.to_vec();
            parts.push(column.name.clone());
            if captured(schema, &parts) {
                return Err(refusal(&parts));
            }
        }
    }
    Ok(())
}

struct Names<'a> {
    schema: &'a DFSchema,
}

impl Visitor for Names<'_> {
    type Break = Vec<String>;

    fn pre_visit_expr(&mut self, expr: &SqlExpr) -> ControlFlow<Self::Break> {
        if let SqlExpr::CompoundIdentifier(idents) = expr {
            let parts: Vec<String> = idents.iter().map(|ident| ident.value.clone()).collect();
            if captured(self.schema, &parts) {
                return ControlFlow::Break(parts);
            }
        }
        ControlFlow::Continue(())
    }
}

pub(crate) fn refuse_text(predicate: &str, schema: &DFSchema) -> Result<()> {
    let Ok(expr) = Parser::new(&GenericDialect {})
        .try_with_sql(predicate)
        .and_then(|mut parser| parser.parse_expr())
    else {
        return Ok(());
    };
    match expr.visit(&mut Names { schema }) {
        ControlFlow::Break(parts) => Err(refusal(&parts)),
        ControlFlow::Continue(()) => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::datatypes::{DataType, Field, Fields};
    use datafusion::common::Column;

    use super::*;

    fn joined() -> DFSchema {
        let structured = DataType::Struct(Fields::from(vec![
            Field::new("x", DataType::Int32, true),
            Field::new("y", DataType::Int32, true),
        ]));
        DFSchema::new_with_metadata(
            vec![
                (
                    Some(TableReference::bare("t")),
                    Arc::new(Field::new("id", DataType::Int32, true)),
                ),
                (
                    Some(TableReference::bare("t")),
                    Arc::new(Field::new("a", structured, true)),
                ),
                (
                    Some(TableReference::bare("a")),
                    Arc::new(Field::new("x", DataType::Int32, true)),
                ),
                (
                    Some(TableReference::bare("a")),
                    Arc::new(Field::new("y", DataType::Int32, true)),
                ),
            ],
            std::collections::HashMap::new(),
        )
        .unwrap()
    }

    #[test]
    fn a_struct_path_through_a_dataframe_alias_is_refused() {
        let schema = joined();
        let column = Expr::Column(Column::from_qualified_name_ignore_case("t.a.y"));
        assert!(
            refuse_columns(&column, &schema).is_err_and(|error| error.to_string().contains(CARD))
        );
        assert!(
            refuse_text("t.a.y > 10", &schema).is_err_and(|error| error.to_string().contains(CARD))
        );
        for written in ["a.y", "t.id", "a.x = t.id"] {
            let column = Expr::Column(Column::from_qualified_name_ignore_case(written));
            assert!(refuse_columns(&column, &schema).is_ok(), "{written}");
            assert!(refuse_text(written, &schema).is_ok(), "{written}");
        }
    }
}
