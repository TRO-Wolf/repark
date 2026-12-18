use std::ops::ControlFlow;

use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::error::DataFusionError;
use datafusion::execution::SessionState;
use datafusion::logical_expr::{Expr, LogicalPlan};
use datafusion::sql::parser::Statement as DfStatement;
use datafusion::sql::sqlparser::ast::{Expr as SqlExpr, Ident, Statement, Visit, Visitor};

pub const CARD: &str = "SUBQUERY-SOURCE-COLUMN-CASE-1";

#[must_use]
pub fn twin_bound_outer_names(plan: &LogicalPlan) -> Vec<String> {
    let mut names: Vec<String> = Vec::new();
    let _ = plan.apply_with_subqueries(|node| {
        if let LogicalPlan::Subquery(subquery) = node {
            let own = own_fields(&subquery.subquery);
            for reference in &subquery.outer_ref_columns {
                if let Expr::OuterReferenceColumn(_, column) = reference
                    && has_case_twin(&own, &column.name)
                    && !names.contains(&column.name)
                {
                    names.push(column.name.clone());
                }
            }
        }
        Ok(TreeNodeRecursion::Continue)
    });
    names
}

#[must_use]
pub fn captured_names(plan: &LogicalPlan, statement: &Statement) -> Vec<String> {
    let mut names = twin_bound_outer_names(plan);
    if names.is_empty() {
        return names;
    }
    let mut bare = InnerBareNames {
        depth: 0,
        names: Vec::new(),
    };
    let _ = statement.visit(&mut bare);
    names.retain(|name| bare.names.contains(name));
    names
}

#[must_use]
pub fn captured_refusal(plan: &LogicalPlan, statement: &Statement) -> Option<DataFusionError> {
    let names = captured_names(plan, statement);
    if names.is_empty() {
        return None;
    }
    Some(refusal(&names))
}

#[must_use]
pub fn captured_text_refusal(
    state: &SessionState,
    plan: &LogicalPlan,
    sql: &str,
) -> Option<DataFusionError> {
    let names = twin_bound_outer_names(plan);
    if names.is_empty() {
        return None;
    }
    let dialect = state.config().options().sql_parser.dialect;
    match state.sql_to_statement(sql, &dialect) {
        Ok(DfStatement::Statement(statement)) => captured_refusal(plan, &statement),
        _ => Some(refusal(&names)),
    }
}

#[must_use]
pub fn refusal(names: &[String]) -> DataFusionError {
    DataFusionError::Plan(format!(
        "An unqualified column name inside a subquery is refused when the subquery's own table has \
         a column that differs from it only in letter case and RePark would bind the name to the \
         outer query's column instead ({names}). Spark binds it to the subquery's own column; write \
         the subquery's column name with the table's spelling, or qualify it ({CARD})",
        names = names.join(", "),
    ))
}

#[must_use]
pub fn is_refusal(error: &DataFusionError) -> bool {
    error.to_string().contains(CARD)
}

fn own_fields(plan: &LogicalPlan) -> Vec<String> {
    let mut fields = Vec::new();
    let _ = plan.apply(|node| {
        if matches!(
            node,
            LogicalPlan::TableScan(_) | LogicalPlan::SubqueryAlias(_) | LogicalPlan::Values(_)
        ) {
            fields.extend(
                node.schema()
                    .fields()
                    .iter()
                    .map(|field| field.name().clone()),
            );
            return Ok(TreeNodeRecursion::Jump);
        }
        Ok(TreeNodeRecursion::Continue)
    });
    fields
}

fn has_case_twin(fields: &[String], name: &str) -> bool {
    let folded = name.to_lowercase();
    !fields.iter().any(|field| field == name)
        && fields.iter().any(|field| field.to_lowercase() == folded)
}

fn is_expression_subquery(expr: &SqlExpr) -> bool {
    matches!(
        expr,
        SqlExpr::Subquery(_) | SqlExpr::InSubquery { .. } | SqlExpr::Exists { .. }
    )
}

fn planned_spelling(ident: &Ident) -> String {
    if ident.quote_style.is_some() {
        ident.value.clone()
    } else {
        ident.value.to_lowercase()
    }
}

struct InnerBareNames {
    depth: usize,
    names: Vec<String>,
}

impl Visitor for InnerBareNames {
    type Break = ();

    fn pre_visit_expr(&mut self, expr: &SqlExpr) -> ControlFlow<()> {
        if is_expression_subquery(expr) {
            self.depth += 1;
        }
        if self.depth > 0
            && let SqlExpr::Identifier(ident) = expr
        {
            self.names.push(planned_spelling(ident));
        }
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, expr: &SqlExpr) -> ControlFlow<()> {
        if is_expression_subquery(expr) {
            self.depth = self.depth.saturating_sub(1);
        }
        ControlFlow::Continue(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::sync::Arc;

    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::datasource::MemTable;
    use datafusion::prelude::SessionContext;

    fn context() -> SessionContext {
        let ctx = SessionContext::new();
        for (name, columns) in [("t", ["k", "v"]), ("u", ["K", "X"]), ("s", ["x", "y"])] {
            let schema = Arc::new(Schema::new(
                columns
                    .iter()
                    .map(|column| Field::new(*column, DataType::Int32, true))
                    .collect::<Vec<_>>(),
            ));
            let table = MemTable::try_new(schema, vec![vec![]]).unwrap();
            ctx.register_table(name, Arc::new(table)).unwrap();
        }
        ctx
    }

    async fn captured(sql: &str) -> Vec<String> {
        let ctx = context();
        let state = ctx.state();
        let plan = state.create_logical_plan(sql).await.unwrap();
        let dialect = state.config().options().sql_parser.dialect;
        let DfStatement::Statement(statement) = state.sql_to_statement(sql, &dialect).unwrap()
        else {
            panic!("not a statement");
        };
        captured_names(&plan, &statement)
    }

    #[tokio::test]
    async fn an_upper_case_name_lowered_onto_the_outer_column_is_captured() {
        for sql in [
            "SELECT k FROM t WHERE EXISTS (SELECT 1 FROM u WHERE K = 2)",
            "SELECT k FROM t WHERE NOT EXISTS (SELECT 1 FROM u WHERE K = 2)",
            "SELECT k FROM t WHERE k IN (SELECT 1 FROM u WHERE K = 2)",
            "SELECT k, (SELECT max(1) FROM u WHERE K = 2) AS m FROM t",
            "SELECT k FROM t WHERE EXISTS (SELECT 1 FROM u WHERE k = 2)",
            "SELECT k FROM t WHERE EXISTS (SELECT 1 FROM u WHERE K = t.k)",
            "SELECT k FROM t WHERE EXISTS (SELECT 1 FROM s WHERE EXISTS (SELECT 1 FROM u WHERE K = 2))",
        ] {
            assert_eq!(captured(sql).await, vec!["k".to_string()], "{sql}");
        }
    }

    #[tokio::test]
    async fn qualified_quoted_and_twinless_names_are_not_captured() {
        for sql in [
            "SELECT k FROM t WHERE EXISTS (SELECT 1 FROM u WHERE \"K\" = 2)",
            "SELECT k FROM t WHERE EXISTS (SELECT 1 FROM u WHERE \"X\" = t.k)",
            "SELECT k FROM t WHERE EXISTS (SELECT 1 FROM s WHERE x = 2 AND K = 2)",
            "SELECT k FROM t WHERE EXISTS (SELECT 1 FROM s WHERE x = k)",
            "SELECT k FROM t WHERE k = 2",
            "SELECT \"X\" FROM u WHERE EXISTS (SELECT 1 FROM t WHERE k = 2)",
        ] {
            assert!(captured(sql).await.is_empty(), "{sql}");
        }
    }

    #[tokio::test]
    async fn a_quoted_lower_case_name_bound_outside_is_captured() {
        assert_eq!(
            captured("SELECT k FROM t WHERE EXISTS (SELECT 1 FROM u WHERE \"k\" = 2)").await,
            vec!["k".to_string()]
        );
    }

    #[test]
    fn the_refusal_names_its_card_and_columns() {
        let error = refusal(&["k".to_string()]);
        assert!(is_refusal(&error));
        assert!(error.to_string().contains("(k)"));
    }
}
