//! Shared pre-execute sequencing for every SQL door: plan, guard, then execute.

use std::sync::Arc;

use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::TransformedResult;
use datafusion::error::{DataFusionError, Result as DfResult};
use datafusion::execution::SessionState;
use datafusion::logical_expr::{DdlStatement, Expr, LogicalPlan, Statement, WriteOp};
use datafusion::prelude::{DataFrame, SessionContext};
use datafusion::sql::parser::Statement as DfStatement;
use datafusion::sql::sqlparser::ast::Expr as SqlExpr;
use datafusion::sql::sqlparser::dialect::{Dialect, dialect_from_str};

use crate::catalog_state::CatalogRegistry;
use crate::dialect::EngineContext;
use crate::sorted_view::refuse_iceberg_create_of_tightened_ddl;

pub(crate) mod group_by_modifier;
pub(crate) mod in_list_scalar;
pub(crate) mod setop_all;
pub(crate) mod table_sample;
pub use setop_all::{
    insert_multiset_set_operations, is_multiset_set_operation, minus_all_as_except_all,
};

/// The per-statement belt: plan without executing, guard the plan, then execute it.
// No `Debug`: neither `SessionContext` nor `CatalogRegistry` implements it.
#[derive(Clone, Copy)]
pub struct PreExecute<'a> {
    ctx: &'a SessionContext,
    catalogs: &'a CatalogRegistry,
}

impl<'a> PreExecute<'a> {
    /// Build a belt over a context and the session's Iceberg catalog registry.
    #[must_use]
    pub fn new(ctx: &'a SessionContext, catalogs: &'a CatalogRegistry) -> Self {
        Self { ctx, catalogs }
    }

    /// Build a belt from the [`EngineContext`] a dialect already receives.
    #[must_use]
    pub fn from_engine_context(cx: &EngineContext<'a>) -> Self {
        Self::new(cx.ctx, cx.catalogs)
    }

    /// Plan a SQL string **without executing it**.
    /// # Errors
    /// Any parse/plan failure, verbatim; the ANSI door upgrades planner errors itself.
    pub async fn plan(&self, sql: &str) -> DfResult<LogicalPlan> {
        let state = self.ctx.state();
        if let Some(refusal) = table_sample::refuse_session_sql(&state, sql) {
            return Err(refusal);
        }
        if let Some(refusal) =
            crate::column_resolution::qualifier_capture::refuse_session_sql(&state, sql)
        {
            return Err(refusal);
        }
        let respelled =
            crate::column_resolution::qualifier_capture::respell_session_sql(&state, sql)
                .transpose()?;
        let base = respelled.as_deref().unwrap_or(sql);
        let scalar = in_list_scalar::rewrite_session_sql(&state, base).transpose()?;
        let text = scalar.as_deref().unwrap_or(base);
        let regrouped = group_by_modifier::inputs::regroup(
            self.ctx,
            text,
            state.config_options().sql_parser.dialect.as_ref(),
            None,
        )
        .await?;
        let plan = match regrouped {
            Some(regrouped) => state.create_logical_plan(&regrouped).await,
            None => state.create_logical_plan(text).await,
        }?;
        repark_iceberg::write::outer_capture::captured_text_refusal(&state, &plan, sql)
            .map_or(Ok(()), Err)?;
        Ok(plan)
    }

    pub const GROUP_BY_ALIASES_KEY: &'static str = "spark.sql.groupByAliases";
    pub const GROUP_BY_ORDINAL_KEY: &'static str = group_by_modifier::GROUP_BY_ORDINAL_KEY;

    #[must_use]
    pub fn regroup_sql(
        sql: &str,
        dialect: &dyn Dialect,
        state: &SessionState,
    ) -> Option<DfResult<String>> {
        let prepared = match Self::prepare_group_sql(sql, dialect, state) {
            Ok(text) => text,
            Err(error) => return Some(Err(error)),
        };
        group_by_modifier::regroup_sql(
            prepared.as_deref().unwrap_or(sql),
            dialect,
            group_by_modifier::Rules::of(state),
        )
        .or_else(|| prepared.map(Ok))
    }

    /// Resolve ambiguous grouping names against the input before planning Spark SQL.
    /// # Errors
    /// Returns the planning error if the statement cannot be safely rewritten.
    pub async fn regroup_with_inputs(
        ctx: &SessionContext,
        sql: &str,
        dialect_name: &str,
        case_insensitive: bool,
    ) -> DfResult<Option<String>> {
        let prepared = {
            let dialect = dialect_from_str(dialect_name).ok_or_else(|| {
                DataFusionError::Plan(format!("Unknown SQL dialect {dialect_name}"))
            })?;
            Self::prepare_group_sql(sql, dialect.as_ref(), &ctx.state_ref().read())?
        };
        let text = prepared.as_deref().unwrap_or(sql);
        Ok(
            group_by_modifier::inputs::regroup(ctx, text, dialect_name, Some(case_insensitive))
                .await?
                .or(prepared),
        )
    }

    fn prepare_group_sql(
        sql: &str,
        dialect: &dyn Dialect,
        state: &SessionState,
    ) -> DfResult<Option<String>> {
        if let Some(refusal) = table_sample::refuse_sql(sql, dialect) {
            return Err(refusal);
        }
        let respelled =
            crate::column_resolution::qualifier_capture::respell_text(sql, dialect).transpose()?;
        let base = respelled.as_deref().unwrap_or(sql);
        let scalar =
            in_list_scalar::rewrite_sql(base, dialect, in_list_scalar::ansi(state)).transpose()?;
        Ok(scalar.or(respelled))
    }

    #[must_use]
    pub fn regroup_expr(expr: &mut SqlExpr, state: &SessionState) -> Option<DataFusionError> {
        table_sample::refuse_expr(expr)
            .or_else(|| in_list_scalar::rewrite_expr(expr, in_list_scalar::ansi(state)))
            .or_else(|| group_by_modifier::regroup_expr(expr, group_by_modifier::Rules::of(state)))
    }

    #[must_use]
    pub fn regroup_parsed(
        statement: &mut DfStatement,
        state: &SessionState,
    ) -> Option<DataFusionError> {
        table_sample::refuse_parsed(statement)
            .or_else(|| crate::column_resolution::qualifier_capture::respell_parsed(statement))
            .or_else(|| in_list_scalar::rewrite_parsed(statement, in_list_scalar::ansi(state)))
            .or_else(|| {
                group_by_modifier::regroup_parsed(statement, group_by_modifier::Rules::of(state))
            })
    }

    #[must_use]
    pub fn regroup_fragment(
        statement: &mut DfStatement,
        state: &SessionState,
    ) -> Option<DataFusionError> {
        in_list_scalar::refuse_fragment(statement)
            .or_else(|| Self::regroup_parsed(statement, state))
    }

    pub fn set_group_by_aliases(options: &mut ConfigOptions, enabled: bool) {
        group_by_modifier::set_group_by_aliases(options, enabled);
    }

    pub fn set_group_by_ordinal(options: &mut ConfigOptions, enabled: bool) {
        group_by_modifier::set_group_by_ordinal(options, enabled);
    }

    #[must_use]
    pub fn parse_group_by_ordinal(raw: &str) -> Option<bool> {
        group_by_modifier::parse_group_by_ordinal(raw)
    }

    /// Apply every pre-execute refusal to a planned statement before execution.
    /// # Errors
    /// [`DataFusionError::Plan`] carrying the refusal message.
    pub fn guard(&self, plan: &LogicalPlan) -> DfResult<()> {
        refuse_iceberg_create_of_tightened_ddl(plan, self.ctx, self.catalogs)
            .map_err(|error| DataFusionError::Plan(error.to_string()))?;
        refuse_update_from_subquery(plan)?;
        crate::named_sources::refuse_source_ddl(plan, self.ctx, self.catalogs)?;
        refuse_unanalyzed_prepare(plan, self.ctx)
    }

    /// Execute an already-guarded plan.
    /// # Errors
    /// Any execution failure.
    pub async fn execute(&self, plan: LogicalPlan) -> DfResult<DataFrame> {
        let plan = prepare_offlist_scalar_subqueries(plan)?;
        self.ctx.execute_logical_plan(plan).await
    }

    /// The whole belt for a door with no door-specific plan-time work: plan → guard → execute.
    /// # Errors
    /// The plan error, the guard's [`DataFusionError::Plan`] refusal, or the execution error.
    pub async fn run(&self, sql: &str) -> DfResult<DataFrame> {
        let plan = self.plan(sql).await?;
        self.guard(&plan)?;
        self.execute(plan).await
    }
}

const UPDATE_SUBQUERY_REFUSAL: &str = "UPDATE with SET column = (SELECT ...) is not \
     supported on this statement: RePark cannot write the subquery value here, so it refuses \
     before any write.";

fn refuse_update_from_subquery(plan: &LogicalPlan) -> DfResult<()> {
    let LogicalPlan::Dml(dml) = plan else {
        return Ok(());
    };
    if !matches!(dml.op, WriteOp::Update) {
        return Ok(());
    }
    let LogicalPlan::Projection(projection) = dml.input.as_ref() else {
        return Ok(());
    };
    if projection.expr.iter().any(assigns_a_subquery) {
        return Err(DataFusionError::Plan(UPDATE_SUBQUERY_REFUSAL.to_string()));
    }
    Ok(())
}

fn assigns_a_subquery(expr: &Expr) -> bool {
    expr.contains_scalar_subquery()
}

fn refuse_unanalyzed_prepare(plan: &LogicalPlan, ctx: &SessionContext) -> DfResult<()> {
    let LogicalPlan::Statement(Statement::Prepare(prepare)) = plan else {
        return Ok(());
    };
    let state = ctx.state();
    state.analyzer().execute_and_check(
        prepare.input.as_ref().clone(),
        state.config_options(),
        |_, _| {},
    )?;
    Ok(())
}

fn prepare_offlist_scalar_subqueries(plan: LogicalPlan) -> DfResult<LogicalPlan> {
    match plan {
        LogicalPlan::Statement(Statement::Prepare(mut prepare)) => {
            let wrapped =
                crate::session::scalar_nullable::wrap_plan(Arc::unwrap_or_clone(prepare.input))
                    .data()?;
            prepare.input = Arc::new(wrapped);
            Ok(LogicalPlan::Statement(Statement::Prepare(prepare)))
        }
        LogicalPlan::Ddl(DdlStatement::CreateView(mut view)) => {
            let wrapped =
                crate::session::scalar_nullable::wrap_plan(Arc::unwrap_or_clone(view.input))
                    .data()?;
            view.input = Arc::new(wrapped);
            Ok(LogicalPlan::Ddl(DdlStatement::CreateView(view)))
        }
        other => Ok(other),
    }
}

#[cfg(test)]
mod tests;
