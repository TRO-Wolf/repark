//! SQL dialect seam for plugging a statement front end into [`ReparkSession::sql`].

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::logical_expr::planner::TypePlanner;
use datafusion::optimizer::AnalyzerRule;
use datafusion::prelude::{DataFrame, SessionContext};
use datafusion::sql::parser::Statement as DFStatement;

use crate::catalog_state::CatalogRegistry;
use crate::session_time_zone::SessionTimeZone;

/// Everything a [`SqlDialect`] receives for one statement execution.
#[non_exhaustive]
pub struct EngineContext<'a> {
    /// The DataFusion context this statement plans and executes against.
    pub ctx: &'a SessionContext,
    /// Per-query snapshot of the session's Iceberg catalog registry.
    pub catalogs: &'a CatalogRegistry,
    /// Read-only (postgres) catalog names for the P11 DML direction-notes.
    pub read_only: &'a HashSet<String>,
    pub overwrite_intent: crate::OverwriteIntent,
    pub source_by_name: bool,
    pub session_time_zone: SessionTimeZone,
    pub temp_views: Option<&'a dyn TempViewSession>,
    pub verbatim_override: Option<bool>,
    pub origin: StatementOrigin,
    pub original_text: Option<&'a str>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum StatementOrigin {
    User,
    #[default]
    Plumbing,
}

#[allow(clippy::missing_errors_doc)]
pub trait TempViewSession: Send + Sync {
    fn create_or_replace_temp_view_from(
        &self,
        name: &str,
        frame: &DataFrame,
    ) -> repark_common::Result<()>;

    fn resolve_temp_view_home_ref(&self, name: &str) -> repark_common::Result<Option<Vec<String>>>;

    fn temp_view_home(&self) -> repark_common::Result<Vec<String>>;

    fn list_temp_view_names(&self) -> repark_common::Result<Vec<String>>;

    fn drop_temp_view(&self, name: &str) -> repark_common::Result<bool>;

    fn temp_view_target_ref(&self, name: &str) -> repark_common::Result<Vec<String>> {
        let mut home = self.temp_view_home()?;
        home.push(crate::temp_view::legacy_temp_view_segment(name));
        Ok(home)
    }
}

impl<'a> EngineContext<'a> {
    /// Assemble a context from its session references.
    #[must_use]
    pub fn new(
        ctx: &'a SessionContext,
        catalogs: &'a CatalogRegistry,
        read_only: &'a HashSet<String>,
    ) -> Self {
        Self::new_with_time_zone(ctx, catalogs, read_only, SessionTimeZone::default())
    }

    #[must_use]
    pub fn new_with_time_zone(
        ctx: &'a SessionContext,
        catalogs: &'a CatalogRegistry,
        read_only: &'a HashSet<String>,
        session_time_zone: SessionTimeZone,
    ) -> Self {
        Self {
            ctx,
            catalogs,
            read_only,
            overwrite_intent: crate::OverwriteIntent::Session,
            source_by_name: false,
            session_time_zone,
            temp_views: None,
            verbatim_override: None,
            origin: StatementOrigin::Plumbing,
            original_text: None,
        }
    }
}

/// A statement front end that parses, routes, and executes one SQL string.
// ?Send: rustc 1.96 HRTB rejects the default Send future once CatalogRegistry is in the graph.
#[async_trait(?Send)]
pub trait SqlDialect: Send + Sync {
    /// Execute one SQL statement against the engine context.
    /// # Errors
    /// # Errors Any parse / plan / execution failure as a [`datafusion::error::DataFusionError`].
    async fn execute(
        &self,
        cx: EngineContext<'_>,
        query: &str,
    ) -> datafusion::error::Result<DataFrame>;

    #[allow(clippy::missing_errors_doc)]
    async fn execute_with_write_options(
        &self,
        cx: EngineContext<'_>,
        query: &str,
        options: &HashMap<String, String>,
    ) -> datafusion::error::Result<DataFrame> {
        if !options.is_empty() {
            return Err(datafusion::error::DataFusionError::Plan(format!(
                "write options are not supported on this SQL door ({} option(s) refused)",
                options.len()
            )));
        }
        self.execute(cx, query).await
    }

    /// Install dialect-owned hooks on the freshly built [`SessionContext`].
    fn on_session_built(&self, ctx: &SessionContext) {
        let _ = ctx;
    }

    fn type_planner(&self) -> Option<Arc<dyn TypePlanner>> {
        None
    }

    fn temp_view_name_rule(
        &self,
        options: &datafusion::common::config::ConfigOptions,
    ) -> Option<repark_common::names::NameRule> {
        let _ = options;
        None
    }

    fn owns_minus_all_rewrite(&self) -> bool {
        false
    }

    #[allow(clippy::missing_errors_doc)]
    fn configure_analyzer_rules(
        &self,
        rules: Vec<Arc<dyn AnalyzerRule + Send + Sync>>,
    ) -> datafusion::error::Result<Vec<Arc<dyn AnalyzerRule + Send + Sync>>> {
        Ok(rules)
    }
}

/// The default dialect, using plain `SessionContext::sql`.
#[derive(Debug, Clone, Copy, Default)]
pub struct DataFusionDialect;

#[async_trait(?Send)]
impl SqlDialect for DataFusionDialect {
    async fn execute(
        &self,
        cx: EngineContext<'_>,
        query: &str,
    ) -> datafusion::error::Result<DataFrame> {
        // Keep the native door's plan → guard → execute ordering.
        let belt = crate::PreExecute::from_engine_context(&cx);
        let plan = belt.plan(query).await?;
        refuse_dml_subquery_where(cx.ctx, query)?;
        belt.guard(&plan)?;
        belt.execute(plan).await
    }
}

fn refuse_dml_subquery_where(ctx: &SessionContext, query: &str) -> datafusion::error::Result<()> {
    let state = ctx.state();
    let dialect = state.config_options().sql_parser.dialect;
    let Ok(parsed) = state.sql_to_statement(query, &dialect) else {
        return Ok(());
    };
    repark_iceberg::write::statement_writes::refuse_wrapped_write(&parsed)?;
    let mut wrapped = &parsed;
    while let DFStatement::Explain(explain) = wrapped {
        if !explain.analyze {
            return Ok(());
        }
        wrapped = explain.statement.as_ref();
    }
    let DFStatement::Statement(statement) = wrapped else {
        return Ok(());
    };
    for write in repark_iceberg::write::statement_writes::executed_writes(statement) {
        repark_iceberg::write::predicate_dml::subquery_where::refuse_dml_subquery_predicate(
            &write, false,
        )?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
