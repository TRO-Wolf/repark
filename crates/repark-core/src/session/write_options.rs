use std::collections::HashMap;
use std::sync::Arc;

use datafusion::error::DataFusionError;
use datafusion::prelude::DataFrame;
use repark_common::{Error, Result};
use repark_iceberg::catalog::session_tables::{current_statement, with_statement};

use crate::dialect::{EngineContext, SqlDialect, StatementOrigin};
use crate::error_map::engine_err_for_sql;
use crate::session::ReparkSession;
use crate::session_time_zone::{TimeParserPolicyConfig, parse_time_parser_policy};

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Entry<'q> {
    verbatim_override: Option<bool>,
    original: Option<&'q str>,
}

impl Entry<'_> {
    fn built() -> Self {
        Self {
            verbatim_override: Some(false),
            original: None,
        }
    }
}

impl ReparkSession {
    #[allow(clippy::missing_errors_doc)]
    pub fn set_time_parser_policy(&self, raw: &str) -> Result<()> {
        let policy = parse_time_parser_policy(raw).map_err(|error| match error {
            DataFusionError::Configuration(message) => Error::IllegalArgument(message),
            other => Error::IllegalArgument(other.to_string()),
        })?;
        let state_lock = self.context().state_ref();
        let mut state = state_lock.write();
        let options = state.config_mut().options_mut();
        if options.extensions.get::<TimeParserPolicyConfig>().is_none() {
            options.extensions.insert(TimeParserPolicyConfig { policy });
        } else if let Some(carrier) = options.extensions.get_mut::<TimeParserPolicyConfig>() {
            carrier.policy = policy;
        }
        Ok(())
    }

    #[must_use]
    pub fn set_iceberg_session_write_conf(&self, key: &str, value: &str) -> bool {
        let state_lock = self.context().state_ref();
        let mut state = state_lock.write();
        repark_iceberg::write::apply_session_write_key(state.config_mut().options_mut(), key, value)
    }

    #[must_use]
    pub fn unset_iceberg_session_write_conf(&self, key: &str) -> bool {
        let state_lock = self.context().state_ref();
        let mut state = state_lock.write();
        repark_iceberg::write::unset_session_write_key(state.config_mut().options_mut(), key)
    }

    #[allow(clippy::missing_errors_doc)]
    pub async fn sql_with_write_options(
        &self,
        query: &str,
        options: &HashMap<String, String>,
        overwrite_intent: crate::OverwriteIntent,
        source_by_name: bool,
    ) -> Result<DataFrame> {
        let dialect = Arc::clone(&self.dialect);
        self.sql_with_write_options_inner(
            &dialect,
            query,
            options,
            overwrite_intent,
            source_by_name,
            Entry::default(),
        )
        .await
    }

    #[expect(
        clippy::missing_errors_doc,
        reason = "the errors are those of ReparkSession::sql"
    )]
    pub async fn sql_from_user(&self, query: &str, original: &str) -> Result<DataFrame> {
        let dialect = Arc::clone(&self.dialect);
        let entry = Entry {
            verbatim_override: None,
            original: Some(original),
        };
        self.sql_with_write_options_inner(
            &dialect,
            query,
            &HashMap::new(),
            crate::OverwriteIntent::Session,
            false,
            entry,
        )
        .await
    }

    #[allow(clippy::missing_errors_doc)]
    pub async fn sql_built(&self, query: &str) -> Result<DataFrame> {
        let dialect = Arc::clone(&self.dialect);
        self.sql_with_write_options_inner(
            &dialect,
            query,
            &HashMap::new(),
            crate::OverwriteIntent::Session,
            false,
            Entry::built(),
        )
        .await
    }

    #[allow(clippy::missing_errors_doc)]
    pub async fn sql_built_with_write_options(
        &self,
        query: &str,
        options: &HashMap<String, String>,
        overwrite_intent: crate::OverwriteIntent,
        source_by_name: bool,
    ) -> Result<DataFrame> {
        let dialect = Arc::clone(&self.dialect);
        self.sql_with_write_options_inner(
            &dialect,
            query,
            options,
            overwrite_intent,
            source_by_name,
            Entry::built(),
        )
        .await
    }

    pub(crate) async fn sql_with_write_options_inner(
        &self,
        dialect: &Arc<dyn SqlDialect>,
        query: &str,
        options: &HashMap<String, String>,
        overwrite_intent: crate::OverwriteIntent,
        source_by_name: bool,
        entry: Entry<'_>,
    ) -> Result<DataFrame> {
        let rewritten = if dialect.owns_minus_all_rewrite() {
            std::borrow::Cow::Borrowed(query)
        } else {
            crate::pre_execute::setop_all::minus_all_in_session_sql(self.context(), query)
        };
        let query = rewritten.as_ref();
        if let Some(frame) = super::spill::maybe_apply_runtime_set(self.context(), query)? {
            return Ok(frame);
        }
        self.trim_iceberg_caches().await;
        let catalogs = self.catalogs_snapshot();
        let read_only = self.postgres_catalog_names_snapshot();
        let mut cx = EngineContext::new_with_time_zone(
            self.context(),
            &catalogs,
            &read_only,
            self.session_time_zone().as_ref().clone(),
        );
        cx.overwrite_intent = overwrite_intent;
        cx.source_by_name = source_by_name;
        cx.verbatim_override = entry.verbatim_override;
        cx.temp_views = Some(self);
        if let Some(original) = entry.original {
            cx.origin = StatementOrigin::User;
            cx.original_text = Some(original);
        }
        let frame = dialect
            .execute_with_write_options(cx, query, options)
            .await
            .map_err(|error| engine_err_for_sql(query, error))?;
        Ok(match current_statement() {
            Some(statement) => with_statement(frame, statement),
            None => frame,
        })
    }
}
