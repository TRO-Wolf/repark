use std::sync::Arc;

use datafusion::execution::config::SessionConfig;
use datafusion::prelude::SessionContext;
use iceberg_datafusion::physical_plan::CommitWhenNothingChanges;

#[must_use]
pub fn with_spark_empty_commits(config: SessionConfig) -> SessionConfig {
    config.with_extension(Arc::new(CommitWhenNothingChanges))
}

pub(crate) fn commits_when_nothing_changes(ctx: &SessionContext) -> bool {
    ctx.state()
        .config()
        .get_extension::<CommitWhenNothingChanges>()
        .is_some()
}
