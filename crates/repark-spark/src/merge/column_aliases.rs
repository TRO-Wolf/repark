use datafusion::error::{DataFusionError, Result};
use datafusion::sql::sqlparser::ast::{Merge, TableFactor};
use datafusion::sql::sqlparser::parser::ParserError;
use repark_error::{Condition, Error};

pub(crate) fn refuse_unsupported_merge(merge: &Merge) -> Result<()> {
    if merge.output.is_some() {
        return Err(DataFusionError::NotImplemented(
            "MERGE OUTPUT/RETURNING clauses are not supported".to_string(),
        ));
    }
    refuse_column_aliases("MERGE", &merge.table)?;
    refuse_column_aliases("MERGE", &merge.source)
}

pub(crate) fn refuse_column_aliases(operation: &str, factor: &TableFactor) -> Result<()> {
    let alias = match factor {
        TableFactor::Table { alias, .. } | TableFactor::Derived { alias, .. } => alias.as_ref(),
        _ => None,
    };
    if alias.is_none_or(|alias| alias.columns.is_empty()) {
        return Ok(());
    }
    let refusal = Error::new(Condition::ColumnAliasesNotAllowed, [("op", operation)])
        .map_err(|error| DataFusionError::Internal(error.to_string()))?;
    Err(DataFusionError::SQL(
        Box::new(ParserError::ParserError(refusal.message())),
        None,
    ))
}
