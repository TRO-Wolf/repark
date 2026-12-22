use datafusion::error::Result;
use iceberg::table::Table;

use crate::catalog::iceberg_to_datafusion;

#[allow(clippy::missing_errors_doc)]
pub async fn write_or_discard<T, F>(table: Table, write: impl FnOnce(Table) -> F) -> Result<T>
where
    F: Future<Output = Result<T>>,
{
    let (table, attempt) = table.begin_write().map_err(iceberg_to_datafusion)?;
    let outcome = Box::pin(write(table)).await;
    attempt.finish(outcome).await
}
