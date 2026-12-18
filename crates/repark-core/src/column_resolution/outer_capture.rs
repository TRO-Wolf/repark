use datafusion::error::Result;
use datafusion::execution::SessionState;
use datafusion::logical_expr::LogicalPlan;
use datafusion::sql::sqlparser::ast::Statement;
use repark_iceberg::write::outer_capture::{captured_names, captured_refusal, refusal};

use super::{WrittenRefs, ambiguity, boxed_finish, catalog_fields, fold, struct_fields};

pub(super) fn captures(plan: &LogicalPlan, statement: &Statement) -> bool {
    !captured_names(plan, statement).is_empty()
}

pub(super) fn refuse(plan: &LogicalPlan, statement: &Statement) -> Result<()> {
    captured_refusal(plan, statement).map_or(Ok(()), Err)
}

pub(super) async fn fold_away(
    state: &SessionState,
    inner: &mut Box<Statement>,
    plan: &LogicalPlan,
    written: &WrittenRefs,
) -> Result<LogicalPlan> {
    let names = captured_names(plan, inner);
    let known = fold::Known::with_tables(catalog_fields(state, inner).await);
    if !fold::fold_statement(inner, &known, written)? {
        return Err(refusal(&names));
    }
    let Ok(folded) = state
        .statement_to_plan(datafusion::sql::parser::Statement::Statement(inner.clone()))
        .await
    else {
        return Err(refusal(&names));
    };
    refuse(&folded, inner)?;
    Ok(folded)
}

pub(super) async fn refold(
    state: &SessionState,
    original: Box<Statement>,
    mut inner: Box<Statement>,
    plan: &LogicalPlan,
    written: &WrittenRefs,
) -> Result<LogicalPlan> {
    let folded = fold_away(state, &mut inner, plan, written).await?;
    ambiguity::audit_plan_for_ambiguity(&folded, written)?;
    struct_fields::refuse_ambiguous_struct_fields(&folded, written)?;
    boxed_finish(state, original, inner, folded).await
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use datafusion::arrow::array::{Int32Array, RecordBatch};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::catalog::{MemorySchemaProvider, SchemaProvider, TableProvider};
    use datafusion::datasource::MemTable;
    use datafusion::error::DataFusionError;
    use datafusion::prelude::SessionContext;
    use repark_iceberg::write::outer_capture::is_refusal;

    use crate::column_resolution::plan_statement_with_column_repair;

    #[derive(Debug)]
    struct Counting {
        inner: Arc<MemorySchemaProvider>,
        lookups: Arc<AtomicUsize>,
    }

    #[async_trait::async_trait]
    impl SchemaProvider for Counting {
        fn table_names(&self) -> Vec<String> {
            self.inner.table_names()
        }

        async fn table(&self, name: &str) -> Result<Option<Arc<dyn TableProvider>>> {
            self.lookups.fetch_add(1, Ordering::SeqCst);
            self.inner.table(name).await
        }

        fn table_exist(&self, name: &str) -> bool {
            self.inner.table_exist(name)
        }
    }

    fn table(columns: &[&str], rows: &[&[i32]]) -> Arc<MemTable> {
        let schema = Arc::new(Schema::new(
            columns
                .iter()
                .map(|column| Field::new(*column, DataType::Int32, true))
                .collect::<Vec<_>>(),
        ));
        let arrays = (0..columns.len())
            .map(|index| {
                Arc::new(Int32Array::from(
                    rows.iter().map(|row| row[index]).collect::<Vec<_>>(),
                )) as _
            })
            .collect();
        let batch = RecordBatch::try_new(schema.clone(), arrays).unwrap();
        Arc::new(MemTable::try_new(schema, vec![vec![batch]]).unwrap())
    }

    fn counted_context() -> (SessionContext, Arc<AtomicUsize>) {
        let ctx = SessionContext::new();
        let inner = Arc::new(MemorySchemaProvider::new());
        let tables = [
            ("t", table(&["k", "v"], &[&[1, 1], &[2, 2], &[3, 3]])),
            ("u", table(&["K", "X"], &[&[2, 20], &[5, 50]])),
            ("s", table(&["x"], &[&[2]])),
            ("w", table(&["k", "K"], &[&[7, 2]])),
        ];
        for (name, provider) in tables {
            inner.register_table(name.to_string(), provider).unwrap();
        }
        let lookups = Arc::new(AtomicUsize::new(0));
        let counting = Counting {
            inner,
            lookups: lookups.clone(),
        };
        ctx.catalog("datafusion")
            .unwrap()
            .register_schema("public", Arc::new(counting))
            .unwrap();
        (ctx, lookups)
    }

    fn parse(ctx: &SessionContext, sql: &str) -> datafusion::sql::parser::Statement {
        let state = ctx.state();
        let dialect = state.config().options().sql_parser.dialect;
        state.sql_to_statement(sql, &dialect).unwrap()
    }

    async fn repaired(
        ctx: &SessionContext,
        sql: &str,
        case_insensitive: bool,
    ) -> Result<LogicalPlan> {
        plan_statement_with_column_repair(&ctx.state(), parse(ctx, sql), case_insensitive).await
    }

    async fn first_column(ctx: &SessionContext, plan: LogicalPlan) -> Vec<i32> {
        let batches = ctx
            .execute_logical_plan(plan)
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let mut values = batches
            .iter()
            .flat_map(|batch| {
                let column = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap();
                column.iter().flatten().collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        values.sort_unstable();
        values
    }

    async fn passes(ctx: &SessionContext, lookups: &AtomicUsize, sql: &str) -> (usize, usize) {
        lookups.store(0, Ordering::SeqCst);
        let expected = ctx
            .state()
            .statement_to_plan(parse(ctx, sql))
            .await
            .unwrap();
        let once = lookups.swap(0, Ordering::SeqCst);
        let actual = repaired(ctx, sql, true).await.unwrap();
        let taken = lookups.load(Ordering::SeqCst);
        assert_eq!(
            expected.display_indent_schema().to_string(),
            actual.display_indent_schema().to_string(),
            "{sql}"
        );
        (once, taken)
    }

    #[tokio::test]
    async fn a_statement_with_no_case_twin_takes_one_planning_pass() {
        let (ctx, lookups) = counted_context();
        for sql in [
            "SELECT k FROM t WHERE k = 2",
            "SELECT \"K\", \"X\" FROM u WHERE \"X\" > 10",
            "SELECT k FROM t WHERE EXISTS (SELECT 1 FROM s WHERE x = 2)",
            "SELECT k FROM t WHERE EXISTS (SELECT 1 FROM s WHERE x = 2 AND K = 2)",
            "SELECT k FROM t WHERE EXISTS (SELECT 1 FROM u WHERE \"X\" = t.k)",
            "SELECT k FROM t WHERE EXISTS (SELECT 1 FROM u WHERE \"K\" = 2)",
        ] {
            let (once, taken) = passes(&ctx, &lookups, sql).await;
            assert!(once > 0, "{sql}");
            assert_eq!(once, taken, "{sql}");
        }
        let both = "SELECT k FROM t WHERE EXISTS (SELECT 1 FROM w WHERE K = 2)";
        lookups.store(0, Ordering::SeqCst);
        let _ = ctx
            .state()
            .statement_to_plan(parse(&ctx, both))
            .await
            .unwrap();
        let once = lookups.swap(0, Ordering::SeqCst);
        let error = repaired(&ctx, both, true).await.unwrap_err().to_string();
        assert!(error.contains("AMBIGUOUS_REFERENCE"), "{error}");
        assert_eq!(lookups.load(Ordering::SeqCst), once);
    }

    #[tokio::test]
    async fn an_upper_case_name_captured_by_the_outer_table_binds_the_subquery_column() {
        let (ctx, lookups) = counted_context();
        let cases: [(&str, &[i32]); 6] = [
            (
                "SELECT k FROM t WHERE EXISTS (SELECT 1 FROM u WHERE K = 2)",
                &[1, 2, 3],
            ),
            (
                "SELECT k FROM t WHERE EXISTS (SELECT 1 FROM u WHERE K = 7)",
                &[],
            ),
            (
                "SELECT k FROM t WHERE NOT EXISTS (SELECT 1 FROM u WHERE K = 5)",
                &[],
            ),
            (
                "SELECT k FROM t WHERE EXISTS (SELECT 1 FROM u WHERE K = t.k)",
                &[2],
            ),
            (
                "SELECT k FROM t WHERE EXISTS (SELECT 1 FROM u WHERE k = 5)",
                &[1, 2, 3],
            ),
            (
                "SELECT k FROM t WHERE k IN (SELECT 2 FROM u WHERE K = 5)",
                &[2],
            ),
        ];
        for (sql, rows) in cases {
            lookups.store(0, Ordering::SeqCst);
            let _ = ctx
                .state()
                .statement_to_plan(parse(&ctx, sql))
                .await
                .unwrap();
            let once = lookups.swap(0, Ordering::SeqCst);
            let plan = repaired(&ctx, sql, true).await.unwrap();
            assert!(lookups.load(Ordering::SeqCst) > once, "{sql}");
            assert_eq!(first_column(&ctx, plan).await, rows.to_vec(), "{sql}");
        }
    }

    #[tokio::test]
    async fn a_case_sensitive_session_binds_each_spelling_as_written() {
        let (ctx, _) = counted_context();
        let cases: [(&str, &[i32]); 2] = [
            (
                "SELECT k FROM t WHERE EXISTS (SELECT 1 FROM u WHERE K = 2)",
                &[1, 2, 3],
            ),
            (
                "SELECT k FROM t WHERE EXISTS (SELECT 1 FROM u WHERE k = 2)",
                &[2],
            ),
        ];
        for (sql, rows) in cases {
            let plan = repaired(&ctx, sql, false).await.unwrap();
            assert_eq!(first_column(&ctx, plan).await, rows.to_vec(), "{sql}");
        }
    }

    #[tokio::test]
    async fn a_capture_left_after_the_fold_is_refused() {
        let (ctx, _) = counted_context();
        let sql = "SELECT k FROM t WHERE EXISTS (SELECT 1 FROM u WHERE K = 2)";
        let plan = ctx
            .state()
            .statement_to_plan(parse(&ctx, sql))
            .await
            .unwrap();
        let datafusion::sql::parser::Statement::Statement(statement) = parse(&ctx, sql) else {
            panic!("not a statement");
        };
        assert!(captures(&plan, &statement));
        let error: DataFusionError = refuse(&plan, &statement).unwrap_err();
        assert!(is_refusal(&error), "{error}");
    }

    #[tokio::test]
    async fn the_native_door_refuses_a_capture_and_plans_the_rest_as_datafusion_does() {
        let (ctx, _) = counted_context();
        let catalogs = crate::catalog_state::CatalogRegistry::new();
        let belt = crate::PreExecute::new(&ctx, &catalogs);
        for sql in [
            "SELECT k FROM t WHERE EXISTS (SELECT 1 FROM u WHERE K = 2)",
            "SELECT k FROM t WHERE k IN (SELECT 3 FROM u WHERE K = 5)",
            "DELETE FROM t WHERE EXISTS (SELECT 1 FROM u WHERE K = 2)",
        ] {
            let error = belt.plan(sql).await.unwrap_err();
            assert!(is_refusal(&error), "{sql}: {error}");
        }
        for sql in [
            "SELECT k FROM t WHERE k = 2",
            "SELECT k FROM t WHERE EXISTS (SELECT 1 FROM u WHERE \"K\" = 2)",
            "SELECT k FROM t WHERE EXISTS (SELECT 1 FROM u WHERE \"X\" = t.k)",
            "SELECT k FROM t WHERE EXISTS (SELECT 1 FROM s WHERE x = 2 AND K = 2)",
        ] {
            let actual = belt.plan(sql).await.unwrap();
            let expected = ctx.state().create_logical_plan(sql).await.unwrap();
            assert_eq!(
                expected.display_indent_schema().to_string(),
                actual.display_indent_schema().to_string(),
                "{sql}"
            );
        }
    }

    #[tokio::test]
    async fn a_merge_source_text_is_folded_onto_the_subquery_column() {
        let (ctx, _) = counted_context();
        let state = ctx.state();
        let captured = "SELECT k FROM t WHERE EXISTS (SELECT 1 FROM u WHERE K = 2)";
        let folded = crate::column_resolution::fold_query_text(&state, captured)
            .await
            .unwrap();
        let plan = state.create_logical_plan(&folded).await.unwrap();
        assert_eq!(first_column(&ctx, plan).await, vec![1, 2, 3], "{folded}");
        let untouched = "SELECT k FROM t WHERE EXISTS (SELECT 1 FROM s WHERE x = 2)";
        assert_eq!(
            crate::column_resolution::fold_query_text(&state, untouched)
                .await
                .unwrap(),
            untouched
        );
    }
}
