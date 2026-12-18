use datafusion::error::DataFusionError;
use datafusion::execution::SessionState;
use datafusion::sql::parser::Statement as DfStatement;
use datafusion::sql::sqlparser::dialect::dialect_from_str;
use datafusion::sql::sqlparser::parser::Parser;
use repark_iceberg::write::qualifier_capture::{aliased_target_refusal, capture_refusal};

pub(crate) fn refuse_parsed(statement: &DfStatement) -> Option<DataFusionError> {
    let DfStatement::Statement(inner) = statement else {
        return None;
    };
    capture_refusal(inner)
}

pub(crate) fn refuse_session_sql(state: &SessionState, sql: &str) -> Option<DataFusionError> {
    let dialect = dialect_from_str(state.config_options().sql_parser.dialect)?;
    let statements = Parser::parse_sql(dialect.as_ref(), sql).ok()?;
    statements.iter().find_map(|statement| {
        capture_refusal(statement).or_else(|| aliased_target_refusal(statement))
    })
}

#[cfg(test)]
mod tests {
    use datafusion::prelude::SessionContext;
    use repark_iceberg::write::qualifier_capture::is_refusal;

    use crate::column_resolution::plan_statement_with_column_repair;

    async fn context() -> SessionContext {
        let ctx = SessionContext::new();
        for sql in [
            "CREATE TABLE t AS SELECT * FROM (VALUES (1, 1, named_struct('x', 2)), \
             (2, 2, named_struct('x', 3))) AS v(k, v, a)",
            "CREATE TABLE s AS SELECT * FROM (VALUES (2, 30), (3, 10)) AS v(x, y)",
        ] {
            ctx.sql(sql).await.unwrap().collect().await.unwrap();
        }
        ctx
    }

    fn parse(ctx: &SessionContext, sql: &str) -> datafusion::sql::parser::Statement {
        let state = ctx.state();
        let dialect = state.config().options().sql_parser.dialect;
        state.sql_to_statement(sql, &dialect).unwrap()
    }

    const CAPTURED: [&str; 4] = [
        "SELECT k FROM t WHERE EXISTS (SELECT 1 FROM s AS a WHERE a.x = t.a.x AND a.y > 20)",
        "SELECT k, (SELECT max(a.y) FROM s AS a WHERE a.x = t.a.x) AS m FROM t",
        "DELETE FROM t WHERE EXISTS (SELECT 1 FROM s AS a WHERE a.x = t.a.x AND a.y > 20)",
        "DELETE FROM datafusion.public.t WHERE EXISTS \
         (SELECT 1 FROM s AS a WHERE a.x = datafusion.public.t.a.x AND a.y > 20)",
    ];

    const CONTROLS: [&str; 5] = [
        "SELECT k FROM t WHERE t.a.x > 2",
        "SELECT k FROM t WHERE k IN (SELECT x FROM s AS a WHERE a.y > 20)",
        "SELECT k FROM t WHERE EXISTS (SELECT 1 FROM s WHERE datafusion.public.s.x = 2)",
        "DELETE FROM t WHERE k > 1",
        "DELETE FROM datafusion.public.t WHERE datafusion.public.t.k > 1",
    ];

    #[tokio::test]
    async fn the_spark_door_refuses_a_captured_path_before_planning() {
        let ctx = context().await;
        let state = ctx.state();
        for sql in &CAPTURED[..2] {
            let error = plan_statement_with_column_repair(&state, parse(&ctx, sql), true)
                .await
                .unwrap_err();
            assert!(is_refusal(&error), "{sql}: {error}");
        }
        for sql in &CONTROLS[..3] {
            let actual = plan_statement_with_column_repair(&state, parse(&ctx, sql), true)
                .await
                .unwrap();
            let expected = state.create_logical_plan(sql).await.unwrap();
            assert_eq!(
                expected.display_indent_schema().to_string(),
                actual.display_indent_schema().to_string(),
                "{sql}"
            );
        }
    }

    #[tokio::test]
    async fn the_native_door_refuses_a_captured_path_and_an_aliased_full_target_name() {
        let ctx = context().await;
        let catalogs = crate::catalog_state::CatalogRegistry::new();
        let belt = crate::PreExecute::new(&ctx, &catalogs);
        for sql in CAPTURED {
            let error = belt.plan(sql).await.unwrap_err();
            assert!(is_refusal(&error), "{sql}: {error}");
        }
        for sql in [
            "DELETE FROM datafusion.public.t AS a WHERE datafusion.public.t.k > 1",
            "UPDATE datafusion.public.t AS a SET v = -1 WHERE datafusion.public.t.k > 1",
            "UPDATE datafusion.public.t AS a SET v = datafusion.public.t.v + 1 WHERE a.k > 1",
            "DELETE FROM datafusion.public.t AS a WHERE t.k > 1",
            "DELETE FROM datafusion.public.t AS a WHERE public.t.k > 1",
            "DELETE FROM datafusion.public.t a WHERE T.K > 1",
            "DELETE FROM datafusion.public.t AS a WHERE t.a.x > 2",
            "UPDATE datafusion.public.t AS t SET v = -1 WHERE public.t.k > 1",
        ] {
            let error = belt.plan(sql).await.unwrap_err().to_string();
            assert!(error.contains("UNRESOLVED_COLUMN"), "{sql}: {error}");
        }
        for sql in CONTROLS.into_iter().chain([
            "DELETE FROM datafusion.public.t AS a WHERE a.k > 1",
            "UPDATE datafusion.public.t SET v = -1 WHERE datafusion.public.t.k > 1",
            "DELETE FROM datafusion.public.t WHERE t.k > 1",
            "DELETE FROM datafusion.public.t AS t WHERE t.k > 1",
            "UPDATE datafusion.public.t AS a SET v = -1 WHERE t.k > 1",
        ]) {
            let actual = belt.plan(sql).await;
            let expected = ctx.state().create_logical_plan(sql).await;
            assert_eq!(
                expected
                    .map(|plan| plan.display_indent_schema().to_string())
                    .map_err(|error| error.to_string()),
                actual
                    .map(|plan| plan.display_indent_schema().to_string())
                    .map_err(|error| error.to_string()),
                "{sql}"
            );
        }
    }
}
