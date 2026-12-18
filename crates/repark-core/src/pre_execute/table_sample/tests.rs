use std::sync::Arc;

use datafusion::arrow::array::Int64Array;
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::datasource::MemTable;
use datafusion::prelude::SessionContext;
use datafusion::sql::parser::DFParser;
use datafusion::sql::sqlparser::dialect::{
    DatabricksDialect, Dialect, GenericDialect, HiveDialect,
};
use datafusion::sql::sqlparser::parser::Parser;

use super::{REFUSAL, refuse_expr, refuse_parsed, refuse_sql};
use crate::catalog_state::CatalogRegistry;
use crate::pre_execute::PreExecute;

const SAMPLED: [&str; 17] = [
    "SELECT count(*) AS c FROM t TABLESAMPLE (0 PERCENT)",
    "SELECT count(*) AS c FROM t TABLESAMPLE (100 PERCENT)",
    "SELECT count(*) AS c FROM t TABLESAMPLE (1 ROWS)",
    "SELECT count(*) AS c FROM t TABLESAMPLE (10 ROWS)",
    "SELECT count(*) AS c FROM t TABLESAMPLE (BUCKET 1 OUT OF 1)",
    "SELECT count(*) AS c FROM t TABLESAMPLE (0 PERCENT) REPEATABLE (7)",
    "SELECT count(*) AS c FROM t tablesample (0 percent)",
    "SELECT count(*) AS c FROM (SELECT * FROM t TABLESAMPLE (0 ROWS)) AS sub",
    "WITH q AS (SELECT * FROM t TABLESAMPLE (0 PERCENT)) SELECT count(*) AS c FROM q",
    "SELECT id FROM t WHERE id > (SELECT count(*) FROM t TABLESAMPLE (0 PERCENT))",
    "SELECT count(*) AS c FROM t AS a TABLESAMPLE (0 PERCENT) JOIN u ON a.id = u.id",
    "INSERT INTO t2 SELECT count(*) FROM t TABLESAMPLE (0 PERCENT)",
    "CREATE TABLE t3 USING iceberg AS SELECT * FROM t TABLESAMPLE (0 PERCENT)",
    "MERGE INTO t2 USING (SELECT id FROM t TABLESAMPLE (0 PERCENT)) AS src ON t2.a = src.id \
     WHEN MATCHED THEN DELETE",
    "DELETE FROM t2 WHERE a IN (SELECT id FROM t TABLESAMPLE (0 PERCENT))",
    "CREATE OR REPLACE TEMPORARY VIEW v9 AS SELECT * FROM t TABLESAMPLE (0 PERCENT)",
    "SELECT * FROM (SELECT id FROM t) AS sub TABLESAMPLE (1 ROWS)",
];

const UNSAMPLED: [&str; 7] = [
    "SELECT count(*) AS c FROM t",
    "SELECT 'TABLESAMPLE (0 PERCENT)' AS s, count(*) AS c FROM t",
    "SELECT count(*) AS c FROM (SELECT * FROM t LIMIT 0) AS q",
    "SELECT sample FROM t",
    "SELECT `tablesample` FROM t",
    "SELECT sample_id, count(*) FROM t GROUP BY sample_id",
    "CREATE TABLE t3 (sample INT, tablesample_id INT) USING iceberg",
];

fn refused(sql: &str, dialect: &dyn Dialect) -> bool {
    match refuse_sql(sql, dialect) {
        Some(error) => {
            assert!(error.to_string().contains(REFUSAL), "{sql}: {error}");
            true
        }
        None => false,
    }
}

#[test]
fn every_sample_clause_is_refused_on_the_spark_door_text() {
    for sql in SAMPLED {
        assert!(refused(sql, &DatabricksDialect {}), "{sql}");
    }
}

#[test]
fn text_without_a_sample_clause_passes() {
    for sql in UNSAMPLED {
        assert!(!refused(sql, &DatabricksDialect {}), "{sql}");
        assert!(!refused(sql, &GenericDialect {}), "{sql}");
    }
}

#[test]
fn a_sample_before_or_after_the_alias_is_refused_in_each_dialect() {
    for (sql, dialect) in [
        (
            "SELECT * FROM t TABLESAMPLE (0 PERCENT) AS a",
            &HiveDialect {} as &dyn Dialect,
        ),
        (
            "SELECT * FROM t AS a TABLESAMPLE (0 PERCENT)",
            &GenericDialect {},
        ),
        ("SELECT * FROM t SAMPLE (0 PERCENT)", &GenericDialect {}),
        (
            "SELECT * FROM t TABLESAMPLE (0 PERCENT)",
            &GenericDialect {},
        ),
    ] {
        assert!(refused(sql, dialect), "{sql}");
    }
}

#[test]
fn text_the_parser_rejects_is_refused_when_the_keyword_opens_a_clause() {
    for sql in [
        "INSERT OVERWRITE t2 SELECT id FROM t TABLESAMPLE (0 ROWS) %%",
        "SELECT count(*) AS c FROM t TABLESAMPLE (0 PERCENT) AS a",
    ] {
        assert!(refused(sql, &DatabricksDialect {}), "{sql}");
    }
    for sql in [
        "SELECT 'TABLESAMPLE (' AS s FROM t %%",
        "SELECT sample FROM t %%",
    ] {
        assert!(!refused(sql, &DatabricksDialect {}), "{sql}");
    }
}

#[test]
fn an_expression_string_with_a_sampled_subquery_is_refused() {
    let dialect = DatabricksDialect {};
    let parse = |text: &str| {
        Parser::new(&dialect)
            .try_with_sql(text)
            .expect("tokenizes")
            .parse_expr()
            .expect("parses")
    };
    let sampled = parse("id > (SELECT count(*) FROM t TABLESAMPLE (0 PERCENT))");
    assert!(refuse_expr(&sampled).is_some());
    let exists = parse("EXISTS (SELECT 1 FROM t TABLESAMPLE (1 ROWS) WHERE t.id = 2)");
    assert!(refuse_expr(&exists).is_some());
    let plain = parse("id > (SELECT count(*) FROM t)");
    assert!(refuse_expr(&plain).is_none());
}

#[test]
fn a_parsed_statement_is_refused_through_explain_and_copy() {
    let dialect = GenericDialect {};
    for (sql, expected) in [
        ("SELECT * FROM t TABLESAMPLE (1 ROWS)", true),
        ("EXPLAIN SELECT * FROM t TABLESAMPLE (1 ROWS)", true),
        (
            "COPY (SELECT * FROM t TABLESAMPLE (1 ROWS)) TO 'out.csv' STORED AS CSV",
            true,
        ),
        ("SELECT * FROM t", false),
        ("COPY t TO 'out.csv' STORED AS CSV", false),
    ] {
        let statements = DFParser::parse_sql_with_dialect(sql, &dialect).expect("parses");
        let statement = statements.front().expect("one statement");
        assert_eq!(refuse_parsed(statement).is_some(), expected, "{sql}");
    }
}

fn ctx_with_rows() -> SessionContext {
    let ctx = SessionContext::new();
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(vec![1, 2, 3, 4, 5]))],
    )
    .expect("batch");
    let table = MemTable::try_new(schema, vec![vec![batch]]).expect("memtable");
    ctx.register_table("t", Arc::new(table)).expect("register");
    ctx
}

#[tokio::test]
async fn the_belt_refuses_before_planning_and_plans_the_unsampled_statement() {
    let ctx = ctx_with_rows();
    let catalogs = CatalogRegistry::new();
    let belt = PreExecute::new(&ctx, &catalogs);
    for sql in [
        "SELECT count(*) AS c FROM t TABLESAMPLE (0 PERCENT)",
        "SELECT count(*) AS c FROM t TABLESAMPLE (100 PERCENT)",
        "SELECT id FROM t WHERE id > (SELECT count(*) FROM t TABLESAMPLE (0 PERCENT))",
    ] {
        let error = belt.plan(sql).await.expect_err(sql);
        assert!(error.to_string().contains(REFUSAL), "{sql}: {error}");
    }
    let plan = belt
        .plan("SELECT count(*) AS c FROM t")
        .await
        .expect("plans");
    let rows: usize = ctx
        .execute_logical_plan(plan)
        .await
        .expect("executes")
        .collect()
        .await
        .expect("collects")
        .iter()
        .map(RecordBatch::num_rows)
        .sum();
    assert_eq!(rows, 1);
}

#[test]
fn each_facade_seat_refuses_before_the_group_by_rewrite() {
    let state = SessionContext::new().state();
    let sql = "SELECT k, count(*) FROM t TABLESAMPLE (1 ROWS) GROUP BY k WITH ROLLUP";
    let text = PreExecute::regroup_sql(sql, &DatabricksDialect {}, &state);
    let Some(Err(error)) = text else {
        panic!("{sql}: expected the refusal, got {text:?}");
    };
    assert!(error.to_string().contains(REFUSAL), "{error}");
    let rewritten = PreExecute::regroup_sql(
        "SELECT k, count(*) FROM t GROUP BY k WITH ROLLUP",
        &DatabricksDialect {},
        &state,
    );
    assert!(matches!(rewritten, Some(Ok(_))), "{rewritten:?}");
    let dialect = DatabricksDialect {};
    let mut expr = Parser::new(&dialect)
        .try_with_sql("id IN (SELECT id FROM t TABLESAMPLE (0 PERCENT))")
        .expect("tokenizes")
        .parse_expr()
        .expect("parses");
    let refusal = PreExecute::regroup_expr(&mut expr, &state).expect("refused");
    assert!(refusal.to_string().contains(REFUSAL), "{refusal}");
    let mut statements =
        DFParser::parse_sql_with_dialect("SELECT * FROM t TABLESAMPLE (0 PERCENT)", &dialect)
            .expect("parses");
    let statement = statements.front_mut().expect("one statement");
    let refusal = PreExecute::regroup_parsed(statement, &state).expect("refused");
    assert!(refusal.to_string().contains(REFUSAL), "{refusal}");
}
