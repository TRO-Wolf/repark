use std::ops::ControlFlow;
use std::sync::Arc;

use datafusion::arrow::array::Int64Array;
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::datasource::MemTable;
use datafusion::prelude::SessionContext;
use datafusion::sql::sqlparser::ast::{GroupByExpr, Query, SetExpr, Visit, Visitor};
use datafusion::sql::sqlparser::dialect::{DatabricksDialect, Dialect, GenericDialect};
use datafusion::sql::sqlparser::parser::Parser;

use super::{Shape, regroup_expr, regroup_sql};
use crate::catalog_state::CatalogRegistry;
use crate::pre_execute::PreExecute;

fn rewritten(sql: &str, dialect: &dyn Dialect) -> String {
    match regroup_sql(sql, dialect) {
        Some(Ok(text)) => text,
        other => panic!("{sql}: expected a rewrite, got {other:?}"),
    }
}

struct Modifiers(usize);

impl Visitor for Modifiers {
    type Break = ();

    fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<()> {
        count_body(query.body.as_ref(), &mut self.0);
        ControlFlow::Continue(())
    }
}

fn count_body(body: &SetExpr, found: &mut usize) {
    match body {
        SetExpr::Select(select) => match &select.group_by {
            GroupByExpr::All(modifiers) | GroupByExpr::Expressions(_, modifiers) => {
                *found += modifiers.len();
            }
        },
        SetExpr::SetOperation { left, right, .. } => {
            count_body(left, found);
            count_body(right, found);
        }
        _ => {}
    }
}

fn modifiers_left(sql: &str) -> usize {
    let statements = Parser::parse_sql(&DatabricksDialect {}, sql).expect("the rewrite parses");
    let mut counter = Modifiers(0);
    for statement in &statements {
        let _ = statement.visit(&mut counter);
    }
    counter.0
}

#[test]
fn with_rollup_and_with_cube_become_rollup_and_cube_over_each_key() {
    let cases = [
        (
            "SELECT k, count(*) FROM u GROUP BY k WITH ROLLUP",
            "SELECT k, count(*) FROM u GROUP BY ROLLUP ((k))",
        ),
        (
            "SELECT k, v, count(*) FROM u GROUP BY k, v WITH CUBE",
            "SELECT k, v, count(*) FROM u GROUP BY CUBE ((k), (v))",
        ),
        (
            "SELECT k + 1 AS k1, count(*) FROM u GROUP BY k + 1 WITH CUBE",
            "SELECT k + 1 AS k1, count(*) FROM u GROUP BY CUBE ((k + 1))",
        ),
        (
            "SELECT k, count(*) FROM u GROUP BY (k) WITH ROLLUP",
            "SELECT k, count(*) FROM u GROUP BY ROLLUP (((k)))",
        ),
        (
            "select k, count(*) from u group by k with rollup",
            "select k, count(*) from u group by ROLLUP ((k))",
        ),
        (
            "SELECT k, count(*) FROM u GROUP BY k /* c */ WITH -- d\n ROLLUP HAVING count(*) > 1",
            "SELECT k, count(*) FROM u GROUP BY ROLLUP ((k)) HAVING count(*) > 1",
        ),
        (
            "SELECT 'é', k\nFROM u\nGROUP BY k\n  WITH ROLLUP\nORDER BY k",
            "SELECT 'é', k\nFROM u\nGROUP BY ROLLUP ((k))\nORDER BY k",
        ),
        (
            "SELECT 'GROUP BY k WITH ROLLUP' AS s, count(*) FROM u GROUP BY k WITH ROLLUP",
            "SELECT 'GROUP BY k WITH ROLLUP' AS s, count(*) FROM u GROUP BY ROLLUP ((k))",
        ),
        (
            "WITH rollup AS (SELECT k FROM u) SELECT k, count(*) FROM rollup GROUP BY k WITH CUBE",
            "WITH rollup AS (SELECT k FROM u) SELECT k, count(*) FROM rollup GROUP BY CUBE ((k))",
        ),
        (
            "CREATE TABLE t4 USING iceberg AS SELECT k, count(*) AS v FROM u GROUP BY k WITH ROLLUP",
            "CREATE TABLE t4 USING iceberg AS SELECT k, count(*) AS v FROM u GROUP BY ROLLUP ((k))",
        ),
        (
            "SELECT k, count(*) FROM u GROUP BY k IS DISTINCT FROM 1 WITH ROLLUP",
            "SELECT k, count(*) FROM u GROUP BY ROLLUP ((k IS DISTINCT FROM 1))",
        ),
    ];
    for dialect in [&DatabricksDialect {} as &dyn Dialect, &GenericDialect {}] {
        for (sql, expected) in cases {
            assert_eq!(rewritten(sql, dialect), expected, "{sql}");
        }
    }
}

#[test]
fn every_depth_and_every_write_source_is_rewritten() {
    let cases = [
        "SELECT * FROM (SELECT k, count(*) AS c FROM u GROUP BY k WITH ROLLUP) x WHERE c > 0",
        "WITH c1 AS (SELECT k, count(*) AS c FROM u GROUP BY k WITH CUBE) SELECT k, c FROM c1",
        "SELECT k, count(*) FROM u GROUP BY k WITH ROLLUP UNION ALL \
         SELECT v, count(*) FROM u GROUP BY v WITH CUBE",
        "SELECT (SELECT count(*) FROM (SELECT k FROM u GROUP BY k WITH ROLLUP) x) AS n",
        "SELECT k FROM t WHERE k IN (SELECT k FROM u GROUP BY k WITH ROLLUP)",
        "SELECT k FROM t WHERE EXISTS (SELECT count(*) FROM u WHERE u.k = t.k GROUP BY u.k WITH ROLLUP)",
        "INSERT INTO t4 SELECT k, count(*) FROM u GROUP BY k WITH ROLLUP",
        "INSERT OVERWRITE t4 SELECT k, count(*) FROM u GROUP BY k WITH ROLLUP",
        "CREATE TABLE t4 AS SELECT k, count(*) AS v FROM u GROUP BY k WITH ROLLUP",
        "CREATE VIEW w AS SELECT k, count(*) AS c FROM u GROUP BY k WITH CUBE",
        "MERGE INTO t USING (SELECT k, count(*) AS v FROM u GROUP BY k WITH ROLLUP) s ON t.k = s.k \
         WHEN MATCHED THEN UPDATE SET v = s.v WHEN NOT MATCHED THEN INSERT (k, v) VALUES (s.k, s.v)",
        "DELETE FROM t WHERE k IN (SELECT k FROM u GROUP BY k WITH ROLLUP)",
        "UPDATE t SET v = 0 WHERE k IN (SELECT k FROM u GROUP BY k WITH CUBE)",
        "SELECT k, count(*) FROM u GROUP BY k, (SELECT max(v) FROM u GROUP BY v WITH ROLLUP) \
         WITH CUBE",
    ];
    for sql in cases {
        let text = rewritten(sql, &DatabricksDialect {});
        assert_eq!(modifiers_left(&text), 0, "{sql} -> {text}");
        assert!(
            text.contains("ROLLUP ((") || text.contains("CUBE (("),
            "{text}"
        );
    }
}

#[test]
fn statements_without_a_modifier_are_left_alone() {
    let cases = [
        "SELECT k, count(*) FROM u GROUP BY k",
        "SELECT k, count(*) FROM u GROUP BY ROLLUP (k)",
        "SELECT k, v, count(*) FROM u GROUP BY CUBE (k, v)",
        "SELECT k, count(*) FROM u GROUP BY GROUPING SETS ((k), ())",
        "SELECT k, count(*) FROM u GROUP BY k, GROUPING SETS ((k), ())",
        "SELECT k, grouping(k), count(*) FROM u GROUP BY ROLLUP (k)",
        "SELECT k, count(*) FROM u GROUP BY ALL",
        "SELECT k FROM u",
        "WITH rollup AS (SELECT 1 AS k) SELECT * FROM rollup",
        "WITH cube (k) AS (SELECT 1) SELECT * FROM cube",
        "SELECT 'GROUP BY k WITH ROLLUP' AS s",
        "SELECT 'unterminated rollup",
    ];
    for sql in cases {
        assert!(regroup_sql(sql, &DatabricksDialect {}).is_none(), "{sql}");
    }
}

#[test]
fn every_other_modifier_shape_is_refused_with_its_name() {
    let cases = [
        (
            "SELECT k, count(*) FROM u GROUP BY k WITH ROLLUP WITH CUBE",
            Shape::Twice,
        ),
        (
            "SELECT k, count(*) FROM u GROUP BY k WITH ROLLUP WITH ROLLUP",
            Shape::Twice,
        ),
        (
            "SELECT k, count(*) FROM u GROUP BY k WITH ROLLUP GROUPING SETS ((k))",
            Shape::Twice,
        ),
        (
            "SELECT k, count(*) FROM u GROUP BY ROLLUP (k) WITH ROLLUP",
            Shape::OverSets,
        ),
        (
            "SELECT k, count(*) FROM u GROUP BY CUBE (k) WITH CUBE",
            Shape::OverSets,
        ),
        (
            "SELECT k, count(*) FROM u GROUP BY GROUPING SETS ((k), ()) WITH ROLLUP",
            Shape::OverSets,
        ),
        (
            "SELECT k, v, count(*) FROM u GROUP BY k, ROLLUP (v) WITH ROLLUP",
            Shape::OverSets,
        ),
        (
            "SELECT k, count(*) FROM u GROUP BY (), k WITH ROLLUP",
            Shape::OverSets,
        ),
        (
            "SELECT k, count(*) FROM u GROUP BY ALL WITH ROLLUP",
            Shape::All,
        ),
        (
            "SELECT k, count(*) FROM u GROUP BY k WITH TOTALS",
            Shape::Totals,
        ),
        (
            "SELECT k, v, count(*) FROM u GROUP BY (k, v) WITH ROLLUP",
            Shape::Tuple,
        ),
        (
            "SELECT k, v, count(*) FROM u GROUP BY k, v GROUPING SETS ((k), (v))",
            Shape::ListedSets,
        ),
        (
            "SELECT k, count(*) FROM u GROUP BY ALL GROUPING SETS ((k), ())",
            Shape::ListedSets,
        ),
        (
            "INSERT INTO t2 SELECT k, v FROM u GROUP BY k, v GROUPING SETS ((k), (v))",
            Shape::ListedSets,
        ),
        (
            "INSERT INTO t4 SELECT k, count(*) FROM u GROUP BY k WITH ROLLUP WITH CUBE",
            Shape::Twice,
        ),
        (
            "SELECT * FROM (SELECT k, count(*) FROM u GROUP BY ALL WITH CUBE) x",
            Shape::All,
        ),
        ("SELECT k FROM u ORDER BY k WITH ROLLUP", Shape::Unplaced),
        (
            "SELECT 5 AS a, count(*) AS n FROM u GROUP BY 1 WITH ROLLUP",
            Shape::Position,
        ),
        (
            "SELECT 5 AS a, count(*) AS n FROM u GROUP BY 1 WITH CUBE",
            Shape::Position,
        ),
        (
            "SELECT count(*) AS n FROM u GROUP BY (1) WITH ROLLUP",
            Shape::Position,
        ),
        (
            "SELECT k, v, count(*) FROM u GROUP BY k, -2 WITH ROLLUP",
            Shape::Position,
        ),
        (
            "INSERT INTO t4 SELECT k, count(*) FROM u GROUP BY k, 2 WITH CUBE",
            Shape::Position,
        ),
    ];
    for dialect in [&DatabricksDialect {} as &dyn Dialect, &GenericDialect {}] {
        for (sql, shape) in cases {
            match regroup_sql(sql, dialect) {
                Some(Err(error)) => {
                    assert_eq!(error.to_string(), shape.refusal().to_string(), "{sql}");
                }
                other => panic!("{sql}: expected the {shape:?} refusal, got {other:?}"),
            }
        }
    }
}

#[test]
fn a_refusal_names_the_shape_and_the_rewritten_forms() {
    let text = Shape::Twice.refusal().to_string();
    assert!(
        text.contains("GROUP BY ... with two modifiers is refused"),
        "{text}"
    );
    assert!(
        text.contains("GROUP BY ROLLUP (...) or CUBE (...)"),
        "{text}"
    );
}

#[test]
fn a_subquery_inside_an_expression_is_rewritten_or_refused() {
    let dialect = DatabricksDialect {};
    let mut expr = Parser::new(&dialect)
        .try_with_sql("k IN (SELECT k FROM u GROUP BY k WITH ROLLUP)")
        .expect("tokenizes")
        .parse_expr()
        .expect("parses");
    assert!(regroup_expr(&mut expr).is_none());
    assert_eq!(
        expr.to_string(),
        "k IN (SELECT k FROM u GROUP BY ROLLUP (k))"
    );
    let mut refused = Parser::new(&dialect)
        .try_with_sql("(SELECT count(*) FROM u GROUP BY k WITH ROLLUP WITH CUBE)")
        .expect("tokenizes")
        .parse_expr()
        .expect("parses");
    let error = regroup_expr(&mut refused).expect("refused");
    assert_eq!(error.to_string(), Shape::Twice.refusal().to_string());
}

fn ctx_with_keys() -> SessionContext {
    let ctx = SessionContext::new();
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, true)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(vec![Some(1), Some(1), Some(2)]))],
    )
    .expect("batch");
    let table = MemTable::try_new(schema, vec![vec![batch]]).expect("memtable");
    ctx.register_table("u", Arc::new(table)).expect("register");
    ctx
}

#[tokio::test]
async fn the_belt_plans_the_rewritten_statement_and_refuses_before_planning() {
    let ctx = ctx_with_keys();
    let catalogs = CatalogRegistry::new();
    let belt = PreExecute::new(&ctx, &catalogs);
    let plan = belt
        .plan("SELECT k, count(*) AS c FROM u GROUP BY k WITH ROLLUP")
        .await
        .expect("plans");
    assert!(
        plan.display_indent().to_string().contains("ROLLUP"),
        "{plan}"
    );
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
    assert_eq!(rows, 3);
    let error = belt
        .plan("SELECT k, count(*) FROM u GROUP BY k WITH ROLLUP WITH CUBE")
        .await
        .expect_err("refused");
    assert_eq!(error.to_string(), Shape::Twice.refusal().to_string());
}

#[test]
fn an_integer_key_is_a_position_only_under_a_modifier() {
    let dialect = DatabricksDialect {};
    for sql in [
        "SELECT 5 AS a, count(*) AS n FROM u GROUP BY ROLLUP (1)",
        "SELECT k, count(*) AS n FROM u GROUP BY 1",
        "SELECT k + 1, count(*) AS n FROM u GROUP BY k + 1 WITH ROLLUP",
    ] {
        assert!(!matches!(regroup_sql(sql, &dialect), Some(Err(_))), "{sql}");
    }
    let mut position = Parser::new(&dialect)
        .try_with_sql("(SELECT count(*) FROM u GROUP BY -(1) WITH CUBE)")
        .expect("tokenizes")
        .parse_expr()
        .expect("parses");
    let error = regroup_expr(&mut position).expect("refused");
    assert_eq!(error.to_string(), Shape::Position.refusal().to_string());
}
