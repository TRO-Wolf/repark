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

use super::hive_sets::Listed;
use super::{Rules, Shape, set_group_by_ordinal};
use crate::catalog_state::CatalogRegistry;
use crate::pre_execute::PreExecute;

fn regroup(
    sql: &str,
    dialect: &dyn Dialect,
    ordinal: bool,
) -> Option<Result<String, datafusion::error::DataFusionError>> {
    let state = SessionContext::new().state();
    let rules = Rules {
        ordinal,
        aliases: true,
        verified: &[],
        grouping_id: true,
        aggregates: state.aggregate_functions(),
    };
    super::regroup_sql(sql, dialect, rules)
}

fn regroup_in(
    expr: &mut datafusion::sql::sqlparser::ast::Expr,
    ordinal: bool,
) -> Option<datafusion::error::DataFusionError> {
    let state = SessionContext::new().state();
    let rules = Rules {
        ordinal,
        aliases: true,
        verified: &[],
        grouping_id: true,
        aggregates: state.aggregate_functions(),
    };
    super::regroup_expr(expr, rules)
}

fn rewritten(sql: &str, dialect: &dyn Dialect) -> String {
    match regroup(sql, dialect, true) {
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
        assert!(regroup(sql, &DatabricksDialect {}, true).is_none(), "{sql}");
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
            "SELECT k, count(*) FROM u GROUP BY ALL GROUPING SETS ((k), ())",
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
            "SELECT k, count(*) AS n FROM u GROUP BY (0) WITH ROLLUP",
            Shape::Position,
        ),
        (
            "SELECT k, v, count(*) FROM u GROUP BY k, -2 WITH ROLLUP",
            Shape::Position,
        ),
        (
            "INSERT INTO t4 SELECT k, count(*) FROM u GROUP BY k, 3 WITH CUBE",
            Shape::Position,
        ),
    ];
    for dialect in [&DatabricksDialect {} as &dyn Dialect, &GenericDialect {}] {
        for (sql, shape) in cases {
            match regroup(sql, dialect, true) {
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
    assert!(regroup_in(&mut expr, true).is_none());
    assert_eq!(
        expr.to_string(),
        "k IN (SELECT k FROM u GROUP BY ROLLUP (k))"
    );
    let mut refused = Parser::new(&dialect)
        .try_with_sql("(SELECT count(*) FROM u GROUP BY k WITH ROLLUP WITH CUBE)")
        .expect("tokenizes")
        .parse_expr()
        .expect("parses");
    let error = regroup_in(&mut refused, true).expect("refused");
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
        "SELECT k, count(*) AS n FROM u GROUP BY ROLLUP (k, 1L)",
        "SELECT k, count(*) AS n FROM u GROUP BY 1",
        "SELECT k + 1, count(*) AS n FROM u GROUP BY k + 1 WITH ROLLUP",
    ] {
        assert!(
            !matches!(regroup(sql, &dialect, true), Some(Err(_))),
            "{sql}"
        );
    }
    let mut position = Parser::new(&dialect)
        .try_with_sql("(SELECT count(*) FROM u GROUP BY -(1) WITH CUBE)")
        .expect("tokenizes")
        .parse_expr()
        .expect("parses");
    let error = regroup_in(&mut position, true).expect("refused");
    assert_eq!(error.to_string(), Shape::Position.refusal().to_string());
}

#[test]
fn a_position_becomes_its_select_item_without_the_alias() {
    let cases = [
        (
            "SELECT k, count(*) AS n FROM u GROUP BY 1 WITH ROLLUP",
            "SELECT k, count(*) AS n FROM u GROUP BY ROLLUP ((k))",
        ),
        (
            "SELECT k AS kk, count(*) AS n FROM u GROUP BY 1 WITH ROLLUP",
            "SELECT k AS kk, count(*) AS n FROM u GROUP BY ROLLUP ((k))",
        ),
        (
            "SELECT k kk, count(*) n FROM u GROUP BY 1 WITH CUBE",
            "SELECT k kk, count(*) n FROM u GROUP BY CUBE ((k))",
        ),
        (
            "SELECT k, v, grouping_id() AS g, count(*) AS n FROM u GROUP BY 2, 1 WITH CUBE",
            "SELECT k, v, grouping_id() AS g, count(*) AS n FROM u GROUP BY CUBE ((v), (k))",
        ),
        (
            "SELECT k, v, count(*) AS n FROM u GROUP BY k, 2 WITH ROLLUP",
            "SELECT k, v, count(*) AS n FROM u GROUP BY ROLLUP ((k), (v))",
        ),
        (
            "SELECT u.k, count(*) AS n FROM u GROUP BY (1) WITH ROLLUP",
            "SELECT u.k, count(*) AS n FROM u GROUP BY ROLLUP ((u.k))",
        ),
        (
            "SELECT k + 1 AS k, count(*) AS n FROM u GROUP BY 1 WITH ROLLUP",
            "SELECT k + 1 AS k, count(*) AS n FROM u GROUP BY ROLLUP ((k + 1))",
        ),
        (
            "SELECT DISTINCT k, count(*) AS n FROM u GROUP BY 1 WITH ROLLUP",
            "SELECT DISTINCT k, count(*) AS n FROM u GROUP BY ROLLUP ((k))",
        ),
        (
            "SELECT k, count(*) AS n FROM u GROUP BY ROLLUP (1)",
            "SELECT k, count(*) AS n FROM u GROUP BY ROLLUP (k)",
        ),
        (
            "SELECT k, v, count(*) AS n FROM u GROUP BY CUBE (1, (2))",
            "SELECT k, v, count(*) AS n FROM u GROUP BY CUBE (k, v)",
        ),
        (
            "SELECT k, v, count(*) AS n FROM u GROUP BY GROUPING SETS ((1, 2), (2), ())",
            "SELECT k, v, count(*) AS n FROM u GROUP BY GROUPING SETS ((k, v), v, ())",
        ),
        (
            "SELECT 'x' AS s, count(*) AS n FROM u GROUP BY ROLLUP (1)",
            "SELECT 'x' AS s, count(*) AS n FROM u GROUP BY ROLLUP ('x')",
        ),
        (
            "SELECT coalesce(k, 0) AS c, count(*) AS n FROM u GROUP BY CUBE (1)",
            "SELECT coalesce(k, 0) AS c, count(*) AS n FROM u GROUP BY CUBE (coalesce(k, 0))",
        ),
        (
            "SELECT k IS DISTINCT FROM 1 AS d, count(*) AS n FROM u GROUP BY ROLLUP (1)",
            "SELECT k IS DISTINCT FROM 1 AS d, count(*) AS n FROM u GROUP BY ROLLUP (k IS DISTINCT FROM 1)",
        ),
        (
            "SELECT * FROM (SELECT k, count(*) AS c FROM u GROUP BY 1 WITH ROLLUP) x",
            "SELECT * FROM (SELECT k, count(*) AS c FROM u GROUP BY ROLLUP ((k))) x",
        ),
        (
            "INSERT INTO t4 SELECT k, count(*) FROM u GROUP BY CUBE (1)",
            "INSERT INTO t4 SELECT k, count(*) FROM u GROUP BY CUBE (k)",
        ),
    ];
    for dialect in [&DatabricksDialect {} as &dyn Dialect, &GenericDialect {}] {
        for (sql, expected) in cases {
            assert_eq!(rewritten(sql, dialect), expected, "{sql}");
        }
    }
}

fn position_refused(sql: &str, ordinal: bool) {
    match regroup(sql, &DatabricksDialect {}, ordinal) {
        Some(Err(error)) => assert_eq!(
            error.to_string(),
            Shape::Position.refusal().to_string(),
            "{sql}"
        ),
        other => panic!("{sql}: expected the position refusal, got {other:?}"),
    }
}

#[test]
fn a_position_the_rewrite_cannot_name_is_refused() {
    for sql in [
        "SELECT k, count(*) AS n FROM u GROUP BY 0 WITH ROLLUP",
        "SELECT k, count(*) AS n FROM u GROUP BY 3 WITH ROLLUP",
        "SELECT k, count(*) AS n FROM u GROUP BY -1 WITH CUBE",
        "SELECT *, count(*) AS n FROM u GROUP BY 1 WITH ROLLUP",
        "SELECT u.*, count(*) AS n FROM u GROUP BY CUBE (1)",
        "SELECT k, *, count(*) AS n FROM u GROUP BY ROLLUP (2)",
        "SELECT 5 AS a, count(*) AS n FROM u GROUP BY ROLLUP (1)",
        "SELECT 5, count(*) AS n FROM u GROUP BY CUBE (1)",
        "SELECT (5) AS a, count(*) AS n FROM u GROUP BY GROUPING SETS ((1), ())",
        "SELECT -5 AS a, count(*) AS n FROM u GROUP BY ROLLUP (1)",
        "SELECT count(*) AS n FROM u GROUP BY ROLLUP (1)",
        "SELECT k, count(*) + 1 AS n FROM u GROUP BY CUBE (1, 2)",
        "SELECT k, sum(v) OVER () AS s FROM u GROUP BY 2 WITH ROLLUP",
        "SELECT k, count(*) AS n FROM u GROUP BY ROLLUP (k, -1)",
        "SELECT k, count(*) AS n FROM u GROUP BY CUBE ((k, 0))",
        "SELECT k, count(*) AS n FROM u GROUP BY GROUPING SETS ((3))",
        "INSERT INTO t4 SELECT 5 AS a, count(*) AS n FROM u GROUP BY ROLLUP (1)",
    ] {
        position_refused(sql, true);
    }
    for sql in [
        "SELECT k, count(*) AS n FROM u GROUP BY 1 WITH ROLLUP",
        "SELECT k, count(*) AS n FROM u GROUP BY ROLLUP (1)",
        "SELECT k, count(*) AS n FROM u GROUP BY GROUPING SETS ((1), ())",
    ] {
        position_refused(sql, false);
    }
}

#[test]
fn a_position_in_a_subquery_of_an_expression_becomes_its_item() {
    let dialect = DatabricksDialect {};
    let mut expr = Parser::new(&dialect)
        .try_with_sql("k IN (SELECT k FROM u GROUP BY ROLLUP (1))")
        .expect("tokenizes")
        .parse_expr()
        .expect("parses");
    assert!(regroup_in(&mut expr, true).is_none());
    assert_eq!(
        expr.to_string(),
        "k IN (SELECT k FROM u GROUP BY ROLLUP (k))"
    );
    let mut off = Parser::new(&dialect)
        .try_with_sql("k IN (SELECT k FROM u GROUP BY 1 WITH ROLLUP)")
        .expect("tokenizes")
        .parse_expr()
        .expect("parses");
    let error = regroup_in(&mut off, false).expect("refused");
    assert_eq!(error.to_string(), Shape::Position.refusal().to_string());
}

async fn rows_of(ctx: &SessionContext, plan: datafusion::logical_expr::LogicalPlan) -> usize {
    ctx.execute_logical_plan(plan)
        .await
        .expect("executes")
        .collect()
        .await
        .expect("collects")
        .iter()
        .map(RecordBatch::num_rows)
        .sum()
}

#[tokio::test]
async fn the_belt_plans_a_position_as_its_item_and_reads_the_session_setting() {
    let ctx = ctx_with_keys();
    let catalogs = CatalogRegistry::new();
    let belt = PreExecute::new(&ctx, &catalogs);
    for sql in [
        "SELECT k, count(*) AS c FROM u GROUP BY ROLLUP (1)",
        "SELECT k, count(*) AS c FROM u GROUP BY 1 WITH ROLLUP",
    ] {
        let plan = belt.plan(sql).await.expect("plans");
        assert_eq!(rows_of(&ctx, plan).await, 3, "{sql}");
    }
    let error = belt
        .plan("SELECT count(*) AS c FROM u GROUP BY ROLLUP (1)")
        .await
        .expect_err("refused");
    assert_eq!(error.to_string(), Shape::Position.refusal().to_string());
    set_group_by_ordinal(ctx.state_ref().write().config_mut().options_mut(), false);
    let error = belt
        .plan("SELECT k, count(*) AS c FROM u GROUP BY ROLLUP (1)")
        .await
        .expect_err("refused");
    assert_eq!(error.to_string(), Shape::Position.refusal().to_string());
}

const G: &str = "SELECT k, v, grouping_id() AS g, count(*) AS n FROM u GROUP BY ";

#[test]
fn the_hive_form_becomes_grouping_sets_whose_keys_first_appear_in_the_list_order() {
    let cases = [
        ("k, v GROUPING SETS ((v), (k))", "GROUPING SETS ((k), (v))"),
        ("v, k GROUPING SETS ((k), (v))", "GROUPING SETS ((v), (k))"),
        ("k, v GROUPING SETS (v, k)", "GROUPING SETS ((k), (v))"),
        (
            "v, k GROUPING SETS ((k, v), (v))",
            "GROUPING SETS ((v, k), (v))",
        ),
        (
            "k, v, k + v GROUPING SETS ((k + v), (k, v), ())",
            "GROUPING SETS ((k, v), (k + v), ())",
        ),
        ("v GROUPING SETS ((k), (v))", "GROUPING SETS ((v), (k))"),
        (
            "k, v GROUPING SETS ((k), (k), (v))",
            "GROUPING SETS ((k), (k), (v))",
        ),
        ("k, k GROUPING SETS ((k), ())", "GROUPING SETS ((k), ())"),
        (
            "k /* c */, v GROUPING SETS ((v), -- d\n (k))",
            "GROUPING SETS ((k), (v))",
        ),
        (
            "k, v GROUPING SETS ((k), (v)) ORDER BY g",
            "GROUPING SETS ((k), (v)) ORDER BY g",
        ),
        (
            "k, v GROUPING SETS ((k), (v), (u.k))",
            "GROUPING SETS ((k), (v), (u.k))",
        ),
        (
            "k, v GROUPING SETS ((v), (K), (k))",
            "GROUPING SETS ((k), (v), (K))",
        ),
    ];
    for dialect in [&DatabricksDialect {} as &dyn Dialect, &GenericDialect {}] {
        for (hive, standard) in cases {
            let sql = format!("{G}{hive}");
            assert_eq!(rewritten(&sql, dialect), format!("{G}{standard}"), "{sql}");
        }
    }
    let whole = [
        (
            "SELECT k, v, k + v AS s, count(*) AS n FROM u GROUP BY k, v, k + v \
             GROUPING SETS ((k + v, k), (v))",
            "SELECT k, v, k + v AS s, count(*) AS n FROM u GROUP BY GROUPING SETS ((k, k + v), (v))",
        ),
        (
            "select k, v, count(*) as n from u group by k, v\n  grouping sets ((k), (v))",
            "select k, v, count(*) as n from u group by GROUPING SETS ((k), (v))",
        ),
        (
            "INSERT INTO t2 SELECT k, v FROM u GROUP BY k, v GROUPING SETS ((k), (v))",
            "INSERT INTO t2 SELECT k, v FROM u GROUP BY GROUPING SETS ((k), (v))",
        ),
        (
            "SELECT k FROM t WHERE k IN (SELECT k FROM u GROUP BY v, k GROUPING SETS ((k), (v)))",
            "SELECT k FROM t WHERE k IN (SELECT k FROM u GROUP BY GROUPING SETS ((v), (k)))",
        ),
    ];
    for (sql, expected) in whole {
        assert_eq!(rewritten(sql, &DatabricksDialect {}), expected, "{sql}");
    }
}

#[test]
fn the_hive_form_outside_the_exact_conditions_is_refused_with_its_arm() {
    let unordered = "SELECT k, v, k + v AS s, grouping_id() AS g, count(*) AS n FROM u \
                     GROUP BY k, v, k + v GROUPING SETS ((k, k + v), (v))";
    let cases = [
        (
            format!("{G}k, v GROUPING SETS ((k))"),
            Shape::Listed(Listed::Unset),
        ),
        (
            format!("{G}k, v GROUPING SETS (())"),
            Shape::Listed(Listed::Unset),
        ),
        (
            "SELECT u.k, v, grouping_id() AS g, count(*) AS n FROM u GROUP BY u.k, v \
             GROUPING SETS ((k), (v))"
                .to_string(),
            Shape::Listed(Listed::Unset),
        ),
        (unordered.to_string(), Shape::Listed(Listed::Unordered)),
        (
            "SELECT k, v, k + v AS s, count(*) AS n FROM u GROUP BY k, v, k + v \
             GROUPING SETS ((k, k + v), (v)) HAVING max(GROUPING__ID) >= 0"
                .to_string(),
            Shape::Listed(Listed::Unordered),
        ),
        (
            format!("{G}k GROUPING SETS ((k), (v), (k + v))"),
            Shape::Listed(Listed::SetOnly),
        ),
        (
            format!("{G}k + 1, v GROUPING SETS ((k + 1), (v), (1 + k))"),
            Shape::Listed(Listed::Alike),
        ),
        (
            "SELECT k + 1 AS a, v, count(*) AS n FROM u GROUP BY k + 1, v \
             GROUPING SETS ((k + 1), (v), (1 + k))"
                .to_string(),
            Shape::Listed(Listed::Alike),
        ),
        (
            format!("{G}k, v GROUPING SETS ((k), (v), (+k))"),
            Shape::Listed(Listed::Alike),
        ),
        (
            format!("{G}k + v, v + k GROUPING SETS ((k + v), (v + k))"),
            Shape::Listed(Listed::Alike),
        ),
        (
            format!("{G}1, v GROUPING SETS ((k), (v))"),
            Shape::ListedSets,
        ),
        (
            format!("{G}k, v GROUPING SETS ((1), (v))"),
            Shape::ListedSets,
        ),
        (
            format!("{G}(k, v) GROUPING SETS ((k), (v))"),
            Shape::ListedSets,
        ),
        (
            format!("{G}k GROUPING SETS (ROLLUP (k))"),
            Shape::ListedSets,
        ),
        (format!("{G}k GROUPING SETS ((k) + 1)"), Shape::ListedSets),
        (
            format!("{G}k GROUPING SETS ((k)) WITH ROLLUP"),
            Shape::Twice,
        ),
    ];
    for dialect in [&DatabricksDialect {} as &dyn Dialect, &GenericDialect {}] {
        for (sql, shape) in &cases {
            match regroup(sql, dialect, true) {
                Some(Err(error)) => {
                    assert_eq!(error.to_string(), shape.refusal().to_string(), "{sql}");
                }
                other => panic!("{sql}: expected the {shape:?} refusal, got {other:?}"),
            }
        }
    }
    let text = Shape::Listed(Listed::Unordered).refusal().to_string();
    assert!(text.contains("grouping_id where no order"), "{text}");
}

#[test]
fn the_hive_form_in_a_parsed_expression_is_rewritten_or_refused() {
    let dialect = DatabricksDialect {};
    let parsed = |sql: &str| {
        Parser::new(&dialect)
            .try_with_sql(sql)
            .expect("tokenizes")
            .parse_expr()
            .expect("parses")
    };
    let mut expr = parsed("k IN (SELECT k FROM u GROUP BY v, k GROUPING SETS ((k), (v)))");
    assert!(regroup_in(&mut expr, true).is_none());
    assert_eq!(
        expr.to_string(),
        "k IN (SELECT k FROM u GROUP BY GROUPING SETS ((v), (k)))"
    );
    for (sql, shape) in [
        (
            "(SELECT max(grouping_id()) FROM u GROUP BY k, v, k + v GROUPING SETS ((k, k + v), (v)))",
            Shape::Listed(Listed::Unordered),
        ),
        (
            "(SELECT count(*) FROM u GROUP BY k, v GROUPING SETS ((k)))",
            Shape::Listed(Listed::Unset),
        ),
        (
            "(SELECT count(*) FROM u GROUP BY k + 1, v GROUPING SETS ((k + 1), (v), (1 + k)))",
            Shape::Listed(Listed::Alike),
        ),
    ] {
        let error = regroup_in(&mut parsed(sql), true).expect("refused");
        assert_eq!(error.to_string(), shape.refusal().to_string(), "{sql}");
    }
}

#[tokio::test]
async fn the_native_door_plans_the_sets_with_the_list_keys_first() {
    let ctx = SessionContext::new();
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("v", DataType::Int64, true),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![
                Some(1),
                Some(1),
                None,
                Some(2),
                Some(3),
            ])),
            Arc::new(Int64Array::from(vec![
                Some(10),
                Some(20),
                Some(10),
                Some(20),
                None,
            ])),
        ],
    )
    .expect("batch");
    let table = MemTable::try_new(schema, vec![vec![batch]]).expect("memtable");
    ctx.register_table("u", Arc::new(table)).expect("register");
    let catalogs = CatalogRegistry::new();
    let belt = PreExecute::new(&ctx, &catalogs);
    let plan = belt
        .plan("SELECT k, v, count(*) AS n FROM u GROUP BY v, k GROUPING SETS ((k), (v))")
        .await
        .expect("plans");
    let shown = plan.display_indent().to_string();
    let sets = shown.find("GROUPING SETS").expect("grouping sets planned");
    let tail = shown.get(sets..).unwrap_or_default();
    let (v, k) = (tail.find("u.v").expect("v"), tail.find("u.k").expect("k"));
    assert!(v < k, "{shown}");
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
    assert_eq!(rows, 7);
    let error = belt
        .plan("SELECT k, v, count(*) AS n FROM u GROUP BY k, v GROUPING SETS ((k))")
        .await
        .expect_err("refused");
    assert_eq!(
        error.to_string(),
        Shape::Listed(Listed::Unset).refusal().to_string()
    );
}

fn sides(sql: &str) -> [Result<(), Shape>; 2] {
    let dialect = DatabricksDialect {};
    let state = SessionContext::new().state();
    let rules = Rules {
        ordinal: true,
        aliases: true,
        verified: &[],
        grouping_id: true,
        aggregates: state.aggregate_functions(),
    };
    let toks = super::significant(sql, &dialect)
        .ok()
        .flatten()
        .expect("tokenizes");
    let scope = super::Scope {
        dialect: &dialect,
        rules,
    };
    let text = super::next_edit(sql, &toks, scope).map(|_| ());
    let mut parsed = Parser::parse_sql(&dialect, sql).expect("parses");
    let tree = parsed
        .iter_mut()
        .try_for_each(|statement| super::regroup_statement(statement, rules));
    [text, tree]
}

fn refused_on_both_sides(cases: &[String], shape: Shape) {
    for sql in cases {
        assert_eq!(sides(sql), [Err(shape), Err(shape)], "{sql}");
        match regroup(sql, &DatabricksDialect {}, true) {
            Some(Err(error)) => assert_eq!(error.to_string(), shape.refusal().to_string(), "{sql}"),
            other => panic!("{sql}: expected the {shape:?} refusal, got {other:?}"),
        }
    }
}

#[test]
fn keys_over_the_same_columns_written_differently_are_refused_on_both_sides() {
    let pairs = [
        ("k % 2", "mod(k, 2)"),
        ("nvl(k, 0)", "coalesce(k, 0)"),
        ("ifnull(k, 0)", "coalesce(k, 0)"),
        ("k != 1", "NOT (k = 1)"),
        ("ceil(k)", "ceiling(k)"),
        ("-k", "negative(k)"),
        ("power(k, 2)", "pow(k, 2)"),
        ("k > 1", "1 < k"),
        ("k BETWEEN 1 AND 2", "k >= 1 AND k <= 2"),
        ("CAST(k AS BIGINT)", "bigint(k)"),
        ("abs(k)", "abs(u.k)"),
    ];
    let mut cases = Vec::new();
    for (key, other) in pairs {
        let sets = format!("GROUPING SETS (({key}), (v), ({other}))");
        cases.push(format!(
            "SELECT {key} AS a, v, count(*) AS n FROM u GROUP BY {key}, v {sets}"
        ));
        cases.push(format!(
            "SELECT {key} AS a, count(*) AS n FROM u GROUP BY {key}, {other} \
             GROUPING SETS (({key}), ({other}))"
        ));
        cases.push(format!(
            "INSERT INTO t2 SELECT {key}, v FROM u GROUP BY {key}, v {sets}"
        ));
        cases.push(format!(
            "CREATE TABLE t3 AS SELECT {key} AS a, v FROM u GROUP BY {key}, v {sets}"
        ));
    }
    for other in ["+k", "(k)", "CAST(k AS INT)", "int(+(k))", "positive(u.k)"] {
        cases.push(format!("{G}k, v GROUPING SETS ((k), (v), ({other}))"));
    }
    for other in [
        "k IN (SELECT k FROM t)",
        "transform(array(k), x -> x + 1)",
        "count(*)",
    ] {
        cases.push(format!("{G}k, v GROUPING SETS ((k), (v), ({other}))"));
    }
    refused_on_both_sides(&cases, Shape::Listed(Listed::Alike));
    let mut expr = Parser::new(&DatabricksDialect {})
        .try_with_sql(
            "(SELECT count(*) FROM (SELECT k % 2 AS a FROM u GROUP BY k % 2, v \
             GROUPING SETS ((k % 2), (v), (mod(k, 2)))) x WHERE a IS NULL)",
        )
        .expect("tokenizes")
        .parse_expr()
        .expect("parses");
    let error = regroup_in(&mut expr, true).expect("refused");
    let text = Shape::Listed(Listed::Alike).refusal().to_string();
    assert_eq!(error.to_string(), text);
    assert!(
        text.contains("written differently over the same columns"),
        "{text}"
    );
}

#[test]
fn a_key_that_names_a_select_alias_is_refused_on_both_sides() {
    let cases = [
        "SELECT k AS a, v, grouping_id() AS g, count(*) AS n FROM u GROUP BY k, v \
         GROUPING SETS ((k), (v), (a))",
        "SELECT k AS a, v, count(*) AS n FROM u GROUP BY a, v GROUPING SETS ((a), (v))",
        "SELECT k AS a, v, count(*) AS n FROM u GROUP BY k, v GROUPING SETS ((k), (v), (A))",
        "SELECT k a, v FROM u GROUP BY k, v GROUPING SETS ((k), (v), (`a`))",
        "SELECT k AS a, v FROM u GROUP BY k, v GROUPING SETS ((k), (v), (a + 0))",
        "SELECT k AS k, v, count(*) AS n FROM u GROUP BY k, v GROUPING SETS ((k), (v))",
        "SELECT k + 1 AS v, v AS w FROM u GROUP BY k, v GROUPING SETS ((k), (v))",
        "INSERT INTO t2 SELECT k AS a, v FROM u GROUP BY k, v GROUPING SETS ((k), (v), (a))",
    ]
    .map(String::from);
    refused_on_both_sides(&cases, Shape::Listed(Listed::Alias));
    let mut expr = Parser::new(&DatabricksDialect {})
        .try_with_sql(
            "(SELECT count(*) FROM (SELECT k AS a, v FROM u GROUP BY k, v \
             GROUPING SETS ((k), (v), (a))) x)",
        )
        .expect("tokenizes")
        .parse_expr()
        .expect("parses");
    let error = regroup_in(&mut expr, true).expect("refused");
    let text = Shape::Listed(Listed::Alias).refusal().to_string();
    assert_eq!(error.to_string(), text);
    assert!(
        text.contains("a key that names a select-list alias"),
        "{text}"
    );
}

#[test]
fn keys_over_other_columns_or_not_reducing_to_the_column_still_answer() {
    let cases = [
        (
            "SELECT k % 2 AS a, v, grouping_id() AS g, count(*) AS n FROM u GROUP BY ",
            "k % 2, v GROUPING SETS ((v), (k % 2))",
            "GROUPING SETS ((k % 2), (v))",
        ),
        (
            "SELECT k % 2 AS a, k, grouping_id() AS g, count(*) AS n FROM u GROUP BY ",
            "k % 2, k GROUPING SETS ((k % 2), (k), ())",
            "GROUPING SETS ((k % 2), (k), ())",
        ),
        (
            "SELECT ceil(k) AS c, k, grouping_id() AS g, count(*) AS n FROM u GROUP BY ",
            "ceil(k), k GROUPING SETS ((k), (ceil(k)))",
            "GROUPING SETS ((ceil(k)), (k))",
        ),
        (
            "SELECT k AS a, v, count(*) AS n FROM u GROUP BY ",
            "k, v GROUPING SETS ((k), (v), (u.k))",
            "GROUPING SETS ((k), (v), (u.k))",
        ),
    ];
    for dialect in [&DatabricksDialect {} as &dyn Dialect, &GenericDialect {}] {
        for (head, hive, standard) in cases {
            let sql = format!("{head}{hive}");
            assert_eq!(
                rewritten(&sql, dialect),
                format!("{head}{standard}"),
                "{sql}"
            );
        }
    }
    for (head, hive, _) in cases {
        assert_eq!(sides(&format!("{head}{hive}")), [Ok(()), Ok(())], "{hive}");
    }
}

#[test]
fn physical_keys_survive_a_second_alias_during_the_collision_check() {
    for sets in ["(k), (a)", "(a), (k)", "(k), (v), (a)"] {
        let source = format!("SELECT k AS a, max(k) AS k FROM u GROUP BY GROUPING SETS ({sets})");
        for sql in [source.clone(), format!("INSERT INTO t {source}")] {
            let Some(Err(error)) = regroup(&sql, &DatabricksDialect {}, true) else {
                panic!("missed the alias collision in {sql}");
            };
            assert!(error.to_string().contains("GROUPING-SET-ALIAS-KEY-1"));
        }
    }
    let control = "SELECT k AS a, max(k) AS k FROM u GROUP BY GROUPING SETS ((k), (v))";
    assert!(regroup(control, &DatabricksDialect {}, true).is_none());
}

mod collisions;
