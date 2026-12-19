use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion::sql::parser::DFParser;
use datafusion::sql::sqlparser::dialect::{DatabricksDialect, GenericDialect};
use datafusion::sql::sqlparser::parser::Parser;

use super::{CARD, refuse_fragment, rewrite_expr, rewrite_sql};

const REWRITTEN: [(&str, &str); 16] = [
    (
        "SELECT '雪' FROM t WHERE x IN ((SELECT 'é'))\r\nAND /* 🦀 */ y NOT IN ((SELECT 2))",
        "SELECT '雪' FROM t WHERE x = (SELECT 'é')\r\nAND /* 🦀 */ y <> (SELECT 2)",
    ),
    (
        "SELECT id FROM t WHERE x NOT IN ((SELECT y FROM u))",
        "SELECT id FROM t WHERE x <> (SELECT y FROM u)",
    ),
    (
        "SELECT id FROM t WHERE x IN ((SELECT y FROM u WHERE y = 2))",
        "SELECT id FROM t WHERE x = (SELECT y FROM u WHERE y = 2)",
    ),
    (
        "SELECT id FROM t WHERE x IN (((SELECT y FROM u)))",
        "SELECT id FROM t WHERE x = ((SELECT y FROM u))",
    ),
    (
        "select id from t where x not in ((select y from u where y > 9))",
        "select id from t where x <> (select y from u where y > 9)",
    ),
    (
        "SELECT id FROM t WHERE NOT (x IN ((SELECT y FROM u)))",
        "SELECT id FROM t WHERE NOT (x = (SELECT y FROM u))",
    ),
    (
        "SELECT id, x NOT IN ((SELECT y FROM u)) AS a FROM t",
        "SELECT id, x <> (SELECT y FROM u) AS a FROM t",
    ),
    (
        "SELECT id FROM t WHERE x IN ((SELECT max(y) FROM hc.ns.u WHERE hc.ns.u.y > 0)) OR id = 3",
        "SELECT id FROM t WHERE x = (SELECT max(y) FROM hc.ns.u WHERE hc.ns.u.y > 0) OR id = 3",
    ),
    (
        "SELECT id FROM t WHERE x IN ((WITH c AS (SELECT y FROM u) SELECT c.y FROM c))",
        "SELECT id FROM t WHERE x = (WITH c AS (SELECT y FROM u) SELECT c.y FROM c)",
    ),
    (
        "SELECT id FROM t WHERE x IN ((SELECT 2))",
        "SELECT id FROM t WHERE x = (SELECT 2)",
    ),
    (
        "SELECT id FROM t WHERE x IN ((SELECT y FROM u WHERE y NOT IN ((SELECT v.y FROM u AS v))))",
        "SELECT id FROM t WHERE x = (SELECT y FROM u WHERE y <> (SELECT v.y FROM u AS v))",
    ),
    (
        "INSERT INTO t2 SELECT * FROM t WHERE x NOT IN ((SELECT y FROM u)) AND \
         (x NOT IN (SELECT y FROM u) OR id = 3)",
        "INSERT INTO t2 SELECT * FROM t WHERE x <> (SELECT y FROM u) AND \
         (x NOT IN (SELECT y FROM u) OR id = 3)",
    ),
    (
        "SELECT id FROM t WHERE x IN ((SELECT y FROM u))) ORDER",
        "SELECT id FROM t WHERE x = (SELECT y FROM u)) ORDER",
    ),
    (
        "INSERT INTO t2 SELECT id, CAST(x NOT IN ((SELECT y FROM u)) AS INT) FROM t",
        "INSERT INTO t2 SELECT id, CAST(x <> (SELECT y FROM u) AS INT) FROM t",
    ),
    (
        "MERGE INTO t2 USING (SELECT * FROM t WHERE x NOT IN ((SELECT y FROM u))) q ON t2.id = q.id WHEN NOT MATCHED THEN INSERT *",
        "MERGE INTO t2 USING (SELECT * FROM t WHERE x <> (SELECT y FROM u)) q ON t2.id = q.id WHEN NOT MATCHED THEN INSERT *",
    ),
    (
        "SELECT t.id FROM t JOIN u AS v ON t.x = v.y AND t.x IN ((SELECT y FROM u))",
        "SELECT t.id FROM t JOIN u AS v ON t.x = v.y AND t.x = (SELECT y FROM u)",
    ),
];

const UNCHANGED: [&str; 7] = [
    "SELECT id FROM t WHERE x IN (SELECT y FROM u)",
    "SELECT id FROM t WHERE x NOT IN (SELECT y FROM u) OR id = 3",
    "SELECT id FROM t WHERE x IN ((SELECT y FROM u), 3)",
    "SELECT id FROM t WHERE x IN ((2))",
    "SELECT id FROM t WHERE x IN (1, 2)",
    "SELECT id FROM t WHERE x = (SELECT y FROM u)",
    "INSERT INTO t2 VALUES (1, 2)",
];

const REFUSED: [(&str, &str); 12] = [
    (
        "SELECT id FROM t WHERE x IN ((SELECT y FROM u WHERE u.y = t.x))",
        "outer query",
    ),
    (
        "SELECT id FROM t WHERE x NOT IN ((SELECT y FROM u WHERE EXISTS (SELECT 1 FROM s WHERE s.k = t.x)))",
        "outer query",
    ),
    ("SELECT id FROM t WHERE x IN ((SELECT x))", "outer query"),
    (
        "SELECT id FROM t WHERE x IN ((SELECT t.x FROM u))",
        "outer query",
    ),
    (
        "SELECT id, x IN ((SELECT y FROM u)) FROM t",
        "without an alias",
    ),
    (
        "SELECT id, CAST(x NOT IN ((SELECT y FROM u WHERE y > 9)) AS INT) FROM t",
        "without an alias",
    ),
    (
        "SELECT id FROM t WHERE x IN ((SELECT y FROM u WHERE u.y = t.x))) ORDER",
        "outer query",
    ),
    (
        "MERGE INTO t2 USING t q ON t2.id = q.id WHEN NOT MATCHED AND q.x NOT IN ((SELECT y FROM u)) THEN INSERT *",
        "UNSUPPORTED_MERGE_CONDITION.SUBQUERY",
    ),
    (
        "MERGE INTO t2 USING t q ON t2.id = q.id AND q.x IN ((SELECT y FROM u)) WHEN MATCHED THEN DELETE",
        "UNSUPPORTED_MERGE_CONDITION.SUBQUERY",
    ),
    (
        "SELECT t.id FROM t LEFT JOIN u AS v ON t.x = v.y AND t.x IN ((SELECT y FROM u))",
        "outer join",
    ),
    (
        "CREATE TABLE t3 AS SELECT id, x IN ((SELECT y FROM u)) FROM t",
        "without an alias",
    ),
    (
        "INSERT INTO t2 SELECT * FROM (SELECT id, x IN ((SELECT y FROM u)) FROM t)",
        "without an alias",
    ),
];

#[test]
fn a_one_element_list_holding_a_query_becomes_a_scalar_comparison() {
    for (sql, expected) in REWRITTEN {
        let text = rewrite_sql(sql, &DatabricksDialect {}, true)
            .expect(sql)
            .expect(sql);
        assert_eq!(text, expected, "{sql}");
    }
}

#[test]
fn a_comment_or_spaces_inside_the_list_do_not_hide_it() {
    let sql = "SELECT id FROM t WHERE x IN /* c */ ( (SELECT y FROM u) )";
    let text = rewrite_sql(sql, &DatabricksDialect {}, true)
        .expect("rewritten")
        .expect("not refused");
    let parsed = Parser::parse_sql(&DatabricksDialect {}, &text).expect("parses");
    let wanted = Parser::parse_sql(
        &DatabricksDialect {},
        "SELECT id FROM t WHERE x = (SELECT y FROM u)",
    )
    .expect("parses");
    assert_eq!(parsed, wanted, "{text}");
}

#[test]
fn every_other_list_and_subquery_is_left_alone() {
    for sql in UNCHANGED {
        assert!(
            rewrite_sql(sql, &DatabricksDialect {}, true).is_none(),
            "{sql}"
        );
        assert!(
            rewrite_sql(sql, &GenericDialect {}, true).is_none(),
            "{sql}"
        );
    }
}

#[test]
fn a_correlated_subquery_and_an_unaliased_select_item_are_refused() {
    for (sql, reason) in REFUSED {
        let error = rewrite_sql(sql, &DatabricksDialect {}, true)
            .expect(sql)
            .expect_err(sql)
            .to_string();
        assert!(error.contains(CARD), "{sql}: {error}");
        assert!(error.contains(reason), "{sql}: {error}");
    }
}

const ANSI_OFF: &str = "spark.sql.ansi.enabled to false";

#[test]
fn with_ansi_off_every_rewritten_shape_is_refused_and_every_other_text_is_left_alone() {
    for (sql, _) in REWRITTEN {
        let error = rewrite_sql(sql, &DatabricksDialect {}, false)
            .expect(sql)
            .expect_err(sql)
            .to_string();
        assert!(error.contains(CARD), "{sql}: {error}");
        assert!(error.contains(ANSI_OFF), "{sql}: {error}");
    }
    for sql in UNCHANGED {
        assert!(
            rewrite_sql(sql, &DatabricksDialect {}, false).is_none(),
            "{sql}"
        );
    }
    for (sql, reason) in REFUSED {
        let error = rewrite_sql(sql, &DatabricksDialect {}, false)
            .expect(sql)
            .expect_err(sql)
            .to_string();
        assert!(error.contains(reason), "{sql}: {error}");
    }
    let mut expr = Parser::new(&DatabricksDialect {})
        .try_with_sql("x NOT IN ((SELECT y FROM u))")
        .and_then(|mut parser| parser.parse_expr())
        .expect("parses");
    let error = rewrite_expr(&mut expr, false).expect("refused").to_string();
    assert!(error.contains(ANSI_OFF), "{error}");
    assert_eq!(expr.to_string(), "x NOT IN ((SELECT y FROM u))");
}

#[test]
fn text_the_dialect_cannot_parse_skips_the_placement_refusals_but_not_the_others() {
    for (sql, expected) in [
        (
            "SELECT id, x IN ((SELECT y FROM u)) FROM t WHERE",
            "SELECT id, x = (SELECT y FROM u) FROM t WHERE",
        ),
        (
            "SELECT t.id FROM t LEFT JOIN u AS v ON t.x NOT IN ((SELECT y FROM u)) WHERE",
            "SELECT t.id FROM t LEFT JOIN u AS v ON t.x <> (SELECT y FROM u) WHERE",
        ),
    ] {
        assert!(
            Parser::parse_sql(&DatabricksDialect {}, sql).is_err(),
            "{sql}"
        );
        let text = rewrite_sql(sql, &DatabricksDialect {}, true)
            .expect(sql)
            .expect(sql);
        assert_eq!(text, expected, "{sql}");
        let error = rewrite_sql(sql, &DatabricksDialect {}, false)
            .expect(sql)
            .expect_err(sql)
            .to_string();
        assert!(error.contains(ANSI_OFF), "{sql}: {error}");
    }
    for (sql, reason) in [
        (
            "SELECT id, x IN ((SELECT y FROM u WHERE u.y = t.x)) FROM t WHERE",
            "outer query",
        ),
        (
            "MERGE INTO t2 USING t q ON t2.id = q.id AND q.x IN ((SELECT y FROM u)) WHEN",
            "UNSUPPORTED_MERGE_CONDITION.SUBQUERY",
        ),
    ] {
        assert!(
            Parser::parse_sql(&DatabricksDialect {}, sql).is_err(),
            "{sql}"
        );
        let error = rewrite_sql(sql, &DatabricksDialect {}, true)
            .expect(sql)
            .expect_err(sql)
            .to_string();
        assert!(error.contains(reason), "{sql}: {error}");
    }
}

#[test]
fn a_parsed_expression_is_rewritten_the_same_way() {
    for (text, expected) in [
        (
            "x NOT IN ((SELECT y FROM u))",
            Some("x <> (SELECT y FROM u)"),
        ),
        ("x IN ((SELECT y FROM u))", Some("x = (SELECT y FROM u)")),
        ("x IN (SELECT y FROM u)", Some("x IN (SELECT y FROM u)")),
        ("x IN ((SELECT y FROM u WHERE u.y = t.x))", None),
    ] {
        let mut expr = Parser::new(&DatabricksDialect {})
            .try_with_sql(text)
            .and_then(|mut parser| parser.parse_expr())
            .expect("parses");
        let refusal = rewrite_expr(&mut expr, true);
        match expected {
            Some(expected) => {
                assert!(refusal.is_none(), "{text}: {refusal:?}");
                assert_eq!(expr.to_string(), expected, "{text}");
            }
            None => assert!(
                refusal.is_some_and(|error| error.to_string().contains(CARD)),
                "{text}"
            ),
        }
    }
}

async fn context() -> SessionContext {
    let ctx = SessionContext::new();
    for sql in [
        "CREATE TABLE t AS SELECT * FROM (VALUES (1, 1), (2, 2), (3, 3)) AS v(id, x)",
        "CREATE TABLE u AS SELECT * FROM (VALUES (1), (2)) AS v(y)",
    ] {
        ctx.sql(sql).await.unwrap().collect().await.unwrap();
    }
    ctx
}

#[tokio::test]
async fn the_native_door_plans_the_scalar_comparison_and_refuses_the_correlated_form() {
    let ctx = context().await;
    let catalogs = crate::catalog_state::CatalogRegistry::new();
    let belt = crate::PreExecute::new(&ctx, &catalogs);
    for (sql, same_as) in [
        (
            "SELECT id FROM t WHERE x NOT IN ((SELECT y FROM u WHERE y > 9))",
            "SELECT id FROM t WHERE x <> (SELECT y FROM u WHERE y > 9)",
        ),
        (
            "SELECT id FROM t WHERE x IN ((SELECT y FROM u WHERE y = 2))",
            "SELECT id FROM t WHERE x = (SELECT y FROM u WHERE y = 2)",
        ),
        (
            "SELECT id FROM t WHERE x IN (SELECT y FROM u)",
            "SELECT id FROM t WHERE x IN (SELECT y FROM u)",
        ),
    ] {
        let actual = belt.plan(sql).await.unwrap();
        let expected = ctx.state().create_logical_plan(same_as).await.unwrap();
        assert_eq!(
            expected.display_indent_schema().to_string(),
            actual.display_indent_schema().to_string(),
            "{sql}"
        );
    }
    let error = belt
        .plan("SELECT id FROM t WHERE x IN ((SELECT y FROM u WHERE u.y = t.x))")
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains(CARD), "{error}");
}

#[tokio::test]
async fn the_native_door_with_ansi_off_refuses_the_list_before_planning() {
    let ctx = SessionContext::new_with_config(crate::spark_nullable::with_partition_pruning_ansi(
        SessionConfig::new(),
        false,
    ));
    for sql in [
        "CREATE TABLE t AS SELECT * FROM (VALUES (1, 1), (2, 2), (3, 3)) AS v(id, x)",
        "CREATE TABLE u AS SELECT * FROM (VALUES (1), (2)) AS v(y)",
    ] {
        ctx.sql(sql).await.unwrap().collect().await.unwrap();
    }
    let catalogs = crate::catalog_state::CatalogRegistry::new();
    let belt = crate::PreExecute::new(&ctx, &catalogs);
    for sql in [
        "SELECT id FROM t WHERE x IN ((SELECT y FROM u WHERE y = 2))",
        "SELECT id, x NOT IN ((SELECT y FROM u WHERE y > 9)) AS a FROM t",
    ] {
        let error = belt.plan(sql).await.unwrap_err().to_string();
        assert!(error.contains(ANSI_OFF), "{sql}: {error}");
    }
    let plain = "SELECT id FROM t WHERE x = (SELECT y FROM u WHERE y = 2)";
    assert!(belt.plan(plain).await.is_ok(), "{plain}");
}

#[test]
fn a_dataframe_expression_holding_the_list_is_refused() {
    for (sql, refused) in [
        ("SELECT (x IN ((SELECT y FROM u))\n) AS _repark_expr", true),
        (
            "SELECT (x NOT IN ((SELECT y FROM u WHERE y = 2))\n) AS _repark_expr",
            true,
        ),
        ("SELECT (x IN (SELECT y FROM u)\n) AS _repark_expr", false),
        ("SELECT (x + 1\n) AS _repark_expr", false),
    ] {
        let mut statements =
            DFParser::parse_sql_with_dialect(sql, &DatabricksDialect {}).expect("parses");
        let statement = statements.pop_front().expect("one statement");
        let error = refuse_fragment(&statement);
        assert_eq!(error.is_some(), refused, "{sql}");
        if let Some(error) = error {
            assert!(
                error.to_string().contains("DataFrame expression"),
                "{error}"
            );
        }
    }
}
