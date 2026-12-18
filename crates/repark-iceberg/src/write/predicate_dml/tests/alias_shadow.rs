use datafusion::sql::sqlparser::ast::{Expr, Statement};
use datafusion::sql::sqlparser::dialect::GenericDialect;
use datafusion::sql::sqlparser::parser::Parser;

use datafusion::prelude::SessionContext;
use iceberg::TableIdent;

use super::super::plain::{try_allowed_plain_identity_or_update, try_allowed_update_in};
use super::super::target_scope::refuse_inner_alias_column;
use super::super::{PredicateDmlSpec, rewrite_target_refs_in_expr, try_allowed_delete_in};
use crate::write::meta_delete::try_meta_delete_target;

fn parse_statement(sql: &str) -> Statement {
    Parser::parse_sql(&GenericDialect {}, sql)
        .unwrap_or_else(|error| panic!("{sql:?} must parse: {error}"))
        .remove(0)
}

fn parse_expr(sql: &str) -> Expr {
    Parser::new(&GenericDialect {})
        .try_with_sql(sql)
        .and_then(|mut parser| parser.parse_expr())
        .unwrap_or_else(|error| panic!("{sql:?} must parse: {error}"))
}

fn delete_allowed(sql: &str) -> bool {
    try_allowed_delete_in(&parse_statement(sql))
        .unwrap_or_else(|error| panic!("{sql:?}: {error}"))
        .is_some()
}

fn meta_target(sql: &str) -> bool {
    try_meta_delete_target(&parse_statement(sql))
        .unwrap_or_else(|error| panic!("{sql:?}: {error}"))
        .is_some()
}

fn update_allowed(sql: &str) -> bool {
    let statement = parse_statement(sql);
    try_allowed_update_in(&statement)
        .unwrap_or_else(|error| panic!("{sql:?}: {error}"))
        .is_some()
        || try_allowed_plain_identity_or_update(&statement)
            .unwrap_or_else(|error| panic!("{sql:?}: {error}"))
            .is_some()
}

#[test]
fn a_full_target_name_under_a_relation_of_the_alias_name_is_declined() {
    for sql in [
        "DELETE FROM ice.ns.t WHERE EXISTS (SELECT 1 FROM ice.ns2.t WHERE t.k = ice.ns.t.k)",
        "DELETE FROM ice.ns.t WHERE b IN (SELECT ice.ns.t.b FROM ice.ns.t WHERE ice.ns.t.id = 1)",
    ] {
        assert!(!delete_allowed(sql), "must decline {sql:?}");
        assert!(!meta_target(sql), "metadata delete must decline {sql:?}");
    }
    for sql in [
        "DELETE FROM ice.ns.t WHERE EXISTS (SELECT 1 FROM ice.ns.su AS t WHERE t.k = ice.ns.t.k AND t.y > 20)",
        "DELETE FROM ice.ns.t WHERE NOT EXISTS (SELECT 1 FROM ice.ns.su AS t WHERE t.k = ice.ns.t.k)",
        "DELETE FROM ice.ns.t WHERE EXISTS (SELECT 1 FROM ice.ns.su T WHERE T.k = ice.ns.t.k)",
        "DELETE FROM ice.ns.t WHERE k IN (SELECT t.k FROM ice.ns.su AS t WHERE t.k = ice.ns.t.k)",
        "DELETE FROM ice.ns.t WHERE k NOT IN (SELECT t.k FROM ice.ns.su AS t WHERE t.k = ice.ns.t.k)",
        "DELETE FROM ice.ns.ice WHERE EXISTS (SELECT 1 FROM ice.ns.sv AS ice WHERE ice.k = ice.ns.ice.k)",
    ] {
        let statement = parse_statement(sql);
        for refused in [
            try_allowed_delete_in(&statement).err(),
            try_meta_delete_target(&statement).err(),
        ] {
            assert!(
                refused.is_some_and(|error| crate::write::qualifier_capture::is_refusal(&error)),
                "{sql:?} must meet the qualifier-capture refusal"
            );
        }
    }
}

#[test]
fn an_update_whose_subquery_names_an_aliased_target_in_full_is_declined() {
    for sql in [
        "UPDATE ice.ns.t AS a SET v = -1 WHERE b IN (SELECT ice.ns.t.b FROM ice.ns.t WHERE ice.ns.t.id = 1)",
        "UPDATE ice.ns.t SET v = -1 WHERE b IN (SELECT ice.ns.t.b FROM ice.ns.t WHERE ice.ns.t.id = 1)",
    ] {
        assert!(!update_allowed(sql), "must decline {sql:?}");
    }
}

#[test]
fn a_declined_set_value_meets_the_set_subquery_refusal() {
    for sql in [
        "UPDATE ice.ns.t AS a SET b = k IN (SELECT ice.ns.t.k FROM ice.ns.t) WHERE id > 0",
        "UPDATE ice.ns.t SET b = EXISTS (SELECT ice.ns.t.k FROM ice.ns.t WHERE ice.ns.t.id = 1) WHERE id = 2",
    ] {
        let error = try_allowed_plain_identity_or_update(&parse_statement(sql))
            .err()
            .unwrap_or_else(|| panic!("{sql:?} must refuse"));
        assert!(
            error
                .to_string()
                .contains("UPDATE with SET column = (SELECT ...) is not supported"),
            "{sql:?}: {error}"
        );
    }
}

#[tokio::test]
async fn a_subquery_column_named_like_the_alias_refuses_the_plan() {
    let ctx = SessionContext::new();
    for sql in [
        "CREATE TABLE tv AS SELECT 1 AS k, 25 AS y, named_struct('k', 1) AS t",
        "CREATE TABLE su AS SELECT 1 AS k, 25 AS y",
        "CREATE TABLE scratch AS SELECT 1 AS k, 10 AS v",
    ] {
        ctx.sql(sql)
            .await
            .unwrap_or_else(|error| panic!("{sql}: {error}"))
            .collect()
            .await
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
    }
    let spec = PredicateDmlSpec::identity(
        TableIdent::from_strs(["ns", "t"]).unwrap_or_else(|error| panic!("{error}")),
        "t".to_string(),
        String::new(),
    );
    let plan = |relation: &str| {
        format!(
            "SELECT k FROM scratch AS t WHERE EXISTS (SELECT 1 FROM {relation} AS q WHERE q.k = t.k)"
        )
    };
    let captured = ctx
        .sql(&plan("tv"))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let error = refuse_inner_alias_column(captured.logical_plan(), &spec)
        .err()
        .unwrap_or_else(|| panic!("a struct column `t` of the subquery must refuse"));
    assert!(
        error
            .to_string()
            .contains("DELETE with a subquery in its WHERE clause is refused")
    );
    let control = ctx
        .sql(&plan("su"))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert!(refuse_inner_alias_column(control.logical_plan(), &spec).is_ok());
}

#[test]
fn a_full_target_name_outside_the_shadow_still_rewrites() {
    for sql in [
        "DELETE FROM ice.ns.t WHERE EXISTS (SELECT 1 FROM ice.ns.su AS q WHERE q.k = ice.ns.t.k AND q.y > 20)",
        "DELETE FROM ice.ns.t WHERE NOT EXISTS (SELECT 1 FROM ice.ns.su AS q WHERE q.k = ice.ns.t.k)",
        "DELETE FROM ice.ns.t WHERE EXISTS (SELECT 1 FROM ice.ns.sk WHERE sk.k = ice.ns.t.k)",
        "DELETE FROM ice.ns.t WHERE ice.ns.t.k IN (SELECT t.k FROM ice.ns.su AS t WHERE t.y > 20)",
        "DELETE FROM ice.ns.t WHERE EXISTS (SELECT 1 FROM ice.ns.su AS t WHERE t.k = 2)",
    ] {
        assert!(delete_allowed(sql), "must allow {sql:?}");
    }
    assert!(meta_target("DELETE FROM ice.ns.t WHERE ice.ns.t.id >= 4"));
    assert!(update_allowed(
        "UPDATE ice.ns.t SET v = -1 WHERE ice.ns.t.k IN (SELECT t.k FROM ice.ns.su AS t WHERE t.y > 20)"
    ));
}

#[test]
fn the_shadow_is_read_per_subquery_scope() {
    let parts = ["ice".to_string(), "ns".to_string(), "t".to_string()];
    let mut above = parse_expr(
        "EXISTS (SELECT 1 FROM ice.ns.su AS t WHERE EXISTS \
         (SELECT 1 FROM ice.ns.s1 AS q WHERE q.x = ice.ns.t.k))",
    );
    let before = above.to_string();
    assert!(!rewrite_target_refs_in_expr(&mut above, &parts, "t"));
    assert_eq!(above.to_string(), before);
    let mut sibling = parse_expr(
        "EXISTS (SELECT 1 FROM ice.ns.sk AS t WHERE t.y > 0) AND \
         EXISTS (SELECT 1 FROM ice.ns.su AS q WHERE q.k = ice.ns.t.k)",
    );
    assert!(rewrite_target_refs_in_expr(&mut sibling, &parts, "t"));
    assert!(sibling.to_string().contains("q.k = t.k"));
}
