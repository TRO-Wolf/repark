use datafusion::sql::sqlparser::ast::{Expr, Statement};
use datafusion::sql::sqlparser::dialect::GenericDialect;
use datafusion::sql::sqlparser::parser::Parser;

use super::super::plain::{try_allowed_plain_identity_or_update, try_allowed_update_in};
use super::super::{rewrite_target_refs_in_expr, try_allowed_delete_in};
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
        "DELETE FROM ice.ns.t WHERE EXISTS (SELECT 1 FROM ice.ns.su AS t WHERE t.k = ice.ns.t.k AND t.y > 20)",
        "DELETE FROM ice.ns.t WHERE NOT EXISTS (SELECT 1 FROM ice.ns.su AS t WHERE t.k = ice.ns.t.k)",
        "DELETE FROM ice.ns.t WHERE EXISTS (SELECT 1 FROM ice.ns.su T WHERE T.k = ice.ns.t.k)",
        "DELETE FROM ice.ns.t WHERE k IN (SELECT t.k FROM ice.ns.su AS t WHERE t.k = ice.ns.t.k)",
        "DELETE FROM ice.ns.t WHERE k NOT IN (SELECT t.k FROM ice.ns.su AS t WHERE t.k = ice.ns.t.k)",
        "DELETE FROM ice.ns.t WHERE EXISTS (SELECT 1 FROM ice.ns2.t WHERE t.k = ice.ns.t.k)",
        "DELETE FROM ice.ns.t WHERE b IN (SELECT ice.ns.t.b FROM ice.ns.t WHERE ice.ns.t.id = 1)",
        "DELETE FROM ice.ns.t AS a WHERE EXISTS (SELECT 1 FROM ice.ns.su AS a WHERE a.k = ice.ns.t.k)",
        "DELETE FROM ice.ns.t AS a WHERE EXISTS (SELECT 1 FROM ice.ns.su AS q WHERE q.k = ice.ns.t.k)",
    ] {
        assert!(!delete_allowed(sql), "must decline {sql:?}");
        assert!(!meta_target(sql), "metadata delete must decline {sql:?}");
    }
}

#[test]
fn an_update_whose_subquery_names_an_aliased_target_in_full_is_declined() {
    for sql in [
        "UPDATE ice.ns.t AS a SET v = -1 WHERE b IN (SELECT ice.ns.t.b FROM ice.ns.t WHERE ice.ns.t.id = 1)",
        "UPDATE ice.ns.t SET v = -1 WHERE b IN (SELECT ice.ns.t.b FROM ice.ns.t WHERE ice.ns.t.id = 1)",
        "UPDATE ice.ns.t AS a SET b = k IN (SELECT ice.ns.t.k FROM ice.ns.t) WHERE id > 0",
    ] {
        assert!(!update_allowed(sql), "must decline {sql:?}");
    }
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
    assert!(meta_target(
        "DELETE FROM ice.ns.t AS a WHERE ice.ns.t.id >= 4"
    ));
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
