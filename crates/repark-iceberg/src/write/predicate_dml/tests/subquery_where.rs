use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::catalog::{CatalogProvider, MemoryCatalogProvider, MemorySchemaProvider};
use datafusion::datasource::MemTable;
use datafusion::prelude::SessionContext;
use datafusion::sql::TableReference;
use datafusion::sql::sqlparser::ast::Statement;
use datafusion::sql::sqlparser::dialect::GenericDialect;
use datafusion::sql::sqlparser::parser::Parser;
use iceberg::{NamespaceIdent, TableIdent};

use super::super::PredicateDmlSpec;
use super::super::subquery_where::{
    identity_matches_spark, refuse_dml_subquery_predicate, try_allowed_subquery_where,
};

const ROUTED: [&str; 10] = [
    "DELETE FROM ice.sales.t WHERE id = (SELECT max(id) FROM ice.sales.s)",
    "DELETE FROM ice.sales.t AS t WHERE id IN (SELECT id FROM ice.sales.s) AND v > 25",
    "DELETE FROM ice.sales.t AS t WHERE NOT (id IN (SELECT id FROM ice.sales.s))",
    "DELETE FROM ice.sales.t AS t WHERE CASE WHEN v > 2 THEN id IN (SELECT id FROM ice.sales.s) \
     ELSE false END",
    "DELETE FROM ice.sales.t AS t WHERE v = (SELECT max(v) FROM ice.sales.t)",
    "DELETE FROM ice.sales.t.branch_b WHERE id IN (SELECT x FROM (VALUES (1), (2)) AS v(x)) \
     OR v = 1",
    "UPDATE ice.sales.t AS t SET v = 5 WHERE id NOT IN (SELECT id FROM ice.sales.s)",
    "UPDATE ice.sales.t AS t SET v = v + 1 WHERE EXISTS (SELECT 1 FROM ice.sales.s AS s \
     WHERE s.id = t.id)",
    "UPDATE ice.sales.t AS t SET v = 5 WHERE id = (SELECT max(s.id) FROM ice.sales.s AS s \
     WHERE s.id = t.id)",
    "UPDATE ice.sales.t SET v = 5 WHERE id IN (SELECT id FROM ice.sales.s) \
     AND id NOT IN (SELECT w FROM ice.sales.s)",
];

const KEPT: [&str; 9] = [
    "DELETE FROM ice.sales.t WHERE id > ANY (SELECT id FROM ice.sales.s)",
    "UPDATE ice.sales.t SET v = 5 WHERE id <> ALL (SELECT id FROM ice.sales.s)",
    "UPDATE ice.sales.t SET v = (SELECT max(v) FROM ice.sales.s) WHERE id IN \
     (SELECT id FROM ice.sales.s)",
    "UPDATE ice.sales.t SET v = CASE WHEN id IN (SELECT id FROM ice.sales.s) THEN 1 ELSE 2 END \
     WHERE id IN (SELECT id FROM ice.sales.s)",
    "DELETE FROM ice.sales.t AS t WHERE id IN (SELECT ice.sales.t.id FROM ice.sales.t)",
    "DELETE FROM ice.sales.t WHERE id = 2",
    "DELETE FROM t WHERE id IN (SELECT id FROM s)",
    "UPDATE ice.sales.t SET v = 1 FROM ice.sales.s WHERE ice.sales.t.id IN \
     (SELECT id FROM ice.sales.s)",
    "SELECT id FROM ice.sales.t WHERE id IN (SELECT id FROM ice.sales.s)",
];

const DECORRELATED: [&str; 11] = [
    "i = (SELECT max(s.i) FROM ice.sales.s AS s WHERE s.k = t.k)",
    "i = (SELECT max(s.i) FROM ice.sales.s AS s WHERE s.k = t.k + 0)",
    "i IN (SELECT max(s.i) FROM ice.sales.s AS s WHERE s.k = t.k GROUP BY s.grp)",
    "EXISTS (SELECT 1 FROM ice.sales.s AS s WHERE s.k = t.k GROUP BY s.grp HAVING count(*) > 0)",
    "i IN (SELECT DISTINCT s.i FROM ice.sales.s AS s WHERE s.k = t.k)",
    "EXISTS (SELECT 1 FROM ice.sales.s AS s WHERE s.k = t.k OR s.i = t.i)",
    "i = (SELECT max(s.i) FROM ice.sales.s AS s WHERE s.k = t.k AND t.i > 25)",
    "EXISTS (SELECT 1 FROM ice.sales.s AS s WHERE s.k < t.k AND s.i > 25)",
    "i IN (SELECT i FROM ice.sales.s UNION SELECT 60)",
    "i IN (SELECT i FROM ice.sales.s WHERE i > (SELECT min(i) FROM ice.sales.s))",
    "EXISTS (SELECT max(i) FROM ice.sales.s WHERE k < 0)",
];

const DOMAIN_JOINED: [&str; 11] = [
    "i = (SELECT max(s.i) FROM ice.sales.s AS s WHERE s.k = t.k AND s.i > t.i - 100)",
    "i = (SELECT max(s.i) FROM ice.sales.s AS s WHERE s.k + 0 = t.k)",
    "i IN (SELECT max(s.i) FROM ice.sales.s AS s WHERE s.k < t.k)",
    "EXISTS (SELECT max(s.i) FROM ice.sales.s AS s WHERE s.k = t.k)",
    "i IN (SELECT DISTINCT s.i FROM ice.sales.s AS s WHERE s.k < t.k)",
    "EXISTS (SELECT 1 FROM ice.sales.s AS s WHERE s.k < t.k LIMIT 1)",
    "i = (SELECT max(s.i) FROM ice.sales.s AS s WHERE s.k = t.k OR s.k = 99)",
    "i = (SELECT max(s.i) + t.k - t.k FROM ice.sales.s AS s WHERE s.k = t.k)",
    "i IN (SELECT s.i FROM ice.sales.s AS s WHERE s.k = t.k UNION SELECT 60)",
    "EXISTS (SELECT 1 FROM ice.sales.s AS s WHERE s.k IN (SELECT s2.k FROM ice.sales.s AS s2 \
     WHERE s2.i = s.i) AND s.k = t.k)",
    "NOT EXISTS (SELECT 1 FROM ice.sales.s AS s WHERE s.k < t.k HAVING count(*) > 1)",
];

const IDENTITY_FORMS: [&str; 5] = [
    "UPDATE ice.sales.t SET v = 5 WHERE id IN (SELECT id FROM ice.sales.s)",
    "DELETE FROM ice.sales.t WHERE id IN (SELECT id FROM ice.sales.s)",
    "DELETE FROM ice.sales.t WHERE EXISTS (SELECT 1 FROM ice.sales.s WHERE s.id = t.id)",
    "DELETE FROM ice.sales.t WHERE id NOT IN (SELECT id FROM ice.sales.s)",
    "DELETE FROM ice.sales.t WHERE EXISTS (SELECT 1 FROM ice.sales.s WHERE s.id = 100)",
];

const REFUSED_EITHER_WAY: [&str; 6] = [
    "UPDATE ice.sales.t SET v = 5 WHERE id = (SELECT max(id) FROM ice.sales.s)",
    "UPDATE ice.sales.t SET v = 5 WHERE EXISTS (SELECT 1 FROM ice.sales.s WHERE s.id = t.id)",
    "UPDATE ice.sales.t SET v = 5 WHERE id NOT IN (SELECT id FROM ice.sales.s)",
    "DELETE FROM ice.sales.t WHERE id IN (SELECT id FROM ice.sales.s) AND v > 25",
    "UPDATE t SET v = 5 WHERE id IN (SELECT id FROM s)",
    "DELETE FROM t WHERE id IN (SELECT id FROM s)",
];

const PASSES_EITHER_WAY: [&str; 6] = [
    "DELETE FROM ice.sales.t",
    "DELETE FROM ice.sales.t WHERE id = 2",
    "UPDATE ice.sales.t SET v = 5 WHERE id IN (1, 3)",
    "UPDATE ice.sales.t SET v = (SELECT max(v) FROM ice.sales.s) WHERE id = 2",
    "SELECT id FROM ice.sales.t WHERE id IN (SELECT id FROM ice.sales.s)",
    "INSERT INTO ice.sales.t SELECT id, w FROM ice.sales.s WHERE id IN (SELECT id FROM ice.sales.t)",
];

const UPDATE_TEXT: &str = "UPDATE with a subquery in its WHERE clause is refused on \
     `ice.sales.t`: subquery predicates are silently mis-executed today — DataFusion's DML \
     planner decorrelates IN / NOT IN / EXISTS / ANY / ALL / correlated predicates into a \
     semi-join and then recovers NO filter for the Iceberg writer, so this statement would update \
     EVERY row of the table instead of only the matching ones (defect G3-E8, silent data loss). \
     Rewrite it as `MERGE INTO ice.sales.t AS target USING (<the subquery>) AS source ON <join \
     keys> WHEN MATCHED THEN UPDATE SET <assignments>` — the RePark-owned MERGE executor never \
     crosses that seam, and it is the dbt adapter's proven vehicle. Support returns when the \
     underlying fix lands; non-subquery UPDATE predicates are unaffected.";

const DELETE_TEXT: &str = "DELETE with a subquery in its WHERE clause is refused on \
     `ice.sales.t`: subquery predicates are silently mis-executed today — DataFusion's DML \
     planner decorrelates IN / NOT IN / EXISTS / ANY / ALL / correlated predicates into a \
     semi-join and then recovers NO filter for the Iceberg writer, so this statement would delete \
     EVERY row of the table instead of only the matching ones (defect G3-E8, silent data loss). \
     Rewrite it as `MERGE INTO ice.sales.t AS target USING (<the subquery>) AS source ON <join \
     keys> WHEN MATCHED THEN DELETE` — the RePark-owned MERGE executor never crosses that seam, \
     and it is the dbt adapter's proven vehicle. Support returns when the underlying fix lands; \
     non-subquery DELETE predicates are unaffected.";

fn parsed(sql: &str) -> Statement {
    Parser::parse_sql(&GenericDialect {}, sql)
        .unwrap_or_else(|error| panic!("{sql:?} must parse: {error}"))
        .remove(0)
}

fn refusal(sql: &str, identity_forms_execute: bool) -> String {
    refuse_dml_subquery_predicate(&parsed(sql), identity_forms_execute)
        .expect_err(sql)
        .to_string()
}

#[test]
fn the_identity_exemption_passes_the_allow_listed_forms_and_only_with_it() {
    for sql in IDENTITY_FORMS {
        refuse_dml_subquery_predicate(&parsed(sql), true)
            .unwrap_or_else(|error| panic!("{sql}: the exemption must pass it: {error}"));
        assert!(
            refusal(sql, false).contains("subquery predicates are silently mis-executed"),
            "{sql}"
        );
    }
}

#[test]
fn a_form_outside_the_allow_list_refuses_with_or_without_the_exemption() {
    for sql in REFUSED_EITHER_WAY {
        for identity_forms_execute in [true, false] {
            assert!(
                refusal(sql, identity_forms_execute)
                    .contains("subquery predicates are silently mis-executed"),
                "{sql}, exemption {identity_forms_execute}"
            );
        }
    }
}

#[test]
fn a_statement_with_no_subquery_in_a_dml_where_passes_with_or_without_the_exemption() {
    for sql in PASSES_EITHER_WAY {
        for identity_forms_execute in [true, false] {
            refuse_dml_subquery_predicate(&parsed(sql), identity_forms_execute).unwrap_or_else(
                |error| panic!("{sql}, exemption {identity_forms_execute}: {error}"),
            );
        }
    }
}

#[test]
fn the_refusal_text_is_the_g3_e8_text_for_both_verbs_and_the_fallback_target() {
    let update = refusal(
        "UPDATE ice.sales.t SET v = 5 WHERE id = (SELECT max(id) FROM ice.sales.s)",
        false,
    );
    assert_eq!(update, format!("Error during planning: {UPDATE_TEXT}"));
    let delete = refusal(
        "DELETE FROM ice.sales.t WHERE id = (SELECT max(id) FROM ice.sales.s)",
        false,
    );
    assert_eq!(delete, format!("Error during planning: {DELETE_TEXT}"));
    let fallback = refusal(
        "DELETE FROM (SELECT 1 AS id) AS x WHERE id IN (SELECT id FROM ice.sales.s)",
        false,
    );
    assert!(fallback.contains("is refused on `<table>`"), "{fallback}");
    assert!(
        fallback.contains("MERGE INTO <table> AS target"),
        "{fallback}"
    );
}

#[test]
fn the_spark_door_allow_list_takes_every_subquery_where_and_keeps_the_rest() {
    for sql in ROUTED {
        let allowed = try_allowed_subquery_where(&parsed(sql))
            .unwrap_or_else(|error| panic!("{sql}: {error}"))
            .unwrap_or_else(|| panic!("{sql}: the widened allow-list must take it"));
        assert_eq!(
            allowed.spec.assignments.is_some(),
            sql.starts_with("UPDATE"),
            "{sql}"
        );
    }
    for sql in KEPT {
        assert!(
            try_allowed_subquery_where(&parsed(sql))
                .unwrap_or_else(|error| panic!("{sql}: {error}"))
                .is_none(),
            "{sql}: must stay outside the widened allow-list"
        );
    }
}

fn decorrelation_ctx() -> SessionContext {
    let ctx = SessionContext::new();
    let catalog = Arc::new(MemoryCatalogProvider::new());
    catalog
        .register_schema("sales", Arc::new(MemorySchemaProvider::new()))
        .unwrap();
    ctx.register_catalog("ice", catalog);
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int32, true),
        Field::new("i", DataType::Int32, true),
        Field::new("grp", DataType::Int32, true),
    ]));
    for table in ["t", "s"] {
        let provider = MemTable::try_new(Arc::clone(&schema), vec![Vec::new()]).unwrap();
        ctx.register_table(
            TableReference::full("ice", "sales", table),
            Arc::new(provider),
        )
        .unwrap();
    }
    ctx
}

#[tokio::test]
async fn only_correlations_spark_decorrelates_without_a_domain_join_route() {
    let ctx = decorrelation_ctx();
    let target = TableIdent::new(NamespaceIdent::new("sales".into()), "t".into());
    for (selections, expected) in [(DECORRELATED, true), (DOMAIN_JOINED, false)] {
        for selection in selections {
            let spec =
                PredicateDmlSpec::identity(target.clone(), "t".into(), selection.to_string());
            assert_eq!(
                identity_matches_spark(&ctx, "ice", &spec).await,
                expected,
                "{selection}"
            );
        }
    }
}

const SPARK_REFUSES_AT_PARSE_OR_RESOLUTION: [&str; 5] = [
    "DELETE FROM ice.sales.t WHERE s IN (SELECT 'b')",
    "UPDATE ice.sales.t SET v = 5 WHERE s NOT IN (SELECT 'a') OR v > 1",
    "DELETE FROM ice.sales.t WHERE id > 0 AND EXISTS (SELECT 1 FROM ice.sales.s \
     WHERE 'b' IN (SELECT 'b'))",
    "UPDATE ice.sales.t AS a SET v = 5 WHERE EXISTS (SELECT 1 FROM ice.sales.s \
     WHERE s.x = ice.sales.t.k)",
    "DELETE FROM ice.sales.t AS a WHERE v > 0 AND EXISTS (SELECT 1 FROM ice.sales.s \
     WHERE s.x = ice.sales.t.k)",
];

const SPARK_ANSWERS_BESIDE_THEM: [&str; 6] = [
    "DELETE FROM ice.sales.t WHERE s IN (SELECT 'b' AS c)",
    "DELETE FROM ice.sales.t WHERE s IN (SELECT 'b' FROM ice.sales.s)",
    "DELETE FROM ice.sales.t WHERE s IN (SELECT 'b' WHERE true)",
    "DELETE FROM ice.sales.t WHERE s = (SELECT 'b')",
    "DELETE FROM ice.sales.t WHERE id IN (SELECT 2) OR v > 1",
    "UPDATE ice.sales.t SET v = 5 WHERE EXISTS (SELECT 1 FROM ice.sales.s \
     WHERE s.x = ice.sales.t.k)",
];

const PLANS_AS_SPARK: [&str; 8] = [
    "k > 0 AND i NOT IN (SELECT i FROM ice.sales.s)",
    "k > 0 AND NOT (i IN (SELECT i FROM ice.sales.s))",
    "(i IN (SELECT i FROM ice.sales.s) AND k > 0) OR k > 100",
    "coalesce(EXISTS (SELECT 1 FROM ice.sales.s AS s WHERE s.k = t.k), true)",
    "NOT EXISTS (SELECT 1 FROM ice.sales.s AS s WHERE s.k = t.k) OR k > 100",
    "CASE WHEN i > (SELECT max(i) FROM ice.sales.s) THEN true END",
    "i IN (SELECT o.i FROM ice.sales.s AS o WHERE o.i NOT IN (SELECT i FROM ice.sales.t))",
    "EXISTS (SELECT 1 FROM ice.sales.s WHERE current_date() IS NOT NULL)",
];

const NULL_SEATED_IN: [&str; 6] = [
    "i NOT IN (SELECT i FROM ice.sales.s) OR k > 100",
    "CASE WHEN i NOT IN (SELECT i FROM ice.sales.s) THEN true ELSE false END",
    "coalesce(i NOT IN (SELECT i FROM ice.sales.s), true)",
    "NOT (i IN (SELECT i FROM ice.sales.s)) OR k > 100",
    "(i IN (SELECT i FROM ice.sales.s)) IS NULL",
    "i IN (SELECT o.i FROM ice.sales.s AS o WHERE o.i NOT IN (SELECT i FROM ice.sales.t) \
     OR o.k > 1)",
];

const VOLATILE: [&str; 5] = [
    "i IN (SELECT i FROM ice.sales.s WHERE random() >= 0) OR k > 100",
    "i > (SELECT max(i) FROM ice.sales.s WHERE random() < 2)",
    "i IN (SELECT i FROM ice.sales.s ORDER BY random() LIMIT 10)",
    "EXISTS (SELECT 1 FROM ice.sales.s WHERE uuid() IS NOT NULL)",
    "i IN (SELECT i FROM ice.sales.s) AND random() < 2",
];

#[test]
fn typed_literal_in_lists_and_aliased_full_target_names_stay_off_the_allow_list() {
    for (sqls, routed) in [
        (&SPARK_REFUSES_AT_PARSE_OR_RESOLUTION[..], false),
        (&SPARK_ANSWERS_BESIDE_THEM[..], true),
    ] {
        for sql in sqls {
            let allowed = try_allowed_subquery_where(&parsed(sql))
                .unwrap_or_else(|error| panic!("{sql}: {error}"));
            assert_eq!(allowed.is_some(), routed, "{sql}");
        }
    }
}

#[tokio::test]
async fn a_null_seated_in_or_a_volatile_plan_declines_the_identity_route() {
    let ctx = decorrelation_ctx();
    let target = TableIdent::new(NamespaceIdent::new("sales".into()), "t".into());
    for (selections, expected) in [
        (&PLANS_AS_SPARK[..], true),
        (&NULL_SEATED_IN[..], false),
        (&VOLATILE[..], false),
    ] {
        for selection in selections {
            let spec =
                PredicateDmlSpec::identity(target.clone(), "t".into(), selection.to_string());
            assert_eq!(
                identity_matches_spark(&ctx, "ice", &spec).await,
                expected,
                "{selection}"
            );
        }
    }
}
