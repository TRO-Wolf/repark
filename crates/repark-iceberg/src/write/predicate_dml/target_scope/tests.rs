use datafusion::sql::sqlparser::ast::Statement;
use datafusion::sql::sqlparser::dialect::DatabricksDialect;
use datafusion::sql::sqlparser::parser::Parser;

use super::{refuse_aliased_target_name, refuse_aliased_target_suffix};
use crate::write::meta_delete::try_meta_delete_target;
use crate::write::predicate_dml::plain::{
    try_allowed_plain_identity, try_allowed_plain_update, try_allowed_update_in,
};
use crate::write::predicate_dml::try_allowed_delete_in;

const REFUSED: [(&str, &str); 12] = [
    (
        "DELETE FROM ice.ns.t AS a WHERE EXISTS (SELECT 1 FROM ice.ns.su AS a WHERE a.k = ice.ns.t.k)",
        "`ice`.`ns`.`t`.`k`",
    ),
    (
        "DELETE FROM ice.ns.t AS a WHERE EXISTS (SELECT 1 FROM ice.ns.su AS q WHERE q.k = ice.ns.t.k)",
        "`ice`.`ns`.`t`.`k`",
    ),
    (
        "DELETE FROM hc.ns.t AS a WHERE hc.ns.t.k > 1",
        "`hc`.`ns`.`t`.`k`",
    ),
    (
        "DELETE FROM hc.ns.t a WHERE hc.ns.t.k > 1",
        "`hc`.`ns`.`t`.`k`",
    ),
    (
        "DELETE FROM hc.ns.t AS t WHERE hc.ns.t.k > 1",
        "`hc`.`ns`.`t`.`k`",
    ),
    (
        "DELETE FROM hc.ns.t AS a WHERE HC.ns.T.K > 1",
        "`HC`.`ns`.`T`.`K`",
    ),
    (
        "DELETE FROM hc.ns.t AS a WHERE EXISTS (SELECT 1 FROM s WHERE s.x = hc.ns.t.k)",
        "`hc`.`ns`.`t`.`k`",
    ),
    (
        "DELETE FROM hc.ns.t AS a WHERE a.k > 1 OR hc.ns.t.v = 2",
        "`hc`.`ns`.`t`.`v`",
    ),
    (
        "UPDATE hc.ns.t AS a SET v = -1 WHERE hc.ns.t.k > 1",
        "`hc`.`ns`.`t`.`k`",
    ),
    (
        "UPDATE hc.ns.t AS a SET v = -1 WHERE hc.ns.t.k IN (SELECT x FROM s)",
        "`hc`.`ns`.`t`.`k`",
    ),
    (
        "UPDATE hc.ns.t AS a SET v = hc.ns.t.v + 1",
        "`hc`.`ns`.`t`.`v`",
    ),
    (
        "UPDATE hc.ns.t AS a SET hc.ns.t.v = -1 WHERE a.k > 1",
        "`hc`.`ns`.`t`.`v`",
    ),
];

const ANSWERED: [&str; 18] = [
    "DELETE FROM hc.ns.t AS a WHERE ns.t.k > 1",
    "DELETE FROM hc.ns.t AS a WHERE t.k > 1",
    "DELETE FROM t AS a WHERE t.k > 1",
    "UPDATE hc.ns.t AS a SET t.v = -1 WHERE a.k > 1",
    "UPDATE ice.sales.sc AS a SET sc.d = a.i WHERE id = 1",
    "DELETE FROM hc.ns.t AS a WHERE t.st.x > 1",
    "DELETE FROM hc.ns.t WHERE hc.ns.t.k > 1",
    "DELETE FROM t WHERE t.k > 1",
    "DELETE FROM hc.ns.t AS a WHERE a.k > 1",
    "DELETE FROM hc.ns.t AS a WHERE k > 1",
    "DELETE FROM hc.ns.t AS t WHERE t.k > 1",
    "DELETE FROM hc.ns.t AS a WHERE a.st.x > 1",
    "DELETE FROM hc.ns.t AS a WHERE EXISTS (SELECT 1 FROM hc.ns.t WHERE hc.ns.t.k = 3)",
    "DELETE FROM hc.ns.t AS a WHERE a.k IN (SELECT t.k FROM t WHERE t.v > 2)",
    "UPDATE hc.ns.t SET v = hc.ns.t.v + 1 WHERE hc.ns.t.k > 1",
    "UPDATE hc.ns.t AS t SET v = t.v + 1 WHERE t.k > 1",
    "UPDATE hc.ns.t AS a SET a.v = -1 WHERE a.k > 1",
    "MERGE INTO hc.ns.t AS a USING s ON hc.ns.t.k = s.x WHEN MATCHED THEN DELETE",
];

fn parsed(sql: &str) -> Statement {
    let mut statements = Parser::parse_sql(&DatabricksDialect {}, sql).expect("parses");
    assert_eq!(statements.len(), 1, "{sql}");
    statements.remove(0)
}

#[test]
fn an_aliased_target_named_by_its_table_name_is_refused_as_spark_refuses_it() {
    for (sql, column) in REFUSED {
        let error = refuse_aliased_target_name(&parsed(sql)).expect_err(sql);
        let text = error.to_string();
        assert!(
            text.contains("[UNRESOLVED_COLUMN.WITH_SUGGESTION]"),
            "{sql}: {text}"
        );
        assert!(
            text.contains(&format!("with name {column} cannot be resolved")),
            "{sql}: {text}"
        );
    }
}

#[test]
fn the_alias_the_unaliased_full_name_and_a_providing_subquery_still_answer() {
    for sql in ANSWERED {
        assert!(
            refuse_aliased_target_name(&parsed(sql)).is_ok(),
            "{sql} was refused"
        );
    }
}

#[test]
fn every_dml_entry_refuses_before_it_builds_a_spec() {
    let delete = parsed("DELETE FROM hc.ns.t AS a WHERE hc.ns.t.k > 1");
    let update = parsed("UPDATE hc.ns.t AS a SET v = -1 WHERE hc.ns.t.k > 1");
    let in_delete = parsed("DELETE FROM hc.ns.t AS a WHERE hc.ns.t.k IN (SELECT x FROM s)");
    assert!(try_allowed_delete_in(&delete).is_err());
    assert!(try_allowed_delete_in(&in_delete).is_err());
    assert!(try_allowed_plain_identity(&delete).is_err());
    assert!(try_meta_delete_target(&delete).is_err());
    assert!(try_allowed_update_in(&update).is_err());
    assert!(try_allowed_plain_update(&update).is_err());
    let unaliased = parsed("DELETE FROM hc.ns.t WHERE hc.ns.t.k > 1");
    assert!(
        try_allowed_plain_identity(&unaliased)
            .expect("plans")
            .is_some()
    );
    assert!(try_meta_delete_target(&unaliased).expect("plans").is_some());
    let aliased = parsed("DELETE FROM hc.ns.t AS a WHERE a.k > 1");
    assert!(try_meta_delete_target(&aliased).expect("plans").is_some());
    let update_alias = parsed("UPDATE hc.ns.t AS a SET v = a.v + 1 WHERE a.k > 1");
    assert!(
        try_allowed_plain_update(&update_alias)
            .expect("plans")
            .is_some()
    );
}

#[test]
fn the_refusal_suggests_the_alias_spelling_of_the_column() {
    for (sql, suggestion) in [
        ("DELETE FROM hc.ns.t AS a WHERE hc.ns.t.k > 1", "[`a`.`k`]"),
        (
            "DELETE FROM hc.ns.t AS a WHERE hc.ns.t.st.x > 1",
            "[`a`.`st`.`x`]",
        ),
        ("UPDATE ns.t AS b SET ns.t.v = 1", "[`b`.`v`]"),
    ] {
        let text = refuse_aliased_target_name(&parsed(sql))
            .expect_err(sql)
            .to_string();
        assert!(
            text.contains(&format!("Did you mean one of the following? {suggestion}")),
            "{sql}: {text}"
        );
    }
}

const SUFFIX_REFUSED: [(&str, &str, &str); 17] = [
    (
        "DELETE FROM hc.ns.t AS a WHERE t.k > 1",
        "`t`.`k`",
        "[`a`.`k`]",
    ),
    (
        "DELETE FROM hc.ns.t AS a WHERE ns.t.k > 1",
        "`ns`.`t`.`k`",
        "[`a`.`k`]",
    ),
    (
        "DELETE FROM hc.ns.t AS a WHERE NS.T.K > 1",
        "`NS`.`T`.`K`",
        "[`a`.`K`]",
    ),
    (
        "DELETE FROM hc.ns.t AS a WHERE T.k > 1",
        "`T`.`k`",
        "[`a`.`k`]",
    ),
    (
        "DELETE FROM hc.ns.t AS a WHERE `t`.`k` > 1",
        "`t`.`k`",
        "[`a`.`k`]",
    ),
    (
        "DELETE FROM hc.ns.t a WHERE t.k > 1",
        "`t`.`k`",
        "[`a`.`k`]",
    ),
    (
        "DELETE FROM hc.ns.t AS a WHERE hc.ns.t.k > 1",
        "`hc`.`ns`.`t`.`k`",
        "[`a`.`k`]",
    ),
    ("DELETE FROM t AS a WHERE t.k > 1", "`t`.`k`", "[`a`.`k`]"),
    (
        "DELETE FROM hc.ns.t AS t WHERE ns.t.k > 1",
        "`ns`.`t`.`k`",
        "[`t`.`k`]",
    ),
    (
        "DELETE FROM hc.ns.t AS ns WHERE ns.t.k > 1",
        "`ns`.`t`.`k`",
        "[`ns`.`k`]",
    ),
    (
        "DELETE FROM hc.ns.t AS a WHERE t.st.x > 1",
        "`t`.`st`.`x`",
        "[`a`.`st`.`x`]",
    ),
    (
        "DELETE FROM hc.ns.t AS a WHERE a.k > 1 OR t.v = 2",
        "`t`.`v`",
        "[`a`.`v`]",
    ),
    (
        "DELETE FROM hc.ns.t AS a WHERE EXISTS (SELECT 1 FROM s WHERE s.x = t.k)",
        "`t`.`k`",
        "[`a`.`k`]",
    ),
    (
        "DELETE FROM hc.ns.t AS a WHERE k IN (SELECT x FROM s WHERE s.y = ns.t.v)",
        "`ns`.`t`.`v`",
        "[`a`.`v`]",
    ),
    (
        "UPDATE hc.ns.t AS t SET v = 0 WHERE ns.t.k > 1",
        "`ns`.`t`.`k`",
        "[`t`.`k`]",
    ),
    (
        "UPDATE hc.ns.t AS t SET ns.t.v = 0",
        "`ns`.`t`.`v`",
        "[`t`.`v`]",
    ),
    (
        "UPDATE hc.ns.t AS a SET v = ns.t.v + 1",
        "`ns`.`t`.`v`",
        "[`a`.`v`]",
    ),
];

const SUFFIX_ANSWERED: [&str; 12] = [
    "DELETE FROM hc.ns.t AS a WHERE a.k > 1",
    "DELETE FROM hc.ns.t AS a WHERE k > 1",
    "DELETE FROM hc.ns.t WHERE t.k > 1",
    "DELETE FROM hc.ns.t WHERE ns.t.k > 1",
    "DELETE FROM hc.ns.t AS t WHERE t.k > 1",
    "DELETE FROM hc.ns.t AS T WHERE t.K > 1",
    "DELETE FROM hc.ns.t AS a WHERE a.k IN (SELECT t.k FROM t WHERE t.v > 2)",
    "DELETE FROM hc.ns.t AS a WHERE EXISTS (SELECT 1 FROM hc.ns.s AS t WHERE t.k = 3)",
    "UPDATE hc.ns.t AS a SET v = 0 WHERE t.k > 1",
    "UPDATE hc.ns.t AS t SET v = t.v + 1 WHERE t.k > 1",
    "MERGE INTO hc.ns.t AS a USING s ON t.k = s.x WHEN MATCHED THEN DELETE",
    "SELECT k FROM hc.ns.t AS a WHERE t.k > 1",
];

#[test]
fn an_aliased_dml_target_named_by_a_trailing_part_of_its_name_is_refused() {
    for (sql, column, suggestion) in SUFFIX_REFUSED {
        let text = refuse_aliased_target_suffix(&parsed(sql))
            .expect_err(sql)
            .to_string();
        assert!(
            text.contains("[UNRESOLVED_COLUMN.WITH_SUGGESTION]"),
            "{sql}: {text}"
        );
        assert!(
            text.contains(&format!("with name {column} cannot be resolved")),
            "{sql}: {text}"
        );
        assert!(
            text.contains(&format!("Did you mean one of the following? {suggestion}")),
            "{sql}: {text}"
        );
    }
}

#[test]
fn the_suffix_rule_leaves_the_alias_the_unaliased_target_and_other_statements_alone() {
    for sql in SUFFIX_ANSWERED {
        assert!(
            refuse_aliased_target_suffix(&parsed(sql)).is_ok(),
            "{sql} was refused"
        );
    }
    for sql in [
        "DELETE FROM hc.ns.t AS a WHERE t.k > 1",
        "DELETE FROM hc.ns.t AS a WHERE ns.t.k > 1",
        "UPDATE hc.ns.t AS t SET v = 0 WHERE ns.t.k > 1",
    ] {
        assert!(
            refuse_aliased_target_name(&parsed(sql)).is_ok(),
            "the Spark-door rule now refuses {sql}"
        );
    }
}
