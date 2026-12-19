use datafusion::sql::sqlparser::dialect::{DatabricksDialect, Dialect, GenericDialect};
use datafusion::sql::sqlparser::parser::Parser;

use super::*;
use crate::write::qualifier_capture::{capture_refusal, is_refusal};

fn dialects() -> [Box<dyn Dialect>; 2] {
    [Box::new(GenericDialect {}), Box::new(DatabricksDialect {})]
}

fn respelled(sql: &str, dialect: &dyn Dialect) -> Option<Result<String, String>> {
    respell_sql(sql, dialect).map(|done| done.map_err(|error| error.to_string()))
}

#[test]
fn a_struct_path_through_a_join_alias_reads_the_field_of_the_head() {
    for (sql, expected) in [
        (
            "SELECT t.id FROM t JOIN s AS a ON a.x = t.a.x",
            "SELECT t.id FROM t JOIN s AS a ON a.x = t.a['x']",
        ),
        (
            "SELECT t.id FROM t, s AS a WHERE a.x = t.a.x ORDER BY t.a.y DESC",
            "SELECT t.id FROM t, s AS a WHERE a.x = t.a['x'] ORDER BY t.a['y'] DESC",
        ),
        (
            "SELECT t.a.y, a.y FROM t JOIN s AS a ON a.x = t.id",
            "SELECT t.a['y'] AS y, a.y FROM t JOIN s AS a ON a.x = t.id",
        ),
        (
            "SELECT t.id FROM t JOIN s AS a ON a.x = `t`.`a`.`x`",
            "SELECT t.id FROM t JOIN s AS a ON a.x = `t`.`a`['x']",
        ),
        (
            "MERGE INTO tgt AS a USING src AS b ON b.a.x = a.k WHEN MATCHED THEN DELETE",
            "MERGE INTO tgt AS a USING src AS b ON b.a['x'] = a.k WHEN MATCHED THEN DELETE",
        ),
        (
            "MERGE INTO t AS t USING src AS s ON t.id = s.id AND t.s.u > 15 \
             WHEN MATCHED AND t.s.u > 1 THEN UPDATE SET v = t.s.u + 1",
            "MERGE INTO t AS t USING src AS s ON t.id = s.id AND t.s['u'] > 15 \
             WHEN MATCHED AND t.s['u'] > 1 THEN UPDATE SET v = t.s['u'] + 1",
        ),
        (
            "UPDATE hc.ns.t AS a SET v = a.a.k WHERE a.a.k > 1",
            "UPDATE hc.ns.t AS a SET v = a.a['k'] WHERE a.a['k'] > 1",
        ),
        (
            "WITH a AS (SELECT y AS x, x AS k FROM s) SELECT t.id FROM t JOIN a ON a.k = t.id \
             WHERE t.a.x > 1",
            "WITH a AS (SELECT y AS x, x AS k FROM s) SELECT t.id FROM t JOIN a ON a.k = t.id \
             WHERE t.a['x'] > 1",
        ),
        (
            "WITH q AS (SELECT x FROM s) SELECT t.id FROM t JOIN q ON q.x = t.id WHERE t.q.x > 1",
            "WITH q AS (SELECT x FROM s) SELECT t.id FROM t JOIN q ON q.x = t.id WHERE t.q['x'] > 1",
        ),
        (
            "SELECT t.id FROM t JOIN s AS a ON a.x = ns.t.a.x",
            "SELECT t.id FROM t JOIN s AS a ON a.x = ns.t.a['x']",
        ),
        (
            "SELECT t.id, t.a.x.y FROM t JOIN s AS a ON a.x = t.id",
            "SELECT t.id, t.a['x']['y'] AS y FROM t JOIN s AS a ON a.x = t.id",
        ),
        (
            "SELECT t.a.y AS b, count(*) AS k FROM t JOIN s AS a ON a.x = t.id GROUP BY t.a.y",
            "SELECT t.a['y'] AS b, count(*) AS k FROM t JOIN s AS a ON a.x = t.id GROUP BY t.a['y']",
        ),
        (
            "INSERT INTO t2 SELECT t.id FROM t JOIN s AS a ON a.x = t.a.x",
            "INSERT INTO t2 SELECT t.id FROM t JOIN s AS a ON a.x = t.a['x']",
        ),
        (
            "CREATE TABLE t3 AS SELECT t.id FROM t JOIN s AS a ON a.x = t.a.x",
            "CREATE TABLE t3 AS SELECT t.id FROM t JOIN s AS a ON a.x = t.a['x']",
        ),
        (
            "SELECT t.id FROM t JOIN t AS a ON a.a.x = t.a.x + 1",
            "SELECT t.id FROM t JOIN t AS a ON a.a['x'] = t.a['x'] + 1",
        ),
        (
            "SELECT ns.a.k FROM hc.ns.t AS a WHERE x.a.k > 1",
            "SELECT ns.a['k'] AS k FROM hc.ns.t AS a WHERE x.a['k'] > 1",
        ),
    ] {
        assert_respelled_in_every_dialect(sql, expected);
    }
}

#[test]
fn an_aliased_dml_name_reads_the_field_spark_reads() {
    for (sql, expected) in [
        (
            "DELETE FROM t AS a WHERE a.a.x > 15 AND a.v = 0",
            "DELETE FROM t AS a WHERE a['x'] > 15 AND a.v = 0",
        ),
        (
            "DELETE FROM t AS a WHERE (a.a.x > 15)\n  OR a.A.y > 450",
            "DELETE FROM t AS a WHERE (a['x'] > 15)\n  OR A['y'] > 450",
        ),
        (
            "UPDATE t AS a SET v = 1 WHERE a.a.y > 150",
            "UPDATE t AS a SET v = 1 WHERE a.a['y'] > 150",
        ),
        (
            "MERGE INTO t USING src AS a ON t.id = a.id WHEN NOT MATCHED AND a.a.y > 5 THEN INSERT (id) VALUES (a.id)",
            "MERGE INTO t USING src AS a ON t.id = a.id WHEN NOT MATCHED AND a.a['y'] > 5 THEN INSERT (id) VALUES (a.id)",
        ),
    ] {
        assert_respelled_in_every_dialect(sql, expected);
    }
}

fn assert_respelled_in_every_dialect(sql: &str, expected: &str) {
    for dialect in dialects() {
        assert_eq!(
            respelled(sql, dialect.as_ref()),
            Some(Ok(expected.to_string())),
            "{sql}"
        );
        let mut statements = Parser::parse_sql(dialect.as_ref(), sql).unwrap();
        for statement in &mut statements {
            assert!(respell_statement(statement).is_none(), "{sql}");
        }
        assert_eq!(
            statements,
            Parser::parse_sql(dialect.as_ref(), expected).unwrap(),
            "{sql}"
        );
    }
}

#[test]
fn a_name_spark_binds_the_same_way_keeps_its_text() {
    for sql in [
        "SELECT t.id FROM t JOIN s AS a ON a.x = hc.ns.t.a.x",
        "SELECT t.id FROM t JOIN s AS b ON b.x = t.a.x",
        "SELECT t.id FROM t JOIN s AS a ON a.x = t.a['x']",
        "SELECT t.id, t.a.x FROM t JOIN hc.t.a ON hc.t.a.y = t.id",
        "SELECT t.id, t.a.x FROM hc.ns.t AS t JOIN a ON a.y = t.id",
        "SELECT ns.t.id FROM t JOIN s AS a ON a.x = ns.t.id",
        "SELECT q.id FROM (SELECT t.id, t.a.x AS b FROM t) q JOIN s AS a ON a.x = q.b",
        "SELECT a.x FROM s AS a",
        "DELETE FROM hc.ns.t AS a WHERE a.k > 1",
        "DELETE FROM hc.ns.t AS a WHERE hc.ns.t.k > 1",
        "MERGE INTO hc.ns.t AS a USING hc.ns.s AS b ON a.k = b.k WHEN MATCHED THEN UPDATE SET v = b.v + a.v",
        "MERGE INTO t t USING (SELECT 1 AS id, 7 AS v, 9 AS u) s ON t.id = s.id \
         WHEN MATCHED THEN UPDATE SET t.s.u = s.v",
        "MERGE INTO t AS t USING src AS s ON t.id = s.id WHEN MATCHED THEN UPDATE SET t.s.u = s.v",
        "SELECT t.id, t.a.x FROM t JOIN a ON a.k = t.id",
    ] {
        for dialect in dialects() {
            assert_eq!(respelled(sql, dialect.as_ref()), None, "{sql}");
            let statement = Parser::parse_sql(dialect.as_ref(), sql).unwrap().remove(0);
            assert!(capture_refusal(&statement).is_none(), "{sql}");
        }
    }
}

#[test]
fn a_name_inside_a_subquery_keeps_the_first_containment_refusal() {
    for sql in [
        "SELECT * FROM (SELECT t.id FROM t JOIN s AS a ON a.x = t.a.x) q",
        "WITH q AS (SELECT t.id FROM t JOIN s AS a ON a.x = t.a.x) SELECT * FROM q",
    ] {
        let statement = Parser::parse_sql(&GenericDialect {}, sql)
            .unwrap()
            .remove(0);
        assert!(
            capture_refusal(&statement).is_some_and(|error| is_refusal(&error)),
            "{sql}"
        );
        let refused = respelled(sql, &GenericDialect {});
        assert!(
            refused.as_ref().is_some_and(|done| done
                .as_ref()
                .is_err_and(|error| error.contains(crate::write::qualifier_capture::CARD))),
            "{sql}: {refused:?}"
        );
    }
}

#[test]
fn a_form_whose_answer_or_name_is_not_measured_equal_is_refused() {
    for sql in [
        "SELECT t.id, t.a.y + 1 FROM t JOIN s AS a ON a.x = t.id",
        "SELECT max(t.a.x) FROM t JOIN s AS a ON a.x = t.id",
        "SELECT t.id FROM t JOIN s AS a ON a.x = t.a.u.x JOIN u ON u.id = t.id",
        "SELECT T.id FROM t JOIN s AS a ON a.x = T.A.X",
        "UPDATE hc.ns.t AS a SET v = 0 WHERE a.a.K > 1",
    ] {
        let refused = respelled(sql, &GenericDialect {});
        assert!(
            refused
                .as_ref()
                .is_some_and(|done| done.as_ref().is_err_and(|error| error.contains(CARD))),
            "{sql}: {refused:?}"
        );
    }
}

#[test]
fn a_dml_name_whose_longer_qualifier_ends_at_an_alias_raises_sparks_error() {
    for sql in [
        "DELETE FROM hc.ns.t AS a WHERE ns.a.k > 1",
        "DELETE FROM hc.ns.t AS a WHERE hc.ns.a.k > 1",
        "UPDATE hc.ns.t AS a SET v = 0 WHERE x.a.k > 1",
        "UPDATE hc.ns.t AS a SET v = ns.a.v + 1",
        "UPDATE hc.ns.t AS a SET ns.a.v = 0 WHERE k > 1",
        "MERGE INTO hc.ns.t AS a USING hc.ns.s AS b ON ns.a.k = b.k WHEN MATCHED THEN DELETE",
        "MERGE INTO hc.ns.t AS a USING hc.ns.s AS b ON a.k = b.k WHEN MATCHED AND x.a.v > 1 THEN DELETE",
        "MERGE INTO hc.ns.t AS a USING hc.ns.s AS b ON a.k = b.k WHEN MATCHED THEN UPDATE SET v = ns.b.v",
        "MERGE INTO hc.ns.t AS a USING hc.ns.s AS b ON a.k = b.k WHEN MATCHED THEN UPDATE SET ns.a.v = 1",
    ] {
        let statement = Parser::parse_sql(&GenericDialect {}, sql)
            .unwrap()
            .remove(0);
        let error = capture_refusal(&statement).map(|error| error.to_string());
        assert!(
            error
                .as_ref()
                .is_some_and(|error| error.contains("UNRESOLVED_COLUMN")),
            "{sql}: {error:?}"
        );
        let refused = respelled(sql, &GenericDialect {});
        assert!(
            refused.as_ref().is_some_and(|done| done
                .as_ref()
                .is_err_and(|error| error.contains("UNRESOLVED_COLUMN"))),
            "{sql}: {refused:?}"
        );
    }
}

#[test]
fn the_native_door_refuses_a_one_part_set_target_and_an_alias_qualified_delete() {
    use crate::write::qualifier_capture::aliased_target_refusal;

    let refused = |sql: &str| {
        let statement = Parser::parse_sql(&GenericDialect {}, sql)
            .unwrap()
            .remove(0);
        aliased_target_refusal(&statement).map(|error| error.to_string())
    };
    for sql in [
        "UPDATE hc.ns.t AS a SET t.v = 0 WHERE k > 1",
        "UPDATE hc.ns.t AS a SET T.v = 0 WHERE k > 1",
        "UPDATE hc.ns.t AS a SET `t`.`v` = 0 WHERE k > 1",
        "UPDATE hc.ns.t AS a SET v = 5, t.v = 0 WHERE k > 1",
    ] {
        let error = refused(sql);
        assert!(
            error
                .as_ref()
                .is_some_and(|error| error.contains("UNRESOLVED_COLUMN")),
            "{sql}: {error:?}"
        );
    }
    for sql in [
        "DELETE FROM hc.ns.t AS a WHERE a.k > 1",
        "DELETE FROM hc.ns.t a WHERE A.k > 1 OR k = 0",
    ] {
        let error = refused(sql);
        assert!(
            error.as_ref().is_some_and(
                |error| error.contains("qualified by the target alias") && error.contains(CARD)
            ),
            "{sql}: {error:?}"
        );
    }
    for sql in [
        "UPDATE hc.ns.t AS t SET t.v = 0 WHERE k > 1",
        "UPDATE hc.ns.t SET t.v = 0 WHERE k > 1",
        "DELETE FROM hc.ns.t AS a WHERE k > 1",
        "DELETE FROM hc.ns.t WHERE t.k > 1",
    ] {
        assert_eq!(refused(sql), None, "{sql}");
    }
}
