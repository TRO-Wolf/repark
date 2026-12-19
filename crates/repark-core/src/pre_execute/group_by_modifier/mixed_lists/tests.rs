use datafusion::error::DataFusionError;
use datafusion::prelude::SessionContext;
use datafusion::sql::sqlparser::dialect::DatabricksDialect;
use datafusion::sql::sqlparser::parser::Parser;

use super::super::{Rules, regroup_expr, regroup_sql};

const G: &str = "SELECT k, v, grouping_id() AS g, count(*) AS n FROM u GROUP BY ";
const T: &str = "SELECT k, v, b, grouping_id() AS g, count(*) AS n FROM t GROUP BY ";

fn regroup(sql: &str, ordinal: bool) -> Option<Result<String, DataFusionError>> {
    let state = SessionContext::new().state();
    let rules = Rules {
        ordinal,
        grouping_id: true,
        aggregates: state.aggregate_functions(),
    };
    regroup_sql(sql, &DatabricksDialect {}, rules)
}

fn rewritten(sql: &str) -> String {
    match regroup(sql, true) {
        Some(Ok(text)) => text,
        other => panic!("{sql}: expected a rewrite, got {other:?}"),
    }
}

fn refusal(sql: &str, ordinal: bool) -> String {
    match regroup(sql, ordinal) {
        Some(Err(error)) => error.to_string(),
        other => panic!("{sql}: expected a refusal, got {other:?}"),
    }
}

#[test]
fn a_mixed_list_becomes_its_grouping_sets_with_the_keys_first_met_as_written() {
    let cases = [
        (G, "ROLLUP (k), v", "GROUPING SETS ((k, v), (v))"),
        (G, "k, ROLLUP (v)", "GROUPING SETS ((k), (k, v))"),
        (
            G,
            "CUBE (k), ROLLUP (v)",
            "GROUPING SETS ((), (k), (v), (k, v))",
        ),
        (
            G,
            "ROLLUP (v), CUBE (k)",
            "GROUPING SETS ((), (v), (k), (v, k))",
        ),
        (
            G,
            "GROUPING SETS ((k), ()), ROLLUP (v)",
            "GROUPING SETS ((k), (k, v), (), (v))",
        ),
        (
            G,
            "CUBE (k), ROLLUP (k)",
            "GROUPING SETS ((), (k), (k), (k))",
        ),
        (G, "k, ROLLUP (k, v)", "GROUPING SETS ((k), (k), (k, v))"),
        (G, "1, ROLLUP (v)", "GROUPING SETS ((k), (k, v))"),
        (G, "ROLLUP (2), 1", "GROUPING SETS ((v, k), (k))"),
        (
            T,
            "b, GROUPING SETS ((k), (v))",
            "GROUPING SETS ((b, k), (b, v))",
        ),
        (T, "ROLLUP ((k, v)), b", "GROUPING SETS ((k, v, b), (b))"),
        (
            T,
            "CUBE (k), v, ROLLUP (b)",
            "GROUPING SETS ((k, v), (v), (v, b), (k, v, b))",
        ),
        (
            "SELECT k % 2 AS a, v, grouping_id() AS g FROM u GROUP BY ",
            "ROLLUP (k % 2), v",
            "GROUPING SETS ((k % 2, v), (v))",
        ),
    ];
    for (head, list, expected) in cases {
        let sql = format!("{head}{list}");
        assert_eq!(rewritten(&sql), format!("{head}{expected}"), "{sql}");
    }
}

#[test]
fn only_the_block_that_calls_grouping_id_is_rewritten() {
    let left = [
        "SELECT k, v, count(*) FROM u GROUP BY CUBE (k), ROLLUP (v)",
        "SELECT k, v, grouping_id() FROM u GROUP BY CUBE (k, v)",
        "SELECT k, v, grouping_id() FROM u GROUP BY GROUPING SETS ((v), (k, v))",
        "SELECT k, v, grouping(k) FROM u GROUP BY ROLLUP (k), v",
        "SELECT k, (SELECT max(grouping_id()) FROM u GROUP BY ROLLUP (k)) FROM u \
         GROUP BY CUBE (k), ROLLUP (v)",
    ];
    for sql in left {
        assert!(regroup(sql, true).is_none(), "{sql}");
    }
    let nested = "SELECT x, count(*) FROM (SELECT k, v, grouping_id() AS x FROM u \
                  GROUP BY ROLLUP (k), v) q GROUP BY CUBE (x), ROLLUP (k)";
    assert_eq!(
        rewritten(nested),
        "SELECT x, count(*) FROM (SELECT k, v, grouping_id() AS x FROM u \
         GROUP BY GROUPING SETS ((k, v), (v))) q GROUP BY CUBE (x), ROLLUP (k)"
    );
    let clauses = [
        "SELECT k, v, count(*) FROM u GROUP BY ROLLUP (k), v HAVING grouping_id() = 2",
        "SELECT k, v FROM u GROUP BY ROLLUP (k), v ORDER BY grouping_id() DESC LIMIT 3",
        "SELECT k, v, grouping__id AS g FROM u GROUP BY ROLLUP (k), v",
        "INSERT INTO tgt SELECT k, v, grouping_id(), count(*) FROM u GROUP BY ROLLUP (k), v",
        "MERGE INTO tgt USING (SELECT k, v, grouping_id() AS x FROM u GROUP BY ROLLUP (k), v) s \
         ON tgt.k = s.k WHEN NOT MATCHED THEN INSERT *",
    ];
    for sql in clauses {
        let text = rewritten(sql);
        assert!(
            text.contains("GROUPING SETS ((k, v), (v))"),
            "{sql}: {text}"
        );
    }
}

#[test]
fn the_older_rewrites_run_once_and_keep_their_refusals() {
    let hive = rewritten(&format!("{G}k, v GROUPING SETS ((v), (k, v))"));
    assert_eq!(hive.matches("GROUPING SETS").count(), 1, "{hive}");
    let rollup = rewritten(&format!("{G}k, v WITH ROLLUP"));
    assert!(rollup.ends_with("GROUP BY ROLLUP ((k), (v))"), "{rollup}");
    let refused = [
        format!("{G}CUBE (k), v WITH ROLLUP"),
        "SELECT k AS a, v, grouping_id() AS g FROM u GROUP BY a, v GROUPING SETS ((a), (a, v))"
            .to_string(),
        format!("{G}k, v GROUPING SETS ((k, v), (CAST(k AS INT)))"),
    ];
    for sql in refused {
        let text = refusal(&sql, true);
        assert!(text.contains("is refused"), "{sql}: {text}");
    }
}

#[test]
fn a_mixed_list_it_cannot_number_as_written_is_refused_with_its_shape() {
    let cases = [
        (
            format!("{T}GROUPING SETS ((k), (v)), b"),
            "no order of its grouping sets",
        ),
        (
            format!("{T}GROUPING SETS ((k, b), (v)), x"),
            "no order of its grouping sets",
        ),
        (
            "SELECT k AS a, v, grouping_id() AS g FROM u GROUP BY ROLLUP (a), v".to_string(),
            "names a select-list alias",
        ),
        (
            format!("{G}ROLLUP (k), v, CAST(k AS INT)"),
            "written differently",
        ),
        (format!("{G}ROLLUP (k), v, (k)"), "written differently"),
        (format!("{G}ROLLUP (CUBE (k)), v"), "does not read"),
        (format!("{G}ROLLUP ((), k), v"), "does not read"),
        (format!("{G}(k, v), ROLLUP (v)"), "does not read"),
    ];
    for (sql, shape) in cases {
        let text = refusal(&sql, true);
        assert!(text.contains(shape), "{sql}: {text}");
    }
    let off = refusal(&format!("{G}1, ROLLUP (v)"), false);
    assert!(off.contains("with a position"), "{off}");
}

#[test]
fn an_expression_string_takes_the_same_rewrite() {
    let state = SessionContext::new().state();
    let rules = Rules {
        ordinal: true,
        grouping_id: true,
        aggregates: state.aggregate_functions(),
    };
    let text = "(SELECT max(g) FROM (SELECT k, v, grouping_id() AS g FROM u \
                GROUP BY ROLLUP (k), v) q)";
    let parsed = Parser::new(&DatabricksDialect {})
        .try_with_sql(text)
        .and_then(|mut parser| parser.parse_expr());
    let Ok(mut expr) = parsed else {
        panic!("{text}: {parsed:?}");
    };
    assert!(regroup_expr(&mut expr, rules).is_none(), "{text}");
    assert!(
        expr.to_string()
            .contains("GROUP BY GROUPING SETS ((k, v), (v))"),
        "{expr}"
    );
    let unordered = "(SELECT max(g) FROM (SELECT k, grouping_id() AS g FROM t \
                     GROUP BY GROUPING SETS ((k), (v)), b) q)";
    let parsed = Parser::new(&DatabricksDialect {})
        .try_with_sql(unordered)
        .and_then(|mut parser| parser.parse_expr());
    let Ok(mut expr) = parsed else {
        panic!("{unordered}: {parsed:?}");
    };
    let refused = regroup_expr(&mut expr, rules).map(|error| error.to_string());
    assert!(
        refused.is_some_and(|text| text.contains("no order of its grouping sets")),
        "{unordered}"
    );
}
