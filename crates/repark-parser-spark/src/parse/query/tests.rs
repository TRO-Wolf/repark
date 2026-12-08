use std::time::{Duration, Instant};

use repark_error::Condition;
use repark_plan_spec::{JoinCondition, Relation, RelationKind, SetOp};

use crate::options::ParseOptions;
use crate::parse::{DEPTH_LIMIT, parse_query};

fn query(text: &str) -> Relation {
    match parse_query(text, &ParseOptions::default()) {
        Ok(query) => query,
        Err(error) => panic!("{text}: {error}"),
    }
}

fn on_small_stack(text: String) -> Result<(), Condition> {
    std::thread::Builder::new()
        .stack_size(2 * 1024 * 1024)
        .spawn(move || {
            parse_query(&text, &ParseOptions::default())
                .map(|_| ())
                .map_err(|error| error.condition())
        })
        .expect("a thread")
        .join()
        .expect("no panic")
}

fn nesting(kind: &str, depth: usize) -> String {
    match kind {
        "subquery" => format!(
            "{}SELECT 1{}",
            "SELECT * FROM (".repeat(depth),
            ") t".repeat(depth)
        ),
        "scalar" => format!("{}1{}", "SELECT (".repeat(depth), ")".repeat(depth)),
        "setparen" => format!(
            "{}SELECT 1{}",
            "(".repeat(depth),
            " UNION SELECT 2)".repeat(depth)
        ),
        "joinparen" => format!(
            "SELECT * FROM {}t{}",
            "a JOIN (".repeat(depth),
            ") ON true".repeat(depth)
        ),
        "joins" => format!("SELECT * FROM t{}", " JOIN t ON true".repeat(depth)),
        "commas" => format!("SELECT * FROM t{}", ", t".repeat(depth)),
        _ => format!("SELECT 1{}", " UNION ALL SELECT 1".repeat(depth)),
    }
}

const LEAST_LEVELS: [(&str, usize); 7] = [
    ("subquery", 100),
    ("scalar", 100),
    ("setparen", 400),
    ("joinparen", 100),
    ("joins", 1800),
    ("commas", 1800),
    ("unions", 1000),
];

fn deepest(kind: &str) -> usize {
    let (mut low, mut high) = (1, DEPTH_LIMIT + 2);
    while low + 1 < high {
        let middle = low.midpoint(high);
        if on_small_stack(nesting(kind, middle)).is_ok() {
            low = middle;
        } else {
            high = middle;
        }
    }
    low
}

#[test]
fn query_nesting_at_the_limit_fits_a_two_mebibyte_stack() {
    for (kind, least) in LEAST_LEVELS {
        let levels = deepest(kind);
        println!("{kind}: {levels}");
        assert!(
            levels >= least,
            "{kind}: {levels} levels, fewer than {least}"
        );
        assert_eq!(
            on_small_stack(nesting(kind, levels)),
            Ok(()),
            "{kind} at {levels}"
        );
        assert_eq!(
            on_small_stack(nesting(kind, levels + 1)),
            Err(Condition::FailedToParseTooComplex),
            "{kind} past {levels}"
        );
    }
}

#[test]
fn long_queries_end_in_linear_time() {
    let started = Instant::now();
    let unions = nesting("unions", 100_000);
    assert_eq!(
        on_small_stack(unions),
        Err(Condition::FailedToParseTooComplex)
    );
    let commas = nesting("commas", 10_000);
    assert_eq!(
        on_small_stack(commas),
        Err(Condition::FailedToParseTooComplex)
    );
    assert!(
        started.elapsed() < Duration::from_secs(20),
        "{:?}",
        started.elapsed()
    );
}

#[test]
fn a_using_join_keeps_its_columns() {
    let built = query("SELECT * FROM a JOIN b USING (k, m)");
    let RelationKind::Project { input, .. } = &built.kind else {
        panic!("a projection");
    };
    let RelationKind::Join { condition, .. } = &input.kind else {
        panic!("a join");
    };
    assert_eq!(
        condition,
        &JoinCondition::Using {
            columns: vec!["k".to_string(), "m".to_string()]
        }
    );
}

#[test]
fn a_table_alias_keeps_its_column_list() {
    let built = query("SELECT * FROM t AS x(a, b)");
    let RelationKind::Project { input, .. } = &built.kind else {
        panic!("a projection");
    };
    let RelationKind::Alias { name, columns, .. } = &input.kind else {
        panic!("an alias");
    };
    assert_eq!(name, "x");
    assert_eq!(columns, &vec!["a".to_string(), "b".to_string()]);
}

#[test]
fn union_without_all_stays_distinct() {
    for (text, expected) in [
        ("SELECT 1 UNION SELECT 2", false),
        ("SELECT 1 UNION DISTINCT SELECT 2", false),
        ("SELECT 1 UNION ALL SELECT 2", true),
        ("SELECT 1 EXCEPT SELECT 2", false),
        ("SELECT 1 INTERSECT ALL SELECT 2", true),
    ] {
        let built = query(text);
        let RelationKind::SetOperation { all, op, .. } = &built.kind else {
            panic!("{text}: a set operation");
        };
        assert_eq!(*all, expected, "{text}");
        assert!(matches!(
            op,
            SetOp::Union | SetOp::Except | SetOp::Intersect
        ));
    }
}

#[test]
fn limit_attaches_above_the_set_operation() {
    let built = query("SELECT 1 a UNION ALL SELECT 2 b LIMIT 1");
    let RelationKind::Limit { input, .. } = &built.kind else {
        panic!("a limit at the top");
    };
    assert!(matches!(input.kind, RelationKind::SetOperation { .. }));
}

#[test]
fn a_statement_that_is_not_a_query_is_a_command_or_names_the_grammar_left_outside() {
    for text in [
        "EXPLAIN DELETE FROM t WHERE a = 1",
        "DROP TABLE t",
        "SHOW TABLES",
        "CREATE TABLE t (a INT)",
    ] {
        let parsed = crate::parse::parse_statement(text, &ParseOptions::default());
        assert!(parsed.is_ok(), "{text}: {:?}", parsed.err());
    }
    let refused = crate::parse::parse_statement("BEGIN SELECT 1; END", &ParseOptions::default())
        .map(|_| ())
        .map_err(|error| (error.condition(), error.message()));
    let Err((condition, message)) = refused else {
        panic!("a script parsed");
    };
    assert_eq!(condition, Condition::InternalError);
    assert!(message.contains(crate::parse::OUTSIDE_GRAMMAR), "{message}");
}

#[test]
fn a_pipe_where_sits_on_a_pipe_boundary() {
    let built = query("TABLE t |> WHERE a > 1");
    let RelationKind::Filter { input, .. } = &built.kind else {
        panic!("a filter");
    };
    assert!(matches!(input.kind, RelationKind::PipeOperator { .. }));
}

#[test]
fn a_select_of_a_string_in_parentheses_reads_as_a_row_where_spark_predicts_one() {
    let refused = [
        "SELECT (SELECT 'a', 'b')",
        "SELECT IDENTIFIER((SELECT 'c', 'd')) FROM t",
        "SELECT 1 WHERE 1 IN (SELECT 'a')",
        "SELECT 1 WHERE 1 IN (VALUES 'a', 'b')",
        "SELECT struct((SELECT 'a', 'b'))",
    ];
    for text in refused {
        assert_eq!(
            parse_query(text, &ParseOptions::default()).map_err(|error| error.condition()),
            Err(Condition::UnsupportedTypedLiteral),
            "{text}"
        );
    }
    let subqueries = [
        "SELECT (SELECT 'a')",
        "SELECT ((SELECT 'a', 'b'))",
        "SELECT (SELECT 'a', 'b' FROM t)",
        "SELECT (SELECT 'a' 'c', 'b')",
        "SELECT 1 WHERE 1 IN (SELECT 'a' AS x)",
        "SELECT 1 WHERE 1 IN (SELECT 'a' x)",
        "SELECT 1 WHERE 1 IN (SELECT 'a' UNION SELECT 'b')",
    ];
    for text in subqueries {
        query(text);
    }
}
