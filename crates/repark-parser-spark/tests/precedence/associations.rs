use repark_parser_spark::{ParseOptions, parse_query};
use repark_plan_spec::{
    ExprKind, JoinCondition, JoinKind, Name, Relation, RelationKind, SetOp, Statement,
};

struct SetOperator {
    text: &'static str,
    name: &'static str,
    level: u8,
}

const SET_OPERATORS: [SetOperator; 10] = [
    SetOperator {
        text: "UNION",
        name: "union-distinct",
        level: 2,
    },
    SetOperator {
        text: "UNION ALL",
        name: "union-all",
        level: 2,
    },
    SetOperator {
        text: "UNION DISTINCT",
        name: "union-distinct",
        level: 2,
    },
    SetOperator {
        text: "INTERSECT",
        name: "intersect-distinct",
        level: 3,
    },
    SetOperator {
        text: "INTERSECT ALL",
        name: "intersect-all",
        level: 3,
    },
    SetOperator {
        text: "INTERSECT DISTINCT",
        name: "intersect-distinct",
        level: 3,
    },
    SetOperator {
        text: "EXCEPT",
        name: "except-distinct",
        level: 2,
    },
    SetOperator {
        text: "EXCEPT ALL",
        name: "except-all",
        level: 2,
    },
    SetOperator {
        text: "MINUS",
        name: "except-distinct",
        level: 2,
    },
    SetOperator {
        text: "MINUS ALL",
        name: "except-all",
        level: 2,
    },
];

struct JoinType {
    text: &'static str,
    name: &'static str,
    natural: bool,
}

const JOIN_TYPES: [JoinType; 17] = [
    JoinType {
        text: "JOIN",
        name: "inner",
        natural: false,
    },
    JoinType {
        text: "INNER JOIN",
        name: "inner",
        natural: false,
    },
    JoinType {
        text: "CROSS JOIN",
        name: "cross",
        natural: false,
    },
    JoinType {
        text: "LEFT JOIN",
        name: "left",
        natural: false,
    },
    JoinType {
        text: "LEFT OUTER JOIN",
        name: "left",
        natural: false,
    },
    JoinType {
        text: "RIGHT JOIN",
        name: "right",
        natural: false,
    },
    JoinType {
        text: "RIGHT OUTER JOIN",
        name: "right",
        natural: false,
    },
    JoinType {
        text: "FULL JOIN",
        name: "full",
        natural: false,
    },
    JoinType {
        text: "FULL OUTER JOIN",
        name: "full",
        natural: false,
    },
    JoinType {
        text: "LEFT SEMI JOIN",
        name: "semi",
        natural: false,
    },
    JoinType {
        text: "SEMI JOIN",
        name: "semi",
        natural: false,
    },
    JoinType {
        text: "LEFT ANTI JOIN",
        name: "anti",
        natural: false,
    },
    JoinType {
        text: "ANTI JOIN",
        name: "anti",
        natural: false,
    },
    JoinType {
        text: "NATURAL JOIN",
        name: "inner",
        natural: true,
    },
    JoinType {
        text: "NATURAL LEFT JOIN",
        name: "left",
        natural: true,
    },
    JoinType {
        text: "NATURAL FULL OUTER JOIN",
        name: "full",
        natural: true,
    },
    JoinType {
        text: "NATURAL RIGHT JOIN",
        name: "right",
        natural: true,
    },
];

fn compact(relation: &Relation) -> String {
    match &relation.kind {
        RelationKind::SetOperation {
            left,
            right,
            op,
            all,
            ..
        } => {
            let op = match op {
                SetOp::Union => "union",
                SetOp::Intersect => "intersect",
                SetOp::Except => "except",
            };
            let quantifier = if *all { "all" } else { "distinct" };
            format!("({op}-{quantifier} {} {})", compact(left), compact(right))
        }
        RelationKind::Join {
            left,
            right,
            kind,
            condition,
            ..
        } => {
            let kind = match kind {
                JoinKind::Inner => "inner",
                JoinKind::Cross => "cross",
                JoinKind::LeftOuter => "left",
                JoinKind::RightOuter => "right",
                JoinKind::FullOuter => "full",
                JoinKind::LeftSemi => "semi",
                JoinKind::LeftAnti => "anti",
            };
            let condition = match condition {
                JoinCondition::Absent => "",
                JoinCondition::On { .. } => " on",
                JoinCondition::Using { .. } => " using",
                JoinCondition::Natural => " natural",
            };
            format!("({kind}{condition} {} {})", compact(left), compact(right))
        }
        RelationKind::Project { input, items } => match (&input.kind, items.as_slice()) {
            (RelationKind::OneRow {}, [item]) => match &item.kind {
                ExprKind::Alias { names, .. } => names.join(""),
                _ => "?".to_string(),
            },
            _ => compact(input),
        },
        RelationKind::Table {
            name: Name::Parts(parts),
            ..
        } => parts.join("."),
        RelationKind::Sort { input, global, .. } => format!(
            "({} {})",
            if *global { "order" } else { "sort" },
            compact(input)
        ),
        RelationKind::Limit { input, .. } => format!("(limit {})", compact(input)),
        RelationKind::Offset { input, .. } => format!("(offset {})", compact(input)),
        _ => "?".to_string(),
    }
}

fn parsed(text: &str, options: &ParseOptions) -> String {
    match parse_query(text, options) {
        Ok(query) => compact(&query),
        Err(error) => format!("error {}", error.message()),
    }
}

fn set_pair_expected(first: &SetOperator, second: &SetOperator, legacy: bool) -> String {
    let binds_right = !legacy && second.level > first.level;
    if binds_right {
        format!("({} a ({} b c))", first.name, second.name)
    } else {
        format!("({} ({} a b) c)", second.name, first.name)
    }
}

fn select(letter: &str, value: usize) -> String {
    format!("SELECT {value} {letter}")
}

#[test]
fn every_set_operator_pair_associates_as_the_table_says() {
    let default = ParseOptions::default();
    let legacy = ParseOptions {
        legacy_set_operations: true,
        ..ParseOptions::default()
    };
    let mut checked = 0;
    let mut differing = Vec::new();
    for first in &SET_OPERATORS {
        for second in &SET_OPERATORS {
            let (a, b, c) = (select("a", 1), select("b", 2), select("c", 3));
            let cases = [
                (
                    format!("{a} {} {b} {} {c}", first.text, second.text),
                    set_pair_expected(first, second, false),
                    set_pair_expected(first, second, true),
                ),
                (
                    format!("({a} {} {b}) {} {c}", first.text, second.text),
                    format!("({} ({} a b) c)", second.name, first.name),
                    format!("({} ({} a b) c)", second.name, first.name),
                ),
                (
                    format!("{a} {} ({b} {} {c})", first.text, second.text),
                    format!("({} a ({} b c))", first.name, second.name),
                    format!("({} a ({} b c))", first.name, second.name),
                ),
            ];
            for (text, expected, expected_legacy) in cases {
                checked += 2;
                for (options, expected) in [(&default, expected), (&legacy, expected_legacy)] {
                    let got = parsed(&text, options);
                    if got != expected {
                        differing.push(format!("{text}: expected {expected}, got {got}"));
                    }
                }
            }
        }
    }
    assert_eq!(checked, 600);
    assert!(differing.is_empty(), "{differing:#?}");
}

#[test]
fn order_by_limit_and_offset_attach_to_the_whole_set_operation() {
    let options = ParseOptions::default();
    let mut differing = Vec::new();
    for operator in &SET_OPERATORS {
        let name = operator.name;
        let op = operator.text;
        let cases = [
            (
                format!("SELECT 1 a {op} SELECT 2 b ORDER BY a LIMIT 1 OFFSET 1"),
                format!("(limit (offset (order ({name} a b))))"),
            ),
            (
                format!("SELECT 1 a {op} (SELECT 2 b ORDER BY b LIMIT 1)"),
                format!("({name} a (limit (order b)))"),
            ),
            (
                format!("(SELECT 1 a LIMIT 1) {op} SELECT 2 b LIMIT 2"),
                format!("(limit ({name} (limit a) b))"),
            ),
            (
                format!("SELECT 1 a {op} SELECT 2 b SORT BY a"),
                format!("(sort ({name} a b))"),
            ),
        ];
        for (text, expected) in cases {
            let got = parsed(&text, &options);
            if got != expected {
                differing.push(format!("{text}: expected {expected}, got {got}"));
            }
        }
    }
    assert!(differing.is_empty(), "{differing:#?}");
}

fn criterion(join: &JoinType, using: bool, left: &str, right: &str) -> (String, &'static str) {
    if join.natural {
        (String::new(), " natural")
    } else if join.name == "cross" && !using {
        (String::new(), "")
    } else if using {
        (" USING (k)".to_string(), " using")
    } else {
        (format!(" ON {left}.k = {right}.k"), " on")
    }
}

#[test]
fn every_join_pair_nests_left_deep_unless_parenthesized() {
    let options = ParseOptions::default();
    let mut checked = 0;
    let mut differing = Vec::new();
    for first in &JOIN_TYPES {
        for second in &JOIN_TYPES {
            for using in [false, true] {
                let (one, one_name) = criterion(first, using, "a", "b");
                let (two, two_name) = criterion(second, using, "b", "c");
                let flat = format!(
                    "SELECT * FROM a {} b{one} {} c{two}",
                    first.text, second.text
                );
                let expected = format!(
                    "({}{two_name} ({}{one_name} a b) c)",
                    second.name, first.name
                );
                let (outer, outer_name) = criterion(first, using, "a", "c");
                let nested = format!(
                    "SELECT * FROM a {} (b {} c{two}){outer}",
                    first.text, second.text
                );
                let nested_expected = format!(
                    "({}{outer_name} a ({}{two_name} b c))",
                    first.name, second.name
                );
                for (text, expected) in [(flat, expected), (nested, nested_expected)] {
                    checked += 1;
                    let got = parsed(&text, &options);
                    if got != expected {
                        differing.push(format!("{text}: expected {expected}, got {got}"));
                    }
                }
            }
        }
    }
    assert_eq!(checked, 1156);
    assert!(differing.is_empty(), "{differing:#?}");
}

#[test]
fn comma_joins_bind_before_the_joins_that_follow_them() {
    let options = ParseOptions::default();
    let cases = [
        (
            "SELECT * FROM a, b JOIN c ON b.k = c.k",
            "(inner on (inner a b) c)",
        ),
        (
            "SELECT * FROM a JOIN b ON a.k = b.k, c",
            "(inner (inner on a b) c)",
        ),
        ("SELECT * FROM a, b, c", "(inner (inner a b) c)"),
        (
            "SELECT * FROM a, b CROSS JOIN c, d LEFT JOIN e USING (k)",
            "(left using (inner (cross (inner a b) c) d) e)",
        ),
    ];
    for (text, expected) in cases {
        assert_eq!(parsed(text, &options), expected, "{text}");
    }
}

#[test]
fn a_statement_holds_the_query_it_parsed() {
    let statement: Statement = repark_parser_spark::parse_statement(
        "SELECT 1 a UNION SELECT 2 b;",
        &ParseOptions::default(),
    )
    .expect("a statement");
    let repark_plan_spec::StatementKind::Query { query } = &statement.kind else {
        panic!("a query statement");
    };
    assert_eq!(compact(query), "(union-distinct a b)");
}
