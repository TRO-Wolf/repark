use std::time::{Duration, Instant};

use repark_error::Condition;
use repark_plan_spec::{BinaryOp, CallScope, Expr, ExprKind, Name, UnaryOp};
use repark_types::{DayTimeField, MAX_NESTING, Scalar, YearMonthField};

use crate::options::ParseOptions;
use crate::parse::{DEPTH_LIMIT, parse_data_type, parse_expression};

mod plans;

fn parse(text: &str) -> Expr {
    match parse_expression(text, &ParseOptions::default()) {
        Ok(expr) => expr,
        Err(error) => panic!("{text}: {error}"),
    }
}

fn on_small_stack(text: String) -> Result<(), Condition> {
    std::thread::Builder::new()
        .stack_size(2 * 1024 * 1024)
        .spawn(move || {
            if let Some(body) = text.strip_prefix("type:") {
                return parse_data_type(body, &ParseOptions::default())
                    .map(|_| ())
                    .map_err(|error| error.condition());
            }
            parse_expression(&text, &ParseOptions::default())
                .map(|_| ())
                .map_err(|error| error.condition())
        })
        .expect("a thread")
        .join()
        .expect("no panic")
}

fn nesting(kind: &str, depth: usize) -> String {
    match kind {
        "paren" => format!("{}1{}", "(".repeat(depth), ")".repeat(depth)),
        "call" => format!("{}1{}", "f(".repeat(depth), ")".repeat(depth)),
        "case" => format!(
            "{}1{}",
            "CASE WHEN a THEN ".repeat(depth),
            " END".repeat(depth)
        ),
        "cast" => format!("{}a{}", "CAST(".repeat(depth), " AS INT)".repeat(depth)),
        "subscript" => format!("a{}{}", "[a".repeat(depth), "]".repeat(depth)),
        "not" => format!("{}a", "NOT ".repeat(depth)),
        "minus" => format!("{}a", "- ".repeat(depth)),
        "plus" => vec!["a"; depth + 1].join(" + "),
        "colon_cast" => format!("a{}", "::INT".repeat(depth)),
        "subscripts" => format!("a{}", "[0]".repeat(depth)),
        "fields" => format!("f(a){}", ".b".repeat(depth)),
        "collate" => format!("a{}", " COLLATE UTF8_LCASE".repeat(depth)),
        "semi" => format!("a{}", ":b".repeat(depth)),
        "map" => format!("type:{}INT{}", "MAP<INT, ".repeat(depth), ">".repeat(depth)),
        "struct" => format!(
            "type:{}INT{}",
            "STRUCT<a: ".repeat(depth),
            ">".repeat(depth)
        ),
        _ => format!("type:{}INT{}", "ARRAY<".repeat(depth), ">".repeat(depth)),
    }
}

const SPARK_FIRST_FAILED: [(&str, usize); 13] = [
    ("paren", 450),
    ("call", 450),
    ("case", 450),
    ("cast", 450),
    ("subscript", 500),
    ("not", 1000),
    ("minus", 1000),
    ("plus", 1000),
    ("colon_cast", 1000),
    ("subscripts", 1000),
    ("fields", 1000),
    ("collate", 1000),
    ("semi", 900),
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
fn nested_maps_and_structs_stop_at_the_limit_on_a_two_mebibyte_stack() {
    for kind in ["map", "struct", "array"] {
        let levels = deepest(kind);
        println!("{kind}: {levels}");
        assert_eq!(levels, MAX_NESTING, "{kind}: {levels} levels");
        assert_eq!(
            on_small_stack(nesting(kind, levels + 1)),
            Err(Condition::ReparkTypeNestingTooDeep),
            "{kind} past {levels}"
        );
    }
}

#[test]
fn nesting_at_the_limit_fits_a_two_mebibyte_stack() {
    for (kind, spark) in SPARK_FIRST_FAILED {
        let levels = deepest(kind);
        println!("{kind}: {levels}");
        assert!(
            levels >= spark,
            "{kind}: {levels} levels, Spark first failed at {spark}"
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
fn a_statement_with_as_many_operators_as_the_plan_limit_parses() {
    let terms: Vec<String> = (0..repark_error::stack::PLAN_NESTING_LIMIT)
        .map(|term| format!("a = {term}"))
        .collect();
    let text = format!("SELECT a FROM t WHERE {}", terms.join(" OR "));
    let parsed = crate::parse_statement(&text, &ParseOptions::default());
    assert!(parsed.is_ok(), "{:?}", parsed.err());
}

#[test]
fn long_inputs_end_in_linear_time() {
    let started = Instant::now();
    let terms = vec!["a"; 100_000].join(" + ");
    let result = parse_expression(&terms, &ParseOptions::default());
    assert_eq!(
        result.map(|_| ()).map_err(|error| error.condition()),
        Err(Condition::FailedToParseTooComplex)
    );
    let deep = format!("{}1{}", "(".repeat(10_000), ")".repeat(10_000));
    let result = on_small_stack(deep);
    assert_eq!(result, Err(Condition::FailedToParseTooComplex));
    let joined = vec!["a"; 100_000].join(" AND ");
    assert!(parse_expression(&joined, &ParseOptions::default()).is_ok());
    assert!(
        started.elapsed() < Duration::from_secs(20),
        "{:?}",
        started.elapsed()
    );
}

fn binary_parts(expr: &Expr) -> Option<(&BinaryOp, &Expr, &Expr)> {
    if let ExprKind::Binary { op, left, right } = &expr.kind {
        return Some((op, left, right));
    }
    None
}

#[test]
fn between_takes_the_first_and() {
    let expr = parse("a BETWEEN 1 AND 2 AND b");
    let (op, left, right) = binary_parts(&expr).expect("an AND at the top");
    assert_eq!(*op, BinaryOp::And);
    assert!(
        matches!(&left.kind, ExprKind::Call { name: Name::Parts(parts), args, .. }
        if parts == &["between".to_string()] && args.len() == 3)
    );
    assert!(matches!(&right.kind, ExprKind::Column { .. }));
}

fn literal(expr: &Expr) -> Option<&Scalar> {
    if let ExprKind::Literal { value } = &expr.kind {
        return Some(value);
    }
    None
}

#[test]
fn an_interval_keeps_its_end_field() {
    let day_hour = parse("INTERVAL '1 02' DAY TO HOUR");
    match literal(&day_hour) {
        Some(Scalar::DayTimeInterval(value)) => {
            assert_eq!(value.range().start(), DayTimeField::Day);
            assert_eq!(value.range().end(), DayTimeField::Hour);
            assert_eq!(value.micros(), 93_600_000_000);
        }
        other => panic!("{other:?}"),
    }
    let units = parse("INTERVAL 1 DAY 2 MINUTES");
    match literal(&units) {
        Some(Scalar::DayTimeInterval(value)) => {
            assert_eq!(value.range().start(), DayTimeField::Day);
            assert_eq!(value.range().end(), DayTimeField::Minute);
        }
        other => panic!("{other:?}"),
    }
    match literal(&parse("INTERVAL '3' MONTH")) {
        Some(Scalar::YearMonthInterval(value)) => {
            assert_eq!(value.range().start(), YearMonthField::Month);
            assert_eq!(value.range().end(), YearMonthField::Month);
            assert_eq!(value.months(), 3);
        }
        other => panic!("{other:?}"),
    }
}

#[test]
fn a_minus_before_a_number_is_part_of_the_literal() {
    assert!(matches!(literal(&parse("-1")), Some(Scalar::Integer(-1))));
    assert!(matches!(
        literal(&parse("- 2147483648")),
        Some(Scalar::Integer(i32::MIN))
    ));
    assert!(
        matches!(literal(&parse("-1.5e3")), Some(Scalar::Double(value)) if value.to_bits() == (-1500.0f64).to_bits())
    );
    let twice = parse("- -1");
    assert!(
        matches!(&twice.kind, ExprKind::Unary { op: UnaryOp::Negate, operand }
        if matches!(literal(operand), Some(Scalar::Integer(-1))))
    );
    let column = parse("-a");
    assert!(matches!(
        &column.kind,
        ExprKind::Unary {
            op: UnaryOp::Negate,
            ..
        }
    ));
}

#[test]
fn not_in_is_not_over_in() {
    let expr = parse("a NOT IN (1, 2)");
    let ExprKind::Unary {
        op: UnaryOp::Not,
        operand,
    } = &expr.kind
    else {
        panic!("{expr:?}");
    };
    assert!(matches!(&operand.kind, ExprKind::InList { value, list }
        if matches!(value.kind, ExprKind::Column { .. }) && list.len() == 2));
    assert_eq!(
        expr.origin.span().map(|span| (span.start, span.stop)),
        Some((2, 14))
    );
}

#[test]
fn a_reserved_word_is_no_identifier_under_ansi() {
    let mut reserved = ParseOptions::default();
    reserved.words.reserved_keywords = true;
    for word in ["select", "from", "table", "user"] {
        let outcome = parse_expression(&format!("{word} + 1"), &reserved);
        assert!(outcome.is_err() || word == "user", "{word}");
        assert!(
            parse_expression(&format!("{word} + 1"), &ParseOptions::default()).is_ok(),
            "{word}"
        );
    }
    assert!(parse_expression("anti + 1", &reserved).is_ok());
    assert!(parse_expression("`select` + 1", &reserved).is_ok());
}

#[test]
fn and_and_or_build_balanced_trees() {
    let expr = parse("a AND b AND c AND d AND e");
    let (_, left, right) = binary_parts(&expr).expect("an AND");
    let (_, left_left, _) = binary_parts(left).expect("a left AND");
    assert!(binary_parts(left_left).is_some());
    let (_, right_left, _) = binary_parts(right).expect("a right AND");
    assert!(matches!(right_left.kind, ExprKind::Column { .. }));
}

#[test]
fn the_printed_tree_reads_back_equal() {
    for text in [
        "a + b * c",
        "CASE WHEN a THEN 1 ELSE DATE '2020-01-01' END",
        "sum(a) FILTER (WHERE b > 1) OVER (PARTITION BY c ORDER BY d DESC NULLS LAST ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)",
        "transform(a, x -> x + INTERVAL '1-2' YEAR TO MONTH)",
        "CAST(a AS ARRAY<TIMESTAMP_NS>)",
        "IDENTIFIER('t').c",
    ] {
        let expr = parse(text);
        let back = Expr::from_text(&expr.to_text().expect("a stored text"));
        assert_eq!(back.as_ref(), Ok(&expr), "{text}");
    }
}

#[test]
fn mutated_texts_end_in_a_tree_or_an_error() {
    let seeds = [
        "a + b * (c - d) / CAST(e AS DECIMAL(10, 2))",
        "CASE WHEN a LIKE 'x%' ESCAPE '!' THEN INTERVAL 1 DAY ELSE NULL END",
        "f(DISTINCT a => 1, b) WITHIN GROUP (ORDER BY c) OVER w",
        "x -> x[0].y::int COLLATE UTF8_LCASE",
    ];
    let pieces = [
        "(", ")", "'", "\"", "`", "--", "/*", "INTERVAL", "CAST", ",", "->", "::", "[", "]", "NOT",
        "é",
    ];
    let mut state: u64 = 7;
    let mut count = 0;
    for seed in seeds {
        for _ in 0..2_000 {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            let mut text: Vec<char> = seed.chars().collect();
            let at = usize::try_from(state >> 33).unwrap_or(0) % (text.len() + 1);
            let piece = pieces[usize::try_from(state >> 20).unwrap_or(0) % pieces.len()];
            if state.is_multiple_of(3) && at < text.len() {
                text.remove(at);
            } else {
                for (offset, character) in piece.chars().enumerate() {
                    text.insert(at + offset, character);
                }
            }
            let mutated: String = text.into_iter().collect();
            let _ = parse_expression(&mutated, &ParseOptions::default());
            count += 1;
        }
    }
    assert_eq!(count, 8_000);
}

fn structure(expr: &Expr) -> Option<(&'static str, usize)> {
    let ExprKind::Call {
        name: Name::Parts(parts),
        args,
        scope,
        ..
    } = &expr.kind
    else {
        return None;
    };
    let scope = match scope {
        CallScope::Builtin => "builtin",
        CallScope::Internal => "internal",
        CallScope::Any => "any",
    };
    (parts.as_slice() == ["struct"]).then_some((scope, args.len()))
}

#[test]
fn the_row_constructor_is_an_internal_struct_and_struct_a_builtin_one() {
    assert_eq!(structure(&parse("(a, b)")), Some(("internal", 2)));
    assert_eq!(structure(&parse("(a, (b, c))")), Some(("internal", 2)));
    assert_eq!(structure(&parse("STRUCT(a, b)")), Some(("builtin", 2)));
    assert_eq!(structure(&parse("struct(a)")), Some(("builtin", 1)));
    assert_eq!(structure(&parse("(a)")), None);
}

#[test]
fn an_in_subquery_unpacks_a_row_and_a_struct_alike() {
    for text in [
        "(a, b) IN (SELECT x, y FROM u)",
        "STRUCT(a, b) IN (SELECT x, y FROM u)",
    ] {
        let ExprKind::InSubquery { values, .. } = &parse(text).kind else {
            panic!("{text}");
        };
        assert_eq!(values.len(), 2, "{text}");
    }
    let ExprKind::InSubquery { values, .. } = &parse("((a, b)) IN (SELECT x FROM u)").kind else {
        panic!("a nested row");
    };
    assert_eq!(values.len(), 2);
}
