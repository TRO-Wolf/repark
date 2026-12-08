use repark_error::stack::PLAN_NESTING_LIMIT;
use repark_plan_spec::Expr;

use super::nesting;
use crate::options::ParseOptions;
use crate::parse::{DEPTH_LIMIT, parse_expression};

const SMALL_STACK: usize = 2 << 20;

fn on_small_stack<T: Send + 'static>(work: impl FnOnce() -> T + Send + 'static) -> T {
    std::thread::Builder::new()
        .stack_size(SMALL_STACK)
        .spawn(work)
        .expect("a thread")
        .join()
        .expect("no abort")
}

fn groups(text: &str) -> usize {
    let (mut now, mut deepest) = (0usize, 0usize);
    let (mut quoted, mut escaped) = (false, false);
    for character in text.chars() {
        if quoted {
            if escaped {
                escaped = false;
            } else if character == '\\' {
                escaped = true;
            } else if character == '"' {
                quoted = false;
            }
            continue;
        }
        match character {
            '"' => quoted = true,
            '(' | '[' => {
                now += 1;
                deepest = deepest.max(now);
            }
            ')' | ']' => now = now.saturating_sub(1),
            _ => {}
        }
    }
    deepest
}

fn parses(text: String) -> bool {
    on_small_stack(move || parse_expression(&text, &ParseOptions::default()).is_ok())
}

fn deepest(make: fn(usize) -> String) -> usize {
    let (mut low, mut high) = (1, DEPTH_LIMIT + 2);
    while low + 1 < high {
        let middle = low.midpoint(high);
        if parses(make(middle)) {
            low = middle;
        } else {
            high = middle;
        }
    }
    low
}

fn round_trip(text: String) -> usize {
    on_small_stack(move || {
        let expr = parse_expression(&text, &ParseOptions::default()).expect("parses");
        let printed = expr.to_text().expect("a stored text");
        let back = Expr::from_text(&printed).expect("reads back");
        assert!(back == expr, "read back unequal");
        let copy = expr.clone();
        drop(back);
        drop(expr);
        drop(copy);
        groups(&printed)
    })
}

fn at_the_parser_limit(name: &str, make: fn(usize) -> String) {
    let levels = deepest(make);
    assert!(!parses(make(levels + 1)), "{name}: {} parses", levels + 1);
    let depth = round_trip(make(levels));
    println!("{name}: {levels} levels, {depth} groups");
    assert!(
        depth <= PLAN_NESTING_LIMIT / 2,
        "{name}: {depth} groups, more than half of {PLAN_NESTING_LIMIT}"
    );
}

#[test]
fn parentheses_at_the_parser_limit_round_trip() {
    at_the_parser_limit("paren", |n| nesting("paren", n));
}

#[test]
fn calls_at_the_parser_limit_round_trip() {
    at_the_parser_limit("call", |n| nesting("call", n));
}

#[test]
fn cases_at_the_parser_limit_round_trip() {
    at_the_parser_limit("case", |n| nesting("case", n));
}

#[test]
fn casts_at_the_parser_limit_round_trip() {
    at_the_parser_limit("cast", |n| nesting("cast", n));
}

#[test]
fn subscripts_at_the_parser_limit_round_trip() {
    at_the_parser_limit("subscript", |n| nesting("subscript", n));
}

#[test]
fn nots_at_the_parser_limit_round_trip() {
    at_the_parser_limit("not", |n| nesting("not", n));
}

#[test]
fn minus_signs_at_the_parser_limit_round_trip() {
    at_the_parser_limit("minus", |n| nesting("minus", n));
}

#[test]
fn plus_links_at_the_parser_limit_round_trip() {
    at_the_parser_limit("plus", |n| nesting("plus", n));
}

#[test]
fn array_types_at_the_parser_limit_round_trip() {
    at_the_parser_limit("array", |n| {
        format!("CAST(a AS {}INT{})", "ARRAY<".repeat(n), ">".repeat(n))
    });
}

#[test]
fn a_mixed_chain_at_the_parser_limit_round_trips() {
    at_the_parser_limit("mixed", |n| {
        format!(
            "{}CAST(a[a] AS ARRAY<INT>){}",
            "NOT - f(CASE WHEN a THEN ".repeat(n),
            " END) + a".repeat(n)
        )
    });
}

#[test]
fn colon_casts_at_the_parser_limit_round_trip() {
    at_the_parser_limit("colon_cast", |n| nesting("colon_cast", n));
}

#[test]
fn subscript_chains_at_the_parser_limit_round_trip() {
    at_the_parser_limit("subscripts", |n| nesting("subscripts", n));
}

#[test]
fn field_chains_at_the_parser_limit_round_trip() {
    at_the_parser_limit("fields", |n| nesting("fields", n));
}

#[test]
fn collate_chains_at_the_parser_limit_round_trip() {
    at_the_parser_limit("collate", |n| nesting("collate", n));
}

#[test]
fn semi_structured_chains_at_the_parser_limit_round_trip() {
    at_the_parser_limit("semi", |n| nesting("semi", n));
}

#[test]
fn the_parser_limit_stays_below_half_the_plan_limit() {
    let units = std::hint::black_box(DEPTH_LIMIT);
    assert!(
        units + 8 <= PLAN_NESTING_LIMIT / 2,
        "{units} units against a plan limit of {PLAN_NESTING_LIMIT}"
    );
}
