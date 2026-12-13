use std::sync::Arc;

use super::{Fragment, Position, Span, SqlObject, java_split_lines};

fn fragment(text: &str, start: usize, stop: usize, line: usize, column: usize) -> Fragment {
    Fragment {
        object: None,
        text: Arc::from(text),
        span: Span {
            start,
            stop,
            line,
            column,
        },
    }
}

#[test]
fn a_span_outside_its_text_has_no_fragment_and_no_summary() {
    let past_end = fragment("SELECT 1", 7, 8, 1, 7);
    assert!(!past_end.is_valid());
    assert_eq!(past_end.fragment(), "");
    assert_eq!(past_end.summary(), "");
    let reversed = fragment("SELECT 1", 5, 4, 1, 5);
    assert!(!reversed.is_valid());
    assert_eq!(reversed.summary(), "");
}

#[test]
fn offsets_count_characters_not_bytes() {
    let context = fragment("SELECT 'é', ü1", 12, 13, 1, 12);
    assert_eq!(context.fragment(), "ü1");
    assert_eq!(
        context.summary(),
        "== SQL (line 1, position 13) ==\nSELECT 'é', ü1\n            ^^\n"
    );
}

#[test]
fn the_summary_cuts_text_more_than_32_characters_from_the_fragment() {
    let text = format!("{}x{}", "a".repeat(40), "b".repeat(40));
    let summary = fragment(&text, 40, 40, 1, 40).summary();
    let expected_line = format!("...{}x{}...", "a".repeat(32), "b".repeat(32));
    let caret = format!("{}^", " ".repeat(35));
    assert_eq!(
        summary,
        format!("== SQL (line 1, position 41) ==\n{expected_line}\n{caret}\n")
    );
}

#[test]
fn the_summary_names_the_object_the_text_belongs_to() {
    let mut context = fragment("SELECT 1 / 0 AS x", 7, 11, 1, 7);
    context.object = Some(SqlObject {
        kind: "VIEW".to_string(),
        name: "db.v".to_string(),
    });
    assert_eq!(
        context.summary(),
        "== SQL of VIEW db.v (line 1, position 8) ==\nSELECT 1 / 0 AS x\n       ^^^^^\n"
    );
}

#[test]
fn the_position_block_draws_the_caret_under_the_line_it_names() {
    let position = Position {
        text: Arc::from("SELECT\n1 +\n\n"),
        line: 2,
        column: 3,
    };
    assert_eq!(
        position.block(),
        " (line 2, pos 3)\n\n== SQL ==\nSELECT\n1 +\n---^^^\n"
    );
    let past_end = Position {
        text: Arc::from("x"),
        line: 5,
        column: 0,
    };
    assert_eq!(past_end.block(), " (line 5, pos 0)\n\n== SQL ==\nx\n^^^\n");
}

#[test]
fn lines_split_as_java_splits_them() {
    assert_eq!(java_split_lines(""), vec![""]);
    assert_eq!(java_split_lines("a"), vec!["a"]);
    assert_eq!(java_split_lines("a\n"), vec!["a"]);
    assert!(java_split_lines("\n\n").is_empty());
    assert_eq!(java_split_lines("\na\n\nb\n\n"), vec!["", "a", "", "b"]);
}

#[test]
fn a_position_or_span_far_past_its_text_never_panics() {
    let far = Position {
        text: Arc::from("ab"),
        line: 1,
        column: usize::MAX,
    };
    assert_eq!(
        far.block(),
        format!(" (line 1, pos {})\n\n== SQL ==\nab\n--^^^\n", usize::MAX)
    );
    let wide = fragment("ab", 0, 1, usize::MAX, usize::MAX);
    assert!(
        wide.summary()
            .starts_with(&format!("== SQL (line {0}, position {0}) ==", usize::MAX))
    );
}
