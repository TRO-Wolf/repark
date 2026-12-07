use std::sync::Arc;

use super::{ERROR_TEXT_HEADER, MAX_CAUSE_DEPTH};
use crate::condition::Condition;
use crate::context::{Fragment, Position, QueryContext, Span, SqlObject};
use crate::error::Error;

const AWKWARD: &str = "tab\there, \"double\" and 'single' quotes,\nnew line, back\\slash, é";

fn with_every_parameter(condition: Condition) -> Error {
    let names = condition.parameters();
    Error::new(
        condition,
        names
            .iter()
            .map(|name| (*name, format!("{name}: {AWKWARD}"))),
    )
    .expect("every parameter is given")
}

fn multi_line_fragment() -> QueryContext {
    QueryContext::Fragment(Fragment {
        object: Some(SqlObject {
            kind: "VIEW".to_string(),
            name: "c.d.v\tx".to_string(),
        }),
        text: Arc::from("SELECT `a\nb`,\n\tc\nFROM t"),
        span: Span {
            start: 7,
            stop: 11,
            line: 1,
            column: 7,
        },
    })
}

#[test]
fn every_condition_loads_back_equal_with_awkward_parameters_and_a_multi_line_fragment() {
    for condition in Condition::ALL {
        let plain = with_every_parameter(condition);
        assert_eq!(Error::from_text(&plain.to_text()), Ok(plain.clone()));
        let placed = plain.with_context(multi_line_fragment());
        assert_eq!(Error::from_text(&placed.to_text()), Ok(placed));
    }
}

#[test]
fn a_position_and_a_chain_of_causes_load_back_equal() {
    let position = QueryContext::Position(Position {
        text: Arc::from("SELECT 1\nFROM FROM"),
        line: 2,
        column: 5,
    });
    let inner = Error::internal("inner\ncause").with_context(multi_line_fragment());
    let middle = with_every_parameter(Condition::ParseSyntaxError)
        .with_context(position)
        .with_cause(inner);
    let outer = with_every_parameter(Condition::DivideByZero).with_cause(middle);
    let text = outer.to_text();
    assert!(text.starts_with(&format!("{ERROR_TEXT_HEADER}\ncondition\tDIVIDE_BY_ZERO\n")));
    assert_eq!(
        text.lines()
            .filter(|line| line.starts_with("condition\t"))
            .count(),
        3
    );
    assert_eq!(Error::from_text(&text), Ok(outer));
}

#[test]
fn a_command_without_a_position_loads_back_equal() {
    let error = with_every_parameter(Condition::UnclosedBracketedComment)
        .with_context(QueryContext::Command(Arc::from("SELECT 1 /* a\tb")));
    let text = error.to_text();
    assert!(text.ends_with("text\tSELECT 1 /* a\\tb\n"));
    assert_eq!(Error::from_text(&text), Ok(error));
}

#[test]
fn malformed_text_is_refused_as_an_internal_error() {
    let refused = |text: &str| {
        let refusal = Error::from_text(text).expect_err("malformed text");
        assert_eq!(refusal.condition(), Condition::InternalError, "{text:?}");
    };
    refused("");
    refused("repark-error 2\ncondition\tINTERNAL_ERROR\nparameter\tmessage\tx");
    refused(ERROR_TEXT_HEADER);
    refused(&format!("{ERROR_TEXT_HEADER}\nparameter\tmessage\tx"));
    refused(&format!("{ERROR_TEXT_HEADER}\ncondition\tNOT_A_CONDITION"));
    refused(&format!("{ERROR_TEXT_HEADER}\ncondition\tINTERNAL_ERROR"));
    refused(&format!(
        "{ERROR_TEXT_HEADER}\ncondition\tINTERNAL_ERROR\nparameter\tmessage\tbad\\q"
    ));
    refused(&format!(
        "{ERROR_TEXT_HEADER}\ncondition\tINTERNAL_ERROR\nparameter\tmessage\tx\nfragment\t1\t2\t1\t1"
    ));
    refused(&format!(
        "{ERROR_TEXT_HEADER}\ncondition\tINTERNAL_ERROR\nparameter\tmessage\tx\nfragment\t1\tz\t1\t1\ntext\tab"
    ));
    refused(&format!(
        "{ERROR_TEXT_HEADER}\ncondition\tINTERNAL_ERROR\nparameter\tmessage\tx\ntext\ta\ntext\tb"
    ));
    refused(&format!(
        "{ERROR_TEXT_HEADER}\ncondition\tINTERNAL_ERROR\nparameter\tmessage\tx\nwhat\tever"
    ));
}

#[test]
fn causes_nested_past_the_limit_are_refused() {
    let mut deep = Error::internal("0");
    for level in 1..MAX_CAUSE_DEPTH {
        deep = Error::internal(level.to_string()).with_cause(deep);
    }
    assert_eq!(Error::from_text(&deep.to_text()), Ok(deep.clone()));
    let too_deep = Error::internal("over").with_cause(deep);
    let refusal = Error::from_text(&too_deep.to_text()).expect_err("too deep");
    assert_eq!(
        refusal.parameter("message"),
        Some("error text nests causes too deeply")
    );
}
