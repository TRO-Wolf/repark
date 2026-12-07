use std::error::Error as _;
use std::sync::Arc;

use super::{Error, ParameterError};
use crate::condition::Condition;
use crate::context::{Position, QueryContext};

fn divide_by_zero() -> Error {
    Error::new(
        Condition::DivideByZero,
        [("config", "\"spark.sql.ansi.enabled\"")],
    )
    .expect("the template names config")
}

#[test]
fn a_missing_parameter_is_refused() {
    let refused = Error::new(
        Condition::UnresolvedColumnWithSuggestion,
        [("objectName", "`x`")],
    );
    assert_eq!(
        refused,
        Err(ParameterError::Missing {
            condition: Condition::UnresolvedColumnWithSuggestion,
            name: "proposal".to_string(),
        })
    );
    let none: [(&str, String); 0] = [];
    assert!(matches!(
        Error::new(Condition::InternalError, none),
        Err(ParameterError::Missing { .. })
    ));
}

#[test]
fn an_unknown_parameter_is_refused() {
    let refused = Error::new(
        Condition::UnresolvedColumnWithoutSuggestion,
        [("objectName", "`x`"), ("proposal", "`y`")],
    );
    assert_eq!(
        refused,
        Err(ParameterError::Unknown {
            condition: Condition::UnresolvedColumnWithoutSuggestion,
            name: "proposal".to_string(),
        })
    );
    let no_parameters = Error::new(Condition::ParseEmptyStatement, [("hint", "")]);
    assert_eq!(
        no_parameters,
        Err(ParameterError::Unknown {
            condition: Condition::ParseEmptyStatement,
            name: "hint".to_string(),
        })
    );
}

#[test]
fn a_parameter_given_twice_is_refused() {
    let refused = Error::new(
        Condition::InternalError,
        [("message", "a"), ("message", "b")],
    );
    assert!(matches!(refused, Err(ParameterError::Duplicate { .. })));
}

#[test]
fn parameters_are_read_by_name_in_any_order_given() {
    let error = Error::new(
        Condition::ParseSyntaxError,
        [
            ("hint", ": extra input ')'".to_string()),
            ("error", "')'".to_string()),
        ],
    )
    .expect("both parameters");
    assert_eq!(error.parameter("error"), Some("')'"));
    assert_eq!(error.parameter("hint"), Some(": extra input ')'"));
    assert_eq!(error.parameter("nope"), None);
    let names: Vec<&str> = error.parameters().map(|(name, _)| name).collect();
    assert_eq!(names, vec!["error", "hint"]);
    assert_eq!(
        error.message(),
        "[PARSE_SYNTAX_ERROR] Syntax error at or near ')': extra input ')'. SQLSTATE: 42601"
    );
}

#[test]
fn a_condition_without_parameters_renders_its_template() {
    let none: [(&str, String); 0] = [];
    let error = Error::new(Condition::ParseEmptyStatement, none).expect("no parameters");
    assert_eq!(
        error.message(),
        "[PARSE_EMPTY_STATEMENT] Syntax error, unexpected empty statement. SQLSTATE: 42617"
    );
    assert_eq!(error.to_string(), format!("\n{}", error.message()));
}

#[test]
fn a_refused_parameter_becomes_an_internal_error() {
    let problem = ParameterError::Missing {
        condition: Condition::DivideByZero,
        name: "config".to_string(),
    };
    let error = Error::from(problem);
    assert_eq!(error.condition(), Condition::InternalError);
    assert_eq!(
        error.to_string(),
        "[INTERNAL_ERROR] missing message parameter <config> for DIVIDE_BY_ZERO SQLSTATE: XX000"
    );
}

#[test]
fn the_cause_is_the_error_source() {
    let error = Error::internal("outer").with_cause(divide_by_zero());
    assert_eq!(error.cause(), Some(&divide_by_zero()));
    let source = error.source().map(ToString::to_string);
    assert_eq!(source, Some(divide_by_zero().to_string()));
    assert!(divide_by_zero().source().is_none());
}

#[test]
fn an_analysis_error_at_a_position_prints_the_line_and_pos() {
    let error = Error::new(Condition::SchemaNotFound, [("schemaName", "`s`")])
        .expect("one parameter")
        .with_context(QueryContext::Position(Position {
            text: Arc::from("USE s"),
            line: 1,
            column: 4,
        }));
    assert!(error.to_string().ends_with("SQLSTATE: 42704; line 1 pos 4"));
    assert_eq!(error.summary(), None);
}

#[test]
fn a_runtime_error_at_a_position_prints_only_its_message() {
    let error = divide_by_zero().with_context(QueryContext::Position(Position {
        text: Arc::from("SELECT 1 / 0"),
        line: 1,
        column: 7,
    }));
    assert_eq!(error.to_string(), error.message());
}

#[test]
fn a_command_without_a_position_prints_only_for_a_parse_error() {
    let command = QueryContext::Command(Arc::from("SELECT 1 /* x"));
    let unclosed = Error::new(
        Condition::UnclosedBracketedComment,
        Vec::<(&str, &str)>::new(),
    )
    .map(|error| error.with_context(command.clone()));
    assert_eq!(
        unclosed.map(|error| error.to_string()),
        Ok("\n[UNCLOSED_BRACKETED_COMMENT] Found an unclosed bracketed comment. Please, append */ at the end of the comment. SQLSTATE: 42601\n== SQL ==\nSELECT 1 /* x".to_string())
    );
    let runtime = divide_by_zero().with_context(command);
    assert_eq!(runtime.to_string(), runtime.message());
    assert_eq!(runtime.summary(), None);
}

#[test]
fn errors_are_plain_values_that_cross_threads() {
    fn plain<T: Clone + PartialEq + Send + Sync + 'static>() {}
    plain::<Error>();
    let error = divide_by_zero();
    let moved = std::thread::spawn(move || error)
        .join()
        .expect("the thread returns");
    assert_eq!(moved, divide_by_zero());
}
