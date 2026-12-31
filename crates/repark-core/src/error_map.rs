//! Classify DataFusion and Iceberg errors into the crate-wide error taxonomy.

use std::collections::HashMap;

use datafusion::error::DataFusionError;
use datafusion::sql::sqlparser::parser::ParserError;
use iceberg::ErrorKind;
use repark_common::{Error, Result};
use repark_iceberg::write::CommitStateUnknownError;
use repark_iceberg::write::merge::OPERATION_ID_PROP;
#[cfg(test)]
use repark_iceberg::write::unsupported_error;
pub use repark_iceberg::write::{
    IllegalArgumentMarker, NumberFormatMarker, UnsupportedMarker, illegal_argument_error,
};

use crate::object_store_s3;

/// DataFusion error partition used before conversion to [`Error`].
#[derive(Debug)]
pub(crate) enum EngineErrorKind<'a> {
    Parse,
    Analysis,
    /// `DataFusionError::NotImplemented`.
    Unsupported,
    IllegalArgument,
    IllegalArgumentMarked(&'a IllegalArgumentMarker),
    NumberFormatMarked(&'a NumberFormatMarker),
    ArithmeticOverflow(&'a str),
    UnsupportedMarked(&'a UnsupportedMarker),
    /// A peeled `External` wrapping a live [`iceberg::Error`], classified by its `kind()`.
    Iceberg(&'a iceberg::Error),
    CommitStateUnknown(&'a CommitStateUnknownError),
    Connect(&'a repark_connect::ConnectError),
    Other,
}

/// Cap wrapper peeling.
pub(crate) const MAX_ERROR_PEEL_DEPTH: usize = 32;

const ARITHMETIC_OVERFLOW_HEAD: &str = "[ARITHMETIC_OVERFLOW]";
const CAST_OVERFLOW_IN_TABLE_INSERT_HEAD: &str = "[CAST_OVERFLOW_IN_TABLE_INSERT]";
const CAUSED_BY_SEPARATOR: &str = "\ncaused by\n";
const COERCION_FAILED_MARKER: &str = "user-defined coercion failed with: ";
const DISTINCT_WINDOW_GUARD_HEADER: &str = "distinct_window_guard\ncaused by\n";
const NATIVE_DISTINCT_GUARD_HEADER: &str = "native_distinct_aggregate_guard\ncaused by\n";
const DISTINCT_WINDOW_RULE_HEADER: &str = "spark_distinct_window\ncaused by\n";
const COLLECT_NULLS_RULE_HEADER: &str = "spark_collect_nulls_clause\ncaused by\n";
const GROUPING_MISMATCH_HEAD: &str = "[GROUPING_ID_COLUMN_MISMATCH]";
const GROUPING_UNSUPPORTED_HEAD: &str = "[UNSUPPORTED_GROUPING_EXPRESSION]";
const JOIN_NONDET_HEAD: &str = "[INVALID_NON_DETERMINISTIC_EXPRESSIONS]";
const JOIN_NOT_BOOLEAN_HEAD: &str = "[JOIN_CONDITION_IS_NOT_BOOLEAN_TYPE]";
const JOIN_RULE_HEADER: &str = "join_condition_refusals\ncaused by\n";
const PLAN_DISPLAY_PREFIX: &str = "Error during planning: ";
const SQLSTATE_MARKER: &str = "SQLSTATE: ";
const SQLSTATE_LEN: usize = 5;
const STRUCT_RULE_HEADER: &str = "struct_operands_by_position\ncaused by\n";
const STRUCT_PLANNER_HEAD: &str = "[DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES]";
const SCHEMA_ERROR_PREFIX: &str = "Schema error: ";

fn coercion_refusal_message(display: &str) -> Option<String> {
    let rest = display.split(COERCION_FAILED_MARKER).nth(1)?;
    let rest = rest.strip_prefix(PLAN_DISPLAY_PREFIX).unwrap_or(rest);
    if !rest.starts_with('[') {
        return None;
    }
    let state_start = rest.find(SQLSTATE_MARKER)? + SQLSTATE_MARKER.len();
    let state = rest.get(state_start..state_start + SQLSTATE_LEN)?;
    if !state.bytes().all(|byte| byte.is_ascii_alphanumeric()) {
        return None;
    }
    rest.get(..state_start + SQLSTATE_LEN).map(str::to_string)
}

fn distinct_window_refusal_message(display: &str) -> Option<String> {
    let rest = display
        .strip_prefix(DISTINCT_WINDOW_RULE_HEADER)
        .or_else(|| display.strip_prefix(COLLECT_NULLS_RULE_HEADER))?;
    Some(
        rest.strip_prefix(PLAN_DISPLAY_PREFIX)
            .unwrap_or(rest)
            .to_string(),
    )
}

fn grouping_refusal_message(display: &str) -> Option<String> {
    let rest = display
        .rsplit_once(CAUSED_BY_SEPARATOR)
        .map_or(display, |(_, tail)| tail);
    let rest = rest.strip_prefix(PLAN_DISPLAY_PREFIX).unwrap_or(rest);
    if !rest.starts_with(GROUPING_MISMATCH_HEAD) && !rest.starts_with(GROUPING_UNSUPPORTED_HEAD) {
        return None;
    }
    let state_start = rest.find(SQLSTATE_MARKER)? + SQLSTATE_MARKER.len();
    let state = rest.get(state_start..state_start + SQLSTATE_LEN)?;
    if !state.bytes().all(|byte| byte.is_ascii_alphanumeric()) {
        return None;
    }
    rest.get(..state_start + SQLSTATE_LEN).map(str::to_string)
}

fn join_refusal_message(display: &str) -> Option<String> {
    let rest = display.strip_prefix(JOIN_RULE_HEADER)?;
    let rest = rest.strip_prefix(PLAN_DISPLAY_PREFIX).unwrap_or(rest);
    if !rest.starts_with(JOIN_NONDET_HEAD) && !rest.starts_with(JOIN_NOT_BOOLEAN_HEAD) {
        return None;
    }
    let state_start = rest.find(SQLSTATE_MARKER)? + SQLSTATE_MARKER.len();
    let state = rest.get(state_start..state_start + SQLSTATE_LEN)?;
    if !state.bytes().all(|byte| byte.is_ascii_alphanumeric()) {
        return None;
    }
    rest.get(..state_start + SQLSTATE_LEN).map(str::to_string)
}

fn struct_refusal_message(display: &str) -> Option<String> {
    let rest = match display.strip_prefix(STRUCT_RULE_HEADER) {
        Some(rest) if rest.starts_with(SCHEMA_ERROR_PREFIX) => return Some(rest.to_string()),
        Some(rest) => rest.strip_prefix(PLAN_DISPLAY_PREFIX).unwrap_or(rest),
        None => display
            .strip_prefix(PLAN_DISPLAY_PREFIX)
            .filter(|rest| rest.starts_with(STRUCT_PLANNER_HEAD))?,
    };
    if !rest.starts_with('[') {
        return None;
    }
    let state_start = rest.find(SQLSTATE_MARKER)? + SQLSTATE_MARKER.len();
    let state = rest.get(state_start..state_start + SQLSTATE_LEN)?;
    if !state.bytes().all(|byte| byte.is_ascii_alphanumeric()) {
        return None;
    }
    rest.get(..state_start + SQLSTATE_LEN).map(str::to_string)
}

fn spark_parse_message(error: &DataFusionError) -> String {
    let mut current = error;
    for _ in 0..MAX_ERROR_PEEL_DEPTH {
        match current {
            DataFusionError::SQL(parser_error, _) => {
                return match parser_error.as_ref() {
                    ParserError::ParserError(message) if message.starts_with('[') => {
                        message.clone()
                    }
                    _ => error.to_string(),
                };
            }
            DataFusionError::Context(_, inner) | DataFusionError::Diagnostic(_, inner) => {
                current = inner;
            }
            DataFusionError::Shared(inner) => current = inner,
            DataFusionError::Collection(errors) => match errors.first() {
                Some(first) => current = first,
                None => return error.to_string(),
            },
            _ => return error.to_string(),
        }
    }
    error.to_string()
}

fn classify_external_tail<'a>(
    inner: &'a (dyn std::error::Error + Send + Sync + 'static),
) -> EngineErrorKind<'a> {
    if let Some(marker) = inner.downcast_ref::<NumberFormatMarker>() {
        return EngineErrorKind::NumberFormatMarked(marker);
    }
    if let Some(marker) = inner.downcast_ref::<UnsupportedMarker>() {
        return EngineErrorKind::UnsupportedMarked(marker);
    }
    if let Some(connect) = inner.downcast_ref::<repark_connect::ConnectError>() {
        return EngineErrorKind::Connect(connect);
    }
    match inner.downcast_ref::<iceberg::Error>() {
        Some(iceberg_error) => EngineErrorKind::Iceberg(iceberg_error),
        None => EngineErrorKind::Other,
    }
}

fn connect_message(error: &DataFusionError, connect: &repark_connect::ConnectError) -> String {
    let mut parts = Vec::new();
    let mut current = error;
    for _ in 0..MAX_ERROR_PEEL_DEPTH {
        match current {
            DataFusionError::Context(context, inner) => {
                parts.push(context.clone());
                current = inner;
            }
            DataFusionError::Diagnostic(_, inner) => current = inner,
            DataFusionError::Shared(inner) => current = inner,
            _ => break,
        }
    }
    parts.push(connect.to_string());
    parts.join(": ")
}

/// Classify a DataFusion error after peeling wrapper variants up to [`MAX_ERROR_PEEL_DEPTH`].
pub(crate) fn classify_datafusion_error(error: &DataFusionError) -> EngineErrorKind<'_> {
    let mut current = error;
    for _ in 0..MAX_ERROR_PEEL_DEPTH {
        match current {
            DataFusionError::SQL(_, _) => return EngineErrorKind::Parse,
            DataFusionError::Plan(_) | DataFusionError::SchemaError(_, _) => {
                return EngineErrorKind::Analysis;
            }
            DataFusionError::NotImplemented(_) => return EngineErrorKind::Unsupported,
            DataFusionError::Configuration(_) => return EngineErrorKind::IllegalArgument,
            DataFusionError::External(inner) => {
                return match inner.downcast_ref::<CommitStateUnknownError>() {
                    Some(stamped) => EngineErrorKind::CommitStateUnknown(stamped),
                    None => match inner.downcast_ref::<IllegalArgumentMarker>() {
                        Some(marker) => EngineErrorKind::IllegalArgumentMarked(marker),
                        None => classify_external_tail(inner.as_ref()),
                    },
                };
            }
            DataFusionError::Context(_, inner) | DataFusionError::Diagnostic(_, inner) => {
                current = &**inner;
            }
            DataFusionError::Shared(inner) => current = &**inner,
            DataFusionError::Collection(errors) => match errors.first() {
                Some(first) => current = first,
                None => return EngineErrorKind::Other,
            },
            DataFusionError::Execution(message)
                if message.starts_with(ARITHMETIC_OVERFLOW_HEAD)
                    || message.starts_with(CAST_OVERFLOW_IN_TABLE_INSERT_HEAD) =>
            {
                return EngineErrorKind::ArithmeticOverflow(message);
            }
            _ => return EngineErrorKind::Other,
        }
    }
    EngineErrorKind::Other
}

#[allow(clippy::needless_pass_by_value)]
#[must_use]
pub fn engine_err_for_sql(sql: &str, err: DataFusionError) -> Error {
    if !matches!(classify_datafusion_error(&err), EngineErrorKind::Parse)
        && let Some(message) =
            crate::unknown_routine::map_unknown_routine_message(sql, &err.to_string())
    {
        return Error::Analysis(message);
    }
    engine_err(err)
}

/// Convert one DataFusion error into the crate-wide [`Error`] taxonomy.
#[allow(clippy::needless_pass_by_value)]
#[must_use]
pub fn engine_err(err: DataFusionError) -> Error {
    if let Some(refusal) = repark_iceberg::write::EncryptedTableRefusal::find(&err) {
        return Error::NotImplemented(refusal.to_string());
    }
    match classify_datafusion_error(&err) {
        EngineErrorKind::Parse => Error::Parse(spark_parse_message(&err)),
        EngineErrorKind::Analysis => {
            let display = err.to_string();
            Error::Analysis(
                grouping_refusal_message(&display)
                    .or_else(|| coercion_refusal_message(&display))
                    .or_else(|| join_refusal_message(&display))
                    .or_else(|| struct_refusal_message(&display))
                    .or_else(|| distinct_window_refusal_message(&display))
                    .unwrap_or(display),
            )
        }
        EngineErrorKind::ArithmeticOverflow(message) => Error::Arithmetic(message.to_string()),
        EngineErrorKind::Unsupported => {
            let display = err.to_string();
            Error::NotImplemented(
                match display
                    .strip_prefix(DISTINCT_WINDOW_GUARD_HEADER)
                    .or_else(|| display.strip_prefix(NATIVE_DISTINCT_GUARD_HEADER))
                {
                    Some(rest) => rest.to_string(),
                    None => display,
                },
            )
        }
        EngineErrorKind::IllegalArgument => Error::IllegalArgument(err.to_string()),
        EngineErrorKind::IllegalArgumentMarked(marker) => Error::IllegalArgument(marker.0.clone()),
        EngineErrorKind::NumberFormatMarked(marker) => Error::NumberFormat(marker.0.clone()),
        EngineErrorKind::UnsupportedMarked(marker) => Error::NotImplemented(marker.0.clone()),
        EngineErrorKind::Iceberg(iceberg_error) => classify_iceberg_error(iceberg_error),
        EngineErrorKind::CommitStateUnknown(stamped) => Error::CommitStateUnknown {
            message: stamped.inner().to_string(),
            operation_id: Some(stamped.operation_id().to_string()),
        },
        EngineErrorKind::Connect(connect) => {
            let message = connect_message(&err, connect);
            match Error::from(connect.clone()) {
                Error::Config(_) => Error::Config(message),
                Error::NotImplemented(_) => Error::NotImplemented(message),
                Error::CommitStateUnknown { operation_id, .. } => Error::CommitStateUnknown {
                    message,
                    operation_id,
                },
                _ => Error::DataFusion(message),
            }
        }
        EngineErrorKind::Other => Error::DataFusion(err.to_string()),
    }
}

/// Resolve the optional S3 region override from the two accepted config spellings.
pub(crate) fn resolve_s3_region_override(
    config: &HashMap<String, String>,
) -> Result<Option<String>> {
    let repark = config.get(object_store_s3::REPARK_S3A_REGION_CONFIG_KEY);
    let spark = config.get(object_store_s3::S3A_REGION_CONFIG_KEY);
    match (repark, spark) {
        (Some(left), Some(right)) if left != right => Err(Error::Config(format!(
            "conflicting S3 region config: `{}` and `{}` set different values",
            object_store_s3::REPARK_S3A_REGION_CONFIG_KEY,
            object_store_s3::S3A_REGION_CONFIG_KEY,
        ))),
        (Some(value), _) | (_, Some(value)) => Ok(Some(value.clone())),
        (None, None) => Ok(None),
    }
}

fn iceberg_message(error: &iceberg::Error) -> String {
    let text = error.to_string();
    let Some(id) = error.context_value(OPERATION_ID_PROP) else {
        return text;
    };
    let entry = format!("{OPERATION_ID_PROP}: {id}");
    let alone = format!(", context: {{ {entry} }}");
    let leading = format!("{{ {entry}, ");
    let following = format!(", {entry}");
    if text.contains(&alone) {
        text.replacen(&alone, "", 1)
    } else if text.contains(&leading) {
        text.replacen(&leading, "{ ", 1)
    } else {
        text.replacen(&following, "", 1)
    }
}

/// Classify a live [`iceberg::Error`] by structured [`iceberg::ErrorKind`] before choosing
pub(crate) fn classify_iceberg_error(error: &iceberg::Error) -> Error {
    let message = iceberg_message(error);
    match error.kind() {
        ErrorKind::FeatureUnsupported => Error::NotImplemented(message),
        ErrorKind::TableNotFound
        | ErrorKind::NamespaceNotFound
        | ErrorKind::ViewNotFound
        | ErrorKind::TableAlreadyExists
        | ErrorKind::NamespaceAlreadyExists
        | ErrorKind::ViewAlreadyExists => Error::Analysis(message),
        ErrorKind::CommitStateUnknown => Error::CommitStateUnknown {
            message,
            operation_id: None,
        },
        #[allow(clippy::match_same_arms)]
        ErrorKind::PreconditionFailed
        | ErrorKind::Unexpected
        | ErrorKind::DataInvalid
        | ErrorKind::CatalogCommitConflicts => Error::Iceberg(message),
        _ => Error::Iceberg(message),
    }
}

/// Convert an iceberg error into the crate-wide [`Error`], classified by its structured kind.
#[allow(clippy::needless_pass_by_value)]
pub(crate) fn iceberg_err(err: iceberg::Error) -> Error {
    classify_iceberg_error(&err)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn illegal_argument_marker_maps_to_illegal_argument() {
        let error = engine_err(illegal_argument_error(
            "Cannot use options [foo]".to_string(),
        ));
        assert_eq!(
            error.exception_class(),
            repark_common::ErrorClass::IllegalArgument
        );
        assert!(
            matches!(error, Error::IllegalArgument(message) if message == "Cannot use options [foo]")
        );
    }

    #[test]
    fn number_format_marker_maps_to_number_format() {
        let error = engine_err(repark_iceberg::write::number_format_error("x"));
        assert_eq!(
            error.exception_class(),
            repark_common::ErrorClass::NumberFormat
        );
        assert!(
            matches!(error, Error::NumberFormat(message) if message == "For input string: \"x\"")
        );
    }

    #[cfg(feature = "postgres")]
    #[test]
    fn connect_commit_unknown_maps_to_commit_state_unknown() {
        let relation =
            repark_connect::QualifiedRelation::parse("public.t").expect("a test relation");
        let error = engine_err(
            DataFusionError::External(Box::new(repark_connect::ConnectError::CommitUnknown {
                relation,
            }))
            .context("database source `jdbc`".to_string()),
        );
        assert!(matches!(
            error,
            Error::CommitStateUnknown {
                operation_id: None,
                ..
            }
        ));
        let message = error.to_string();
        assert!(message.contains("database source `jdbc`"), "{message}");
        assert!(message.contains("ended without an answer"), "{message}");
    }

    #[test]
    fn unsupported_marker_maps_to_not_implemented_verbatim() {
        let error = engine_err(unsupported_error(
            "Creating a view is not supported by catalog: glue".to_string(),
        ));
        assert_eq!(
            error.exception_class(),
            repark_common::ErrorClass::Unsupported
        );
        assert!(matches!(error, Error::NotImplemented(message)
                if message == "Creating a view is not supported by catalog: glue"));
    }

    #[test]
    fn illegal_argument_marker_survives_context_wrapping() {
        let wrapped = DataFusionError::Context(
            "rewrite".to_string(),
            Box::new(illegal_argument_error("boom".to_string())),
        );
        let error = engine_err(wrapped);
        assert!(matches!(error, Error::IllegalArgument(_)));
    }

    #[test]
    fn arithmetic_overflow_execution_maps_to_arithmetic_verbatim() {
        let message = "[ARITHMETIC_OVERFLOW] conv overflow. If necessary set \"spark.sql.ansi.enabled\" \
             to \"false\" to bypass this error. SQLSTATE: 22003";
        let error = engine_err(DataFusionError::Execution(message.to_string()));
        assert_eq!(
            error.exception_class(),
            repark_common::ErrorClass::Arithmetic
        );
        assert!(matches!(error, Error::Arithmetic(text) if text == message));
    }

    #[test]
    fn cast_overflow_in_table_insert_maps_to_arithmetic_verbatim() {
        let message = "[CAST_OVERFLOW_IN_TABLE_INSERT] Fail to assign a value of \"DOUBLE\" type \
             to the \"BIGINT\" type column or variable `v` due to an overflow. Use `try_cast` on \
             the input value to tolerate overflow and return NULL instead. SQLSTATE: 22003";
        let error = engine_err(DataFusionError::Execution(message.to_string()));
        assert_eq!(
            error.exception_class(),
            repark_common::ErrorClass::Arithmetic
        );
        assert!(matches!(error, Error::Arithmetic(text) if text == message));
    }

    #[test]
    fn arithmetic_overflow_survives_context_wrapping() {
        let wrapped = DataFusionError::Context(
            "compute".to_string(),
            Box::new(DataFusionError::Execution(
                "[ARITHMETIC_OVERFLOW] conv overflow. SQLSTATE: 22003".to_string(),
            )),
        );
        let error = engine_err(wrapped);
        assert!(matches!(error, Error::Arithmetic(_)));
    }

    #[test]
    fn plain_execution_stays_base() {
        let error = engine_err(DataFusionError::Execution("Cast error: boom".to_string()));
        assert_eq!(error.exception_class(), repark_common::ErrorClass::Base);
    }

    #[test]
    fn coercion_wrap_peels_to_the_refusal_payload() {
        let payload = "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"bin(<expr>)\" \
         due to data type mismatch: The first parameter requires the \"BIGINT\" type, however \
         the argument has the type \"BOOLEAN\". SQLSTATE: 42K09";
        let display = format!(
            "Execution error: Function 'bin' user-defined coercion failed with: Error during \
             planning: {payload}. No function matches the given name and argument types \
             'bin(Boolean)'. You might need to add explicit type casts."
        );
        let error = engine_err(DataFusionError::Plan(display));
        assert_eq!(error.exception_class(), repark_common::ErrorClass::Analysis);
        assert!(matches!(error, Error::Analysis(text) if text == payload));
    }

    #[test]
    fn grouping_rule_wrap_peels_to_the_bare_refusal() {
        let payload = "[GROUPING_ID_COLUMN_MISMATCH] Columns of grouping_id (k,g) does not \
             match grouping columns (g,k). SQLSTATE: 42803";
        let wrapped = DataFusionError::Context(
            "resolve_grouping_id".to_string(),
            Box::new(DataFusionError::Plan(payload.to_string())),
        );
        let error = engine_err(wrapped);
        assert!(matches!(error, Error::Analysis(text) if text == payload));
    }

    #[test]
    fn coercion_wrap_without_payload_keeps_the_full_display() {
        let display = "Execution error: Function 'last_day' user-defined coercion failed with: \
         Error during planning: unsupported type. No function matches.";
        let error = engine_err(DataFusionError::Plan(display.to_string()));
        assert!(matches!(error, Error::Analysis(text) if text.contains("No function matches")));
    }

    #[test]
    fn grouping_unsupported_peels_without_the_rule_wrap() {
        let payload = "[UNSUPPORTED_GROUPING_EXPRESSION] grouping()/grouping_id() can only be \
             used with GroupingSets/Cube/Rollup. SQLSTATE: 42K0E";
        let error = engine_err(DataFusionError::Plan(payload.to_string()));
        assert!(matches!(error, Error::Analysis(text) if text == payload));
    }

    #[test]
    fn struct_position_rule_wrap_peels_to_the_bare_refusal() {
        let payload = "[DATATYPE_MISMATCH.INVALID_ORDERING_TYPE] Cannot resolve \"(c = m)\" due \
             to data type mismatch: The `=` does not support ordering on type \"MAP<STRING, INT>\". \
             SQLSTATE: 42K09";
        let wrapped = DataFusionError::Context(
            "struct_operands_by_position".to_string(),
            Box::new(DataFusionError::Plan(payload.to_string())),
        );
        let error = engine_err(wrapped);
        assert!(matches!(error, Error::Analysis(text) if text == payload));
        let unclassed = DataFusionError::Context(
            "struct_operands_by_position".to_string(),
            Box::new(DataFusionError::Plan("no class here".to_string())),
        );
        let error = engine_err(unclassed);
        assert!(matches!(error, Error::Analysis(text) if text.contains("no class here")));
    }

    #[test]
    fn struct_planner_refusal_and_rule_wrapped_schema_error_drop_their_wraps() {
        let payload = "[DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES] Cannot resolve \"(p = d)\" due to \
             data type mismatch: the left and right operands of the binary operator have \
             incompatible types (\"STRUCT<a: INT, b: INT>\" and \"STRUCT<a: BOOLEAN, a: BOOLEAN>\"). \
             SQLSTATE: 42K09";
        let planned = engine_err(DataFusionError::Plan(payload.to_string()));
        assert!(matches!(planned, Error::Analysis(text) if text == payload));
        let other = engine_err(DataFusionError::Plan(
            "[OTHER_CLASS] x SQLSTATE: 42K09".to_string(),
        ));
        assert!(
            matches!(other, Error::Analysis(text) if text.starts_with("Error during planning: "))
        );
        let schema = DataFusionError::Context(
            "struct_operands_by_position".to_string(),
            Box::new(DataFusionError::SchemaError(
                Box::new(datafusion::common::SchemaError::FieldNotFound {
                    field: Box::new(datafusion::common::Column::from_name("x")),
                    valid_fields: Vec::new(),
                }),
                Box::new(None),
            )),
        );
        let peeled = engine_err(schema);
        assert!(
            matches!(&peeled, Error::Analysis(text) if text.starts_with("Schema error: ")),
            "{peeled:?}"
        );
    }

    #[test]
    fn join_rule_wrap_peels_to_the_bare_refusal() {
        for payload in [
            "[INVALID_NON_DETERMINISTIC_EXPRESSIONS] The operator expects a deterministic \
             expression, but the actual expression is \"(rand(7) < 0.5)\". SQLSTATE: 42K0E",
            "[JOIN_CONDITION_IS_NOT_BOOLEAN_TYPE] The join condition \"NULL\" has the invalid \
             type \"VOID\", expected \"BOOLEAN\". SQLSTATE: 42K0E",
        ] {
            let wrapped = DataFusionError::Context(
                "join_condition_refusals".to_string(),
                Box::new(DataFusionError::Plan(payload.to_string())),
            );
            let error = engine_err(wrapped);
            assert!(matches!(error, Error::Analysis(text) if text == payload));
        }
    }

    #[test]
    fn join_head_without_the_rule_wrap_keeps_the_full_display() {
        let payload = "[JOIN_CONDITION_IS_NOT_BOOLEAN_TYPE] The join condition \"NULL\" has the \
             invalid type \"VOID\", expected \"BOOLEAN\". SQLSTATE: 42K0E";
        let error = engine_err(DataFusionError::Plan(payload.to_string()));
        let Error::Analysis(text) = error else {
            panic!("expected an Analysis error, got {error:?}");
        };
        assert_eq!(text, format!("Error during planning: {payload}"));
    }

    #[test]
    fn foreign_rule_wrap_with_a_join_head_keeps_the_full_display() {
        let payload = "[INVALID_NON_DETERMINISTIC_EXPRESSIONS] The operator expects a \
             deterministic expression, but the actual expression is \"(rand(1) >= 0)\". \
             SQLSTATE: 42K0E";
        let wrapped = DataFusionError::Context(
            "spark_expr_semantics".to_string(),
            Box::new(DataFusionError::Plan(payload.to_string())),
        );
        let error = engine_err(wrapped);
        assert!(
            matches!(error, Error::Analysis(text) if text.contains("spark_expr_semantics\ncaused by\n"))
        );
    }

    #[test]
    fn a_distinct_window_refusal_leaves_its_rule_header_behind() {
        for payload in [
            "[DISTINCT_WINDOW_FUNCTION_UNSUPPORTED] Distinct window functions are not supported: \
             \"sum(DISTINCT v) OVER (ORDER BY i ASC NULLS FIRST ROWS BETWEEN 1 PRECEDING AND \
             CURRENT ROW)\". SQLSTATE: 0A000",
            "Window aggregate function with filter predicate is not supported yet.",
        ] {
            let wrapped = DataFusionError::Context(
                "spark_distinct_window".to_string(),
                Box::new(DataFusionError::Plan(payload.to_string())),
            );
            let error = engine_err(wrapped);
            assert!(
                matches!(&error, Error::Analysis(text) if text == payload),
                "{error:?}"
            );
        }
        let payload = "sum(DISTINCT ...) OVER (... ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) is \
             refused";
        let wrapped = DataFusionError::Context(
            "distinct_window_guard".to_string(),
            Box::new(DataFusionError::NotImplemented(payload.to_string())),
        );
        let error = engine_err(wrapped);
        assert!(
            matches!(&error, Error::NotImplemented(text)
                if *text == format!("This feature is not implemented: {payload}")),
            "{error:?}"
        );
    }

    #[test]
    fn foreign_bracketed_wrap_keeps_the_full_display() {
        let wrapped = DataFusionError::Context(
            "lambda_rebind".to_string(),
            Box::new(DataFusionError::Plan(
                "[INVALID_LAMBDA_FUNCTION_CALL.NUM_ARGS_MISMATCH] Invalid lambda function \
                 call. SQLSTATE: 42605"
                    .to_string(),
            )),
        );
        let error = engine_err(wrapped);
        assert!(
            matches!(error, Error::Analysis(text) if text.contains("lambda_rebind\ncaused by\n"))
        );
    }

    #[test]
    fn grouping_head_without_sqlstate_keeps_the_full_display() {
        let payload = "[GROUPING_ID_COLUMN_MISMATCH] Columns of grouping_id (k) does not match \
             grouping columns (g,k).";
        let error = engine_err(DataFusionError::Plan(payload.to_string()));
        let Error::Analysis(text) = error else {
            panic!("expected an Analysis error, got {error:?}");
        };
        assert_eq!(text, format!("Error during planning: {payload}"));
    }

    #[test]
    fn bracketed_parser_error_maps_verbatim() {
        let payload = "[PARSE_SYNTAX_ERROR] x SQLSTATE: 42601";
        let error = engine_err(DataFusionError::SQL(
            Box::new(ParserError::ParserError(payload.to_string())),
            None,
        ));
        assert!(matches!(error, Error::Parse(message) if message == payload));
    }

    #[test]
    fn unbracketed_parser_error_keeps_its_datafusion_display() {
        let error = DataFusionError::SQL(
            Box::new(ParserError::ParserError("Expected: x".to_string())),
            None,
        );
        let expected = error.to_string();
        let mapped = engine_err(error);
        assert!(matches!(mapped, Error::Parse(message) if message == expected));
    }

    #[test]
    fn bracketed_tokenizer_error_keeps_its_datafusion_display() {
        let error = DataFusionError::SQL(
            Box::new(ParserError::TokenizerError("[X] y".to_string())),
            None,
        );
        let expected = error.to_string();
        let mapped = engine_err(error);
        assert!(matches!(mapped, Error::Parse(message) if message == expected));
    }

    #[test]
    fn lowercase_bracketed_parser_error_maps_verbatim() {
        let payload = "[lowercase] x";
        let error = engine_err(DataFusionError::SQL(
            Box::new(ParserError::ParserError(payload.to_string())),
            None,
        ));
        assert!(matches!(error, Error::Parse(message) if message == payload));
    }

    #[test]
    fn parser_error_bracket_near_misses_keep_complete_messages() {
        for (payload, expected) in [
            ("[", "["),
            ("[X", "[X"),
            (" [X] y", "ParserError(\" [X] y\")"),
            ("", "ParserError(\"\")"),
        ] {
            let error = DataFusionError::SQL(
                Box::new(ParserError::ParserError(payload.to_string())),
                None,
            );
            let mapped = engine_err(error);
            match mapped {
                Error::Parse(message) if payload.starts_with('[') => assert_eq!(message, expected),
                Error::Parse(message) => assert_eq!(message, format!("SQL error: {expected}")),
                other => panic!("expected Parse error, got {other:?}"),
            }
        }
    }

    #[test]
    fn bracketed_parser_error_peels_context_and_diagnostic_wrappers() {
        let payload = "[PARSE_SYNTAX_ERROR] x SQLSTATE: 42601";
        let context = DataFusionError::Context(
            "context".to_string(),
            Box::new(DataFusionError::SQL(
                Box::new(ParserError::ParserError(payload.to_string())),
                None,
            )),
        );
        let diagnostic = DataFusionError::Diagnostic(
            Box::new(datafusion::common::Diagnostic::new_error(
                "diagnostic",
                None,
            )),
            Box::new(DataFusionError::SQL(
                Box::new(ParserError::ParserError(payload.to_string())),
                None,
            )),
        );
        assert!(matches!(engine_err(context), Error::Parse(message) if message == payload));
        assert!(matches!(engine_err(diagnostic), Error::Parse(message) if message == payload));
    }

    fn conflict() -> iceberg::Error {
        iceberg::Error::new(
            ErrorKind::CatalogCommitConflicts,
            "Cannot commit table metadata to /w/ns/t/metadata/v3.metadata.json: version file already exists",
        )
    }

    fn iceberg_text(error: iceberg::Error) -> String {
        match engine_err(DataFusionError::External(Box::new(error))) {
            Error::Iceberg(message) => message,
            other => panic!("expected an Iceberg error, got {other:?}"),
        }
    }

    #[test]
    fn insert_commit_conflict_keeps_its_kind_led_message() {
        let plain = conflict().to_string();
        let stamped =
            conflict().with_context(OPERATION_ID_PROP, "67151db5-15c0-4db3-93dd-9b5ea145d121");
        assert_ne!(stamped.to_string(), plain);
        let message = iceberg_text(stamped);
        assert_eq!(message, plain);
        assert_eq!(message.split(" => ").next(), Some("CatalogCommitConflicts"));
    }

    #[test]
    fn operation_id_leaves_the_message_and_other_context_stays() {
        let first = conflict()
            .with_context(OPERATION_ID_PROP, "op-1")
            .with_context("table", "ns.t");
        assert_eq!(
            iceberg_text(first),
            conflict().with_context("table", "ns.t").to_string()
        );
        let last = conflict()
            .with_context("table", "ns.t")
            .with_context(OPERATION_ID_PROP, "op-1");
        assert_eq!(
            iceberg_text(last),
            conflict().with_context("table", "ns.t").to_string()
        );
        let middle = conflict()
            .with_context("table", "ns.t")
            .with_context(OPERATION_ID_PROP, "op-1")
            .with_context("branch", "main");
        assert_eq!(
            iceberg_text(middle),
            conflict()
                .with_context("table", "ns.t")
                .with_context("branch", "main")
                .to_string()
        );
    }

    #[test]
    fn message_without_an_operation_id_is_the_display() {
        let other = conflict().with_context("table", "ns.t");
        let expected = other.to_string();
        assert_eq!(iceberg_text(other), expected);
        assert_eq!(iceberg_text(conflict()), conflict().to_string());
    }

    #[test]
    fn unknown_outcome_keeps_its_message_and_reports_no_operation_id() {
        let plain = iceberg::Error::new(ErrorKind::CommitStateUnknown, "commit outcome unknown");
        let expected = plain.to_string();
        let stamped = iceberg::Error::new(ErrorKind::CommitStateUnknown, "commit outcome unknown")
            .with_context(OPERATION_ID_PROP, "op-1");
        match engine_err(DataFusionError::External(Box::new(stamped))) {
            Error::CommitStateUnknown {
                message,
                operation_id,
            } => {
                assert_eq!(message, expected);
                assert_eq!(operation_id, None);
            }
            other => panic!("expected an unknown outcome, got {other:?}"),
        }
    }
}
