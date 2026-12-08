use std::sync::Arc;

use repark_error::{Condition, Error, Fragment, QueryContext, Span};

use crate::parse::Parser;
use crate::parse::name::quoted;
use crate::token::Token;

pub const QUERY_HOOK: &str = "repark_parser_spark::parse::query_hook";

pub(crate) fn bare(condition: Condition, given: &[(&str, String)]) -> Error {
    let names = condition.parameters();
    let values = names.iter().map(|name| {
        let value = given
            .iter()
            .find(|(key, _)| key == name)
            .map(|(_, value)| value.clone())
            .unwrap_or_default();
        (*name, value)
    });
    Error::new(condition, values).unwrap_or_else(Error::from)
}

impl Parser<'_> {
    pub(crate) fn fragment(&self, span: Span) -> QueryContext {
        QueryContext::Fragment(Fragment {
            object: None,
            text: Arc::from(self.text),
            span,
        })
    }

    pub(crate) fn built_error(
        &self,
        start: usize,
        condition: Condition,
        given: &[(&str, String)],
    ) -> Error {
        bare(condition, given).with_context(self.fragment(self.span_from(start)))
    }
}

pub(crate) fn sql_string(value: &str) -> String {
    format!("'{}'", value.replace('\\', "\\\\").replace('\'', "\\'"))
}

pub(crate) fn query_hook(parser: &Parser<'_>, first: usize, last: usize) -> Error {
    let from = parser.token_at(first).span.start;
    let to = parser.token_at(last).span.stop;
    Error::internal(format!(
        "the query at characters {from} to {to} inside an expression waits for the query hook {QUERY_HOOK} (engine unit P3)"
    ))
}

pub(crate) fn too_deep() -> Error {
    bare(Condition::FailedToParseTooComplex, &[])
}

pub(crate) fn bang(parser: &Parser<'_>, token: Token) -> Error {
    let span = token.span;
    bare(
        Condition::SyntaxDiscontinuedBangEqualsNot,
        &[("clause", "!".to_string())],
    )
    .with_context(parser.fragment(span))
}

pub(crate) fn escape(parser: &Parser<'_>, from: usize, text: &str) -> Error {
    parser.built_error(
        from,
        Condition::InvalidEsc,
        &[("invalidEscape", sql_string(text))],
    )
}

pub(crate) fn empty_like(parser: &Parser<'_>, from: usize) -> Error {
    parser.built_error(
        from,
        Condition::LegacyExpectedSomething,
        &[("msg", "Expected something between '(' and ')'.".to_string())],
    )
}

pub(crate) fn trim_collation() -> Error {
    bare(Condition::UnsupportedFeatureTrimCollation, &[])
}

pub(crate) fn datetime_unit(parser: &Parser<'_>, start: usize, name: &str, shown: &str) -> Error {
    parser.built_error(
        start,
        Condition::InvalidParameterValueDatetimeUnit,
        &[
            ("functionName", quoted(&[name.to_string()])),
            ("parameter", "`unit`".to_string()),
            ("invalidValue", shown.to_string()),
        ],
    )
}

pub(crate) fn named_arguments(function: &str, name: &str) -> Error {
    bare(
        Condition::NamedParameterSupportDisabled,
        &[
            ("functionName", quoted(&[function.to_string()])),
            ("argument", quoted(&[name.to_string()])),
        ],
    )
}

pub(crate) fn json_path_alias(
    parser: &Parser<'_>,
    start: usize,
    path: &str,
) -> Result<Option<String>, Error> {
    let mut last = None;
    let mut rest = path.strip_prefix('$').unwrap_or(path);
    while !rest.is_empty() {
        if let Some(after) = rest.strip_prefix('.') {
            let end = after.find(['.', '[']).unwrap_or(after.len());
            let name = after.get(..end).unwrap_or_default();
            if name.is_empty() {
                return Err(parser.built_error(start, Condition::ParseSyntaxError, &[]));
            }
            last = Some(name.trim_matches('`').to_string());
            rest = after.get(end..).unwrap_or_default();
        } else if let Some(after) = rest.strip_prefix('[') {
            let end = after
                .find(']')
                .ok_or_else(|| parser.built_error(start, Condition::ParseSyntaxError, &[]))?;
            let inner = after.get(..end).unwrap_or_default();
            if let Some(quoted) = inner.strip_prefix('\'').and_then(|q| q.strip_suffix('\'')) {
                last = Some(quoted.to_string());
            } else if inner == "*" || inner.bytes().all(|b| b.is_ascii_digit()) {
            } else {
                return Err(parser.built_error(start, Condition::ParseSyntaxError, &[]));
            }
            rest = after.get(end + 1..).unwrap_or_default();
        } else {
            return Err(parser.built_error(start, Condition::ParseSyntaxError, &[]));
        }
    }
    Ok(last)
}

pub(crate) fn unsupported_typed_literal(parser: &Parser<'_>, start: usize, shown: &str) -> Error {
    let supported = [
        "DATE",
        "TIMESTAMP_NTZ",
        "TIMESTAMP_LTZ",
        "TIMESTAMP",
        "INTERVAL",
        "X",
        "TIME",
    ]
    .iter()
    .map(|name| format!("\"{name}\""))
    .collect::<Vec<_>>()
    .join(", ");
    parser.built_error(
        start,
        Condition::UnsupportedTypedLiteral,
        &[
            ("unsupportedType", format!("\"{}\"", shown.to_uppercase())),
            ("supportedTypes", supported),
        ],
    )
}

pub(crate) fn typed_literal(parser: &Parser<'_>, start: usize, shown: &str, value: &str) -> Error {
    parser.built_error(
        start,
        Condition::InvalidTypedLiteral,
        &[
            ("valueType", format!("\"{}\"", shown.to_uppercase())),
            ("value", sql_string(value)),
        ],
    )
}

pub(crate) fn number_format(text: &str) -> Error {
    Error::internal(format!(
        "a number token the lexer accepted does not read as a number: {text}"
    ))
}

pub(crate) fn numeric_range(
    parser: &Parser<'_>,
    start: usize,
    text: &str,
    low: &str,
    high: &str,
    name: &str,
) -> Error {
    parser.built_error(
        start,
        Condition::InvalidNumericLiteralRange,
        &[
            ("rawStrippedQualifier", text.to_string()),
            ("minValue", low.to_string()),
            ("maxValue", high.to_string()),
            ("typeName", name.to_string()),
        ],
    )
}

pub(crate) fn clock() -> Error {
    Error::internal(
        "a datetime literal that reads the clock needs the statement's start time, which the parser does not take",
    )
}

pub(crate) fn zone_rules() -> Error {
    Error::internal(
        "a timestamp literal in a region time zone needs zone rules, which the parser does not hold",
    )
}

pub(crate) fn types(error: &Error) -> Error {
    if error.condition().is_repark() {
        return Error::internal(error.message());
    }
    error.clone()
}
