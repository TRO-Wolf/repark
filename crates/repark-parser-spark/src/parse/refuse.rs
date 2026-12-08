use std::sync::Arc;

use repark_error::{Condition, Error, Fragment, QueryContext, Span};
use repark_plan_spec::{Expr, ExprKind, JoinKind, Name};
use repark_types::{MAX_NESTING, Scalar};

use crate::parse::Parser;
use crate::parse::name::quoted;
use crate::token::Token;

pub const OUTSIDE_GRAMMAR: &str = "repark_parser_spark::parse::outside_grammar";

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

    pub(crate) fn statement_span(&self) -> Span {
        let first = self.token_at(0);
        let mut last = self.tokens.len().saturating_sub(2);
        while last > 0 && self.token_at(last).kind == crate::token::TokenKind::Semicolon {
            last -= 1;
        }
        Span {
            start: first.span.start,
            stop: self.token_at(last).span.stop.max(first.span.start),
            line: first.span.line,
            column: first.span.column,
        }
    }

    pub(crate) fn whole(&self, error: Error) -> Error {
        error.with_context(self.fragment(self.statement_span()))
    }
}

pub(crate) fn sql_string(value: &str) -> String {
    format!("'{}'", value.replace('\\', "\\\\").replace('\'', "\\'"))
}

pub(crate) fn too_deep() -> Error {
    bare(Condition::FailedToParseTooComplex, &[])
}

pub(crate) fn type_too_deep() -> Error {
    bare(
        Condition::ReparkTypeNestingTooDeep,
        &[("limit", MAX_NESTING.to_string())],
    )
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

pub(crate) fn missing_input(parser: &Parser<'_>, start: usize, input: &str) -> Error {
    parser.built_error(
        start,
        Condition::ReparkDatetimeInputMissing,
        &[
            ("literal", parser.source_from(start).to_string()),
            ("input", input.to_string()),
        ],
    )
}

pub(crate) fn unknown_zone(parser: &Parser<'_>, start: usize, zone: &str) -> Error {
    parser.built_error(
        start,
        Condition::ReparkDatetimeZoneUnknown,
        &[
            ("literal", parser.source_from(start).to_string()),
            ("zone", zone.to_string()),
        ],
    )
}

pub(crate) fn schema_parse_error(text: &str, first: &Error) -> Error {
    bare(
        Condition::InvalidSchemaParseError,
        &[
            ("inputSchema", format!("\"{text}\"")),
            ("reason", first.message()),
        ],
    )
}

pub(crate) fn invalid_timezone(text: &str) -> Error {
    bare(
        Condition::InvalidTimezone,
        &[("timeZone", text.to_string())],
    )
}

pub(crate) fn types(error: &Error) -> Error {
    if error.condition().is_repark() {
        return Error::internal(error.message());
    }
    error.clone()
}

pub(crate) fn outside(parser: &Parser<'_>, start: usize) -> Error {
    let from = parser.token_at(start).span.start;
    let word = parser.text_of(parser.token_at(start)).to_uppercase();
    Error::internal(format!(
        "the {word} statement at character {from} uses a part of Spark's grammar the parser leaves outside ({OUTSIDE_GRAMMAR}; listed in the grammar's notes)"
    ))
}

pub(crate) fn hive_storage(parser: &Parser<'_>, start: usize) -> Error {
    let from = parser.token_at(start).span.start;
    Error::internal(format!(
        "the Hive storage clause of the directory write at character {from} (ROW FORMAT, STORED AS) has no plan-spec node (engine unit P5)"
    ))
}

pub(crate) fn transform(parser: &Parser<'_>, start: usize) -> Error {
    let from = parser.token_at(start).span.start;
    Error::internal(format!(
        "the script transform at character {from} (TRANSFORM, MAP, REDUCE) has no plan-spec node (engine unit P5)"
    ))
}

pub(crate) fn pipe_disabled(parser: &Parser<'_>, start: usize) -> Error {
    parser.built_error(
        start,
        Condition::LegacyOperationNotAllowed,
        &[("message", "Operator pipe SQL syntax using |>".to_string())],
    )
}

pub(crate) fn pipe_where_window(parser: &Parser<'_>, start: usize) -> Error {
    parser.built_error(
        start,
        Condition::NotAllowedInPipeOperatorWhereWindowClause,
        &[],
    )
}

pub(crate) fn pipe_clauses(parser: &Parser<'_>, start: usize, clauses: &str) -> Error {
    parser.built_error(
        start,
        Condition::UnsupportedFeatureClauseWithPipeOperators,
        &[("clauses", clauses.to_string())],
    )
}

pub(crate) fn pipe_multiple(parser: &Parser<'_>, start: usize, first: &str, second: &str) -> Error {
    parser.built_error(
        start,
        Condition::MultipleQueryResultClausesWithPipeOperators,
        &[
            ("clause1", first.to_string()),
            ("clause2", second.to_string()),
        ],
    )
}

pub(crate) fn pipe_aggregate_case(parser: &Parser<'_>, start: usize, case: &str) -> Error {
    parser.built_error(
        start,
        Condition::UnsupportedFeaturePipeOperatorAggregateUnsupportedCase,
        &[("case", case.to_string())],
    )
}

pub(crate) fn pipe_aggregate_empty(parser: &Parser<'_>, start: usize) -> Error {
    parser.built_error(
        start,
        Condition::LegacyOperationNotAllowed,
        &[(
            "message",
            "The AGGREGATE clause requires a list of aggregate expressions or a list of grouping expressions, or both"
                .to_string(),
        )],
    )
}

pub(crate) fn pipe_set_key(parser: &Parser<'_>, start: usize) -> Error {
    parser.built_error(
        start,
        Condition::LegacyOperationNotAllowed,
        &[(
            "message",
            "SQL pipe syntax |> SET operator with multi-part assignment key (only single-part keys are allowed)"
                .to_string(),
        )],
    )
}

pub(crate) fn streaming(parser: &Parser<'_>, start: usize) -> Error {
    let from = parser.token_at(start).span.start;
    Error::internal(format!(
        "the streaming relation at character {from} has no plan-spec node in this unit"
    ))
}

fn legacy_message(parser: &Parser<'_>, start: usize, message: &str) -> Error {
    parser.built_error(
        start,
        Condition::LegacyExpectedSomething,
        &[("msg", message.to_string())],
    )
}

pub(crate) fn max_recursion(parser: &Parser<'_>, start: usize) -> Error {
    parser.built_error(
        start,
        Condition::LegacyOperationNotAllowed,
        &[(
            "message",
            "Cannot specify MAX RECURSION LEVEL when the CTE is not marked as RECURSIVE"
                .to_string(),
        )],
    )
}

pub(crate) fn duplicate_ctes(parser: &Parser<'_>, start: usize, names: &[String]) -> Error {
    let shown = names
        .iter()
        .map(|name| quoted(std::slice::from_ref(name)))
        .collect::<Vec<_>>()
        .join(", ");
    parser.built_error(
        start,
        Condition::DuplicatedCteNames,
        &[("duplicateNames", shown)],
    )
}

pub(crate) fn combined_clauses(parser: &Parser<'_>, start: usize) -> Error {
    parser.built_error(
        start,
        Condition::UnsupportedFeatureCombinationQueryResultClauses,
        &[],
    )
}

pub(crate) fn grouping_alias(shown: &str) -> Error {
    bare(
        Condition::ParseSyntaxError,
        &[
            ("error", format!("'{shown}'")),
            ("hint", format!(": extra input '{shown}'")),
        ],
    )
}

pub(crate) fn empty_grouping_set(parser: &Parser<'_>, start: usize, element: &str) -> Error {
    parser.built_error(
        start,
        Condition::LegacyEmptyGroupingSet,
        &[("element", element.to_string())],
    )
}

pub(crate) fn repeated_window(parser: &Parser<'_>, start: usize, name: &str) -> Error {
    parser.built_error(
        start,
        Condition::InvalidSqlSyntaxRepetitiveWindowDefinition,
        &[("windowName", quoted(&[name.to_string()]))],
    )
}

pub(crate) fn window_reference(
    parser: &Parser<'_>,
    start: usize,
    name: &str,
    invalid: bool,
) -> Error {
    let condition = if invalid {
        Condition::InvalidSqlSyntaxInvalidWindowReference
    } else {
        Condition::InvalidSqlSyntaxUnresolvedWindowReference
    };
    parser.built_error(
        start,
        condition,
        &[("windowName", quoted(&[name.to_string()]))],
    )
}

pub(crate) fn lateral_relation(parser: &Parser<'_>, start: usize) -> Error {
    parser.built_error(
        start,
        Condition::InvalidSqlSyntaxLateralWithoutSubqueryOrTableValuedFunc,
        &[],
    )
}

pub(crate) fn lateral_with_pivot(parser: &Parser<'_>, start: usize, pivot: bool) -> Error {
    let condition = if pivot {
        Condition::NotAllowedInFromLateralWithPivot
    } else {
        Condition::NotAllowedInFromLateralWithUnpivot
    };
    parser.built_error(start, condition, &[])
}

pub(crate) fn pivot_with_unpivot(parser: &Parser<'_>, start: usize) -> Error {
    parser.built_error(start, Condition::NotAllowedInFromUnpivotWithPivot, &[])
}

pub(crate) fn lateral_using(parser: &Parser<'_>, start: usize) -> Error {
    parser.built_error(start, Condition::UnsupportedFeatureLateralJoinUsing, &[])
}

pub(crate) fn incompatible_join(
    parser: &Parser<'_>,
    start: usize,
    first: &str,
    second: &str,
) -> Error {
    parser.built_error(
        start,
        Condition::IncompatibleJoinTypes,
        &[
            ("joinType1", first.to_uppercase()),
            ("joinType2", second.to_uppercase()),
        ],
    )
}

pub(crate) fn lateral_join_kind(parser: &Parser<'_>, start: usize, kind: &JoinKind) -> Error {
    let shown = match kind {
        JoinKind::Inner => "INNER",
        JoinKind::Cross => "CROSS",
        JoinKind::LeftOuter => "LEFT OUTER",
        JoinKind::RightOuter => "RIGHT OUTER",
        JoinKind::FullOuter => "FULL OUTER",
        JoinKind::LeftSemi => "LEFT SEMI",
        JoinKind::LeftAnti => "LEFT ANTI",
    };
    parser.built_error(
        start,
        Condition::InvalidLateralJoinType,
        &[("joinType", shown.to_string())],
    )
}

pub(crate) fn time_travel_columns(parser: &Parser<'_>, start: usize) -> Error {
    parser.built_error(
        start,
        Condition::LegacyTimeTravelSpec,
        &[(
            "reason",
            "timestamp expression cannot refer to any columns".to_string(),
        )],
    )
}

pub(crate) fn empty_sample(parser: &Parser<'_>, start: usize) -> Error {
    parser.built_error(start, Condition::LegacySampleEmpty, &[])
}

pub(crate) fn sample_bytes(parser: &Parser<'_>, start: usize, text: &str) -> Error {
    let digits = text.trim_end_matches(['b', 'B', 'k', 'K', 'm', 'M', 'g', 'G']);
    let unit = text.len() == digits.len() + 1;
    if unit && !digits.is_empty() && digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return parser.built_error(
            start,
            Condition::LegacySampleUnsupported,
            &[("msg", "byteLengthLiteral".to_string())],
        );
    }
    parser.built_error(
        start,
        Condition::LegacySampleByteLength,
        &[("bytesStr", text.to_string())],
    )
}

pub(crate) fn sample_unsupported(parser: &Parser<'_>, start: usize, feature: &str) -> Error {
    parser.built_error(
        start,
        Condition::LegacySampleUnsupported,
        &[("msg", feature.to_string())],
    )
}

pub(crate) fn sample_fraction(parser: &Parser<'_>, start: usize, fraction: f64) -> Error {
    let shown = if fraction.is_finite() && fraction.fract() == 0.0 && fraction.abs() < 1e7 {
        format!("{fraction:.1}")
    } else {
        format!("{fraction}")
    };
    legacy_message(
        parser,
        start,
        &format!("Sampling fraction ({shown}) must be on interval [0, 1]"),
    )
}

pub(crate) fn function_table_name(parser: &Parser<'_>, start: usize, parts: &[String]) -> Error {
    parser.built_error(
        start,
        Condition::InvalidSqlSyntaxInvalidTableValuedFuncName,
        &[("funcName", quoted(parts))],
    )
}

pub(crate) fn table_argument_parentheses(parser: &Parser<'_>, start: usize, shown: &str) -> Error {
    let parts: Vec<String> = shown
        .split('.')
        .map(|part| part.trim_matches('`').to_string())
        .collect();
    parser.built_error(
        start,
        Condition::InvalidSqlSyntaxTableArgumentMissingParentheses,
        &[("argumentName", quoted(&parts))],
    )
}

pub(crate) fn table_argument_list(parser: &Parser<'_>, start: usize, clause: &str) -> Error {
    legacy_message(
        parser,
        start,
        &format!(
            "The table function call includes a table argument with an invalid partitioning/ordering specification: the {clause} clause included multiple expressions without parentheses surrounding them; please add parentheses around these expressions and then retry the query again"
        ),
    )
}

pub(crate) fn frame_bound(parser: &Parser<'_>, start: usize) -> Error {
    legacy_message(parser, start, "Frame bound value must be a literal.")
}

pub(crate) fn described(expr: &Expr) -> String {
    if let ExprKind::Call {
        name: Name::Parts(parts),
        args,
        ..
    } = &expr.kind
    {
        let inner: Vec<String> = args.iter().map(described).collect();
        return format!("{}({})", parts.join("."), inner.join(", "));
    }
    if let ExprKind::Column {
        name: Name::Parts(parts),
        ..
    } = &expr.kind
    {
        let quoted: Vec<String> = parts
            .iter()
            .map(|part| {
                let plain = !part.is_empty()
                    && part.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
                    && !part.chars().all(|c| c.is_ascii_digit());
                if plain {
                    part.clone()
                } else {
                    format!("`{}`", part.replace('`', "``"))
                }
            })
            .collect();
        return quoted.join(".");
    }
    if let ExprKind::Literal {
        value: Scalar::Integer(value),
    } = &expr.kind
    {
        return value.to_string();
    }
    String::new()
}
