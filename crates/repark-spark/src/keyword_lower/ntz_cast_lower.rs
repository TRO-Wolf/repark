use std::convert::Infallible;
use std::ops::ControlFlow;

use datafusion::sql::sqlparser::ast::{
    CastKind, DataType, Expr, Statement, Value, ValueWithSpan, VisitMut, VisitorMut,
};
use datafusion::sql::sqlparser::dialect::DatabricksDialect;
use datafusion::sql::sqlparser::keywords::Keyword;
use datafusion::sql::sqlparser::tokenizer::{Location, Span, Token, Tokenizer};
use repark_functions::timestamp_ntz_cast::{
    FRAGMENT_TIMESTAMP_NTZ_CAST_NAME, TIMESTAMP_NTZ_CAST_NAME, TRY_TIMESTAMP_NTZ_CAST_NAME,
    timestamp_text_is_wall,
};

use super::{function_call, null_expr};

pub(super) fn lower_timestamp_ntz_cast(node: &mut Expr) -> bool {
    lower_ntz_cast_call(node) || lower_ntz_typed_string(node)
}

struct FragmentNtzCastLower;

impl VisitorMut for FragmentNtzCastLower {
    type Break = Infallible;

    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<Self::Break> {
        if let Expr::Cast {
            kind: CastKind::Cast | CastKind::DoubleColon,
            expr: value,
            data_type: DataType::TimestampNtz(_),
            array: false,
            format: None,
        } = expr
        {
            let value = std::mem::replace(value, Box::new(null_expr()));
            *expr = function_call(FRAGMENT_TIMESTAMP_NTZ_CAST_NAME, vec![*value]);
        }
        ControlFlow::Continue(())
    }
}

pub(super) fn lower_fragment_ntz_casts<T: VisitMut>(node: &mut T) {
    let _ = node.visit(&mut FragmentNtzCastLower);
}

fn is_word(token: Option<&Token>, keyword: Keyword) -> bool {
    matches!(token, Some(Token::Word(word)) if word.keyword == keyword && word.quote_style.is_none())
}

fn byte_offset(sql: &str, at: Location) -> Option<usize> {
    let (mut line, mut column) = (1, 1);
    for (offset, character) in sql.char_indices() {
        if line == at.line && column == at.column {
            return Some(offset);
        }
        if character == '\n' {
            line += 1;
            column = 1;
        } else {
            column += 1;
        }
    }
    None
}

pub(super) fn respell_session_timestamps(sql: &str, keep_verbatim: bool) -> Option<String> {
    if keep_verbatim && sql.contains('\\') {
        return None;
    }
    let tokens = Tokenizer::new(&DatabricksDialect {}, sql)
        .tokenize_with_location()
        .ok()?;
    let tokens: Vec<_> = tokens
        .into_iter()
        .filter(|token| !matches!(token.token, Token::Whitespace(_)))
        .collect();
    let mut frames: Vec<bool> = Vec::new();
    let mut starts = Vec::new();
    for (index, token) in tokens.iter().enumerate() {
        let before = index
            .checked_sub(1)
            .and_then(|at| tokens.get(at))
            .map(|t| &t.token);
        let after = tokens.get(index + 1).map(|t| &t.token);
        match &token.token {
            Token::LParen => frames.push(is_word(before, Keyword::CAST)),
            Token::RParen => {
                frames.pop();
            }
            Token::Word(word)
                if word.keyword == Keyword::TIMESTAMP && word.quote_style.is_none() =>
            {
                let cast_target = is_word(before, Keyword::AS)
                    && matches!(after, Some(Token::RParen))
                    && frames.last() == Some(&true);
                let colon_target = matches!(before, Some(Token::DoubleColon));
                let typed_literal =
                    matches!(
                        after,
                        Some(Token::SingleQuotedString(text) | Token::DoubleQuotedString(text))
                            if timestamp_text_is_wall(text)
                    ) && !matches!(before, Some(Token::Period | Token::DoubleColon));
                if cast_target || colon_target || typed_literal {
                    starts.push(byte_offset(sql, token.span.start)?);
                }
            }
            _ => {}
        }
    }
    if starts.is_empty() {
        return None;
    }
    let mut respelled = String::with_capacity(sql.len() + 4 * starts.len());
    let mut copied = 0;
    for start in starts {
        let end = start + "TIMESTAMP".len();
        if !sql.get(start..end)?.eq_ignore_ascii_case("TIMESTAMP") {
            return None;
        }
        respelled.push_str(sql.get(copied..start)?);
        respelled.push_str("TIMESTAMP_NTZ");
        copied = end;
    }
    respelled.push_str(sql.get(copied..)?);
    Some(respelled)
}

struct NtzCastCallLower;

impl VisitorMut for NtzCastCallLower {
    type Break = Infallible;

    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<Self::Break> {
        lower_ntz_cast_call(expr);
        ControlFlow::Continue(())
    }
}

pub(crate) fn delete_with_ntz_casts_lowered(statement: &Statement) -> Option<Statement> {
    let Statement::Delete(delete) = statement else {
        return None;
    };
    let mut lowered = delete.clone();
    let _ = lowered.selection.as_mut()?.visit(&mut NtzCastCallLower);
    Some(Statement::Delete(lowered))
}

fn lower_ntz_cast_call(node: &mut Expr) -> bool {
    if let Expr::Cast {
        kind,
        expr,
        data_type,
        array: false,
        format: None,
    } = node
        && matches!(data_type, DataType::TimestampNtz(_))
    {
        let name = match kind {
            CastKind::Cast | CastKind::DoubleColon => TIMESTAMP_NTZ_CAST_NAME,
            CastKind::TryCast | CastKind::SafeCast => TRY_TIMESTAMP_NTZ_CAST_NAME,
        };
        let value = std::mem::replace(expr, Box::new(null_expr()));
        *node = function_call(name, vec![*value]);
        return true;
    }
    false
}

fn lower_ntz_typed_string(node: &mut Expr) -> bool {
    if let Expr::TypedString(typed) = node
        && matches!(typed.data_type, DataType::TimestampNtz(_))
    {
        let Some(text) = typed_string_text(&typed.value.value) else {
            return false;
        };
        *node = function_call(
            TIMESTAMP_NTZ_CAST_NAME,
            vec![Expr::Value(ValueWithSpan {
                value: Value::SingleQuotedString(text),
                span: Span::empty(),
            })],
        );
        return true;
    }
    false
}

fn typed_string_text(value: &Value) -> Option<String> {
    match value {
        Value::SingleQuotedString(text) | Value::DoubleQuotedString(text) => Some(text.clone()),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use datafusion::sql::sqlparser::ast::Statement;
    use datafusion::sql::sqlparser::dialect::DatabricksDialect;
    use datafusion::sql::sqlparser::parser::Parser;

    use crate::keyword_lower::lower_spark_keywords;

    fn lowered(sql: &str) -> Statement {
        let mut statement = Parser::parse_sql(&DatabricksDialect {}, sql)
            .unwrap()
            .remove(0);
        lower_spark_keywords(&mut statement);
        statement
    }

    #[test]
    fn ntz_casts_lower_to_the_embedded_cast_calls() {
        let text = lowered(
            "SELECT CAST('2024-01-01' AS TIMESTAMP_NTZ) AS a, '2024-01-01'::timestamp_ntz AS b, \
             TRY_CAST('x' AS TIMESTAMP_NTZ) AS c",
        )
        .to_string();
        assert!(
            text.contains("__repark_cast_timestamp_ntz__('2024-01-01')")
                && text.contains("__repark_try_cast_timestamp_ntz__('x')"),
            "{text}"
        );
        let escaped = lowered("SELECT TIMESTAMP_NTZ '2024-01-01 00:00:00' AS v").to_string();
        assert!(
            escaped.contains("__repark_cast_timestamp_ntz__('2024-01-01 00:00:00')"),
            "{escaped}"
        );
        let nested = "SELECT CAST(a AS ARRAY<TIMESTAMP_NTZ>) AS v";
        assert_eq!(lowered(nested).to_string(), nested);
    }

    fn parsed(sql: &str) -> Statement {
        Parser::parse_sql(&DatabricksDialect {}, sql)
            .unwrap()
            .remove(0)
    }

    fn delete_lowered(sql: &str) -> Option<String> {
        super::delete_with_ntz_casts_lowered(&parsed(sql)).map(|statement| statement.to_string())
    }

    #[test]
    fn a_delete_selection_lowers_every_ntz_cast_and_keeps_typed_literals() {
        let text = delete_lowered(
            "DELETE FROM ice.s.t WHERE (ntz < CAST('2024-01-15 12:00:00' AS TIMESTAMP_NTZ) \
             OR ntz = '2024-01-15 13:00:00'::TIMESTAMP_NTZ) AND ntz2 >= CAST(DATE '2024-01-15' AS \
             TIMESTAMP_NTZ) + INTERVAL 12 HOURS AND ntz <> TRY_CAST('x' AS TIMESTAMP_NTZ) AND \
             ntz <> TIMESTAMP_NTZ '2024-03-10 02:30:00' AND id IN (SELECT id FROM ice.s.u WHERE \
             ts > CAST('2024-01-01' AS TIMESTAMP_NTZ))",
        )
        .unwrap();
        for expected in [
            "ntz < __repark_cast_timestamp_ntz__('2024-01-15 12:00:00')",
            "ntz = __repark_cast_timestamp_ntz__('2024-01-15 13:00:00')",
            "ntz2 >= __repark_cast_timestamp_ntz__(DATE '2024-01-15') + INTERVAL",
            "ntz <> __repark_try_cast_timestamp_ntz__('x')",
            "ntz <> TIMESTAMP_NTZ '2024-03-10 02:30:00'",
            "ts > __repark_cast_timestamp_ntz__('2024-01-01')",
        ] {
            assert!(text.contains(expected), "{expected}: {text}");
        }
        assert!(!text.contains("AS TIMESTAMP_NTZ"), "{text}");
    }

    #[test]
    fn only_a_delete_is_lowered() {
        assert_eq!(
            delete_lowered("DELETE FROM ice.s.t WHERE ntz = TIMESTAMP_NTZ '2024-01-15 12:00:00'"),
            Some("DELETE FROM ice.s.t WHERE ntz = TIMESTAMP_NTZ '2024-01-15 12:00:00'".to_string())
        );
        assert_eq!(delete_lowered("DELETE FROM ice.s.t"), None);
        for other in [
            "UPDATE ice.s.t SET v = 1 WHERE ntz = CAST('2024-01-15 12:00:00' AS TIMESTAMP_NTZ)",
            "SELECT id FROM ice.s.t WHERE ntz = CAST('2024-01-15 12:00:00' AS TIMESTAMP_NTZ)",
        ] {
            assert_eq!(delete_lowered(other), None, "{other}");
        }
    }

    fn fragment(sql: &str) -> String {
        let mut expr = Parser::new(&DatabricksDialect {})
            .try_with_sql(sql)
            .unwrap()
            .parse_expr()
            .unwrap();
        super::lower_fragment_ntz_casts(&mut expr);
        expr.to_string()
    }

    #[test]
    fn a_fragment_lowers_its_ntz_casts_and_keeps_try_casts_and_containers() {
        for (sql, expected) in [
            (
                "CAST(ts AS TIMESTAMP_NTZ)",
                "__repark_fragment_cast_timestamp_ntz__(ts)",
            ),
            (
                "ts::timestamp_ntz",
                "__repark_fragment_cast_timestamp_ntz__(ts)",
            ),
            (
                "CASE WHEN c THEN CAST(d AS TIMESTAMP_NTZ) ELSE d END",
                "CASE WHEN c THEN __repark_fragment_cast_timestamp_ntz__(d) ELSE d END",
            ),
        ] {
            assert_eq!(fragment(sql), expected, "{sql}");
        }
        for kept in [
            "TRY_CAST(ts AS TIMESTAMP_NTZ)",
            "CAST(a AS ARRAY<TIMESTAMP_NTZ>)",
            "TIMESTAMP_NTZ '2024-03-10 12:30:00'",
            "CAST(ts AS TIMESTAMP)",
        ] {
            assert_eq!(fragment(kept), kept);
        }
    }

    #[test]
    fn the_ntz_session_respells_timestamp_casts_and_literals_only() {
        let respell = |sql: &str| super::respell_session_timestamps(sql, false);
        for (sql, expected) in [
            ("CAST(ts AS TIMESTAMP)", "CAST(ts AS TIMESTAMP_NTZ)"),
            ("cast(f(ts) as timestamp)", "cast(f(ts) as TIMESTAMP_NTZ)"),
            ("ts::timestamp + x", "ts::TIMESTAMP_NTZ + x"),
            (
                "TIMESTAMP '2024-03-10 12:30:00'",
                "TIMESTAMP_NTZ '2024-03-10 12:30:00'",
            ),
            (
                "CASE WHEN c = 'é' THEN CAST(s\nAS TIMESTAMP) ELSE TIMESTAMP \"2024-03-10\" END",
                "CASE WHEN c = 'é' THEN CAST(s\nAS TIMESTAMP_NTZ) ELSE TIMESTAMP_NTZ \"2024-03-10\" END",
            ),
        ] {
            assert_eq!(respell(sql).as_deref(), Some(expected), "{sql}");
        }
        for kept in [
            "TRY_CAST(ts AS TIMESTAMP)",
            "CAST(a AS ARRAY<TIMESTAMP>)",
            "t.timestamp",
            "`timestamp` + 1",
            "timestamp",
            "CAST(ts AS TIMESTAMP_NTZ)",
            "CAST(ts AS TIMESTAMP_LTZ)",
            "to_timestamp(s)",
            "'TIMESTAMP'",
            "TIMESTAMP '2024-03-10 12:30:00+05:00'",
            "TIMESTAMP '2024-03-10 12:30:00Z'",
            "TIMESTAMP 'not-a-timestamp'",
        ] {
            assert_eq!(respell(kept), None, "{kept}");
        }
        assert_eq!(
            super::respell_session_timestamps("CAST('a\\b' AS TIMESTAMP)", true),
            None
        );
        assert_eq!(
            super::respell_session_timestamps("CAST('a\\b' AS TIMESTAMP)", false).as_deref(),
            Some("CAST('a\\b' AS TIMESTAMP_NTZ)")
        );
    }
}
