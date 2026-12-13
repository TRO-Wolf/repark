use std::convert::Infallible;
use std::ops::ControlFlow;

use datafusion::sql::sqlparser::ast::{
    CastKind, DataType, Expr, Statement, Value, ValueWithSpan, VisitMut, VisitorMut,
};
use datafusion::sql::sqlparser::tokenizer::Span;
use repark_functions::timestamp_ntz_cast::{TIMESTAMP_NTZ_CAST_NAME, TRY_TIMESTAMP_NTZ_CAST_NAME};

use super::{function_call, null_expr};

pub(super) fn lower_timestamp_ntz_cast(node: &mut Expr) -> bool {
    lower_ntz_cast_call(node) || lower_ntz_typed_string(node)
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
}
