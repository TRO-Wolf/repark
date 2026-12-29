use datafusion::error::Result;
use datafusion::sql::sqlparser::tokenizer::{Token, TokenWithSpan};
use repark_functions::timestamp_ntz_cast::{
    TimestampLiteralText, invalid_timestamp_literal_zone, timestamp_literal_text,
};

use super::skip_whitespace;
use super::timestamp_ntz_literal::invalid_typed_literal;
use crate::spark_literals::LiteralRegion;

pub(crate) fn plan_timestamp_ltz_literal_regions(tokens: &[TokenWithSpan]) -> Vec<LiteralRegion> {
    let mut regions = Vec::new();
    for (index, with_span) in tokens.iter().enumerate() {
        let Token::Word(word) = &with_span.token else {
            continue;
        };
        if word.quote_style.is_some() || !word.value.eq_ignore_ascii_case("TIMESTAMP_LTZ") {
            continue;
        }
        let next = skip_whitespace(tokens, index + 1);
        let Some(candidate) = tokens.get(next) else {
            continue;
        };
        if let Token::SingleQuotedString(text) | Token::DoubleQuotedString(text) = &candidate.token
        {
            regions.push(LiteralRegion {
                start: with_span.span.start,
                end: candidate.span.end,
                replacement: format!("CAST('{}' AS TIMESTAMP_LTZ)", text.replace('\'', "''")),
            });
        }
    }
    regions
}

fn leads_with_call(tokens: &[TokenWithSpan]) -> bool {
    tokens
        .get(skip_whitespace(tokens, 0))
        .is_some_and(|with_span| {
            matches!(&with_span.token, Token::Word(word)
                if word.quote_style.is_none() && word.value.eq_ignore_ascii_case("CALL"))
        })
}

pub(crate) fn plan_built_timestamp_literal_regions(
    tokens: &[TokenWithSpan],
    sql: &str,
) -> Result<Vec<LiteralRegion>> {
    let mut regions = Vec::new();
    if leads_with_call(tokens) {
        return Ok(regions);
    }
    let mut previous: Option<&Token> = None;
    for (index, with_span) in tokens.iter().enumerate() {
        let token = &with_span.token;
        if matches!(token, Token::Whitespace(_)) {
            continue;
        }
        let after_member = matches!(previous, Some(Token::Period | Token::DoubleColon));
        previous = Some(token);
        let Token::Word(word) = token else {
            continue;
        };
        if word.quote_style.is_some()
            || after_member
            || !word.value.eq_ignore_ascii_case("TIMESTAMP")
        {
            continue;
        }
        let next = skip_whitespace(tokens, index + 1);
        let Some(candidate) = tokens.get(next) else {
            continue;
        };
        let (Token::SingleQuotedString(text) | Token::DoubleQuotedString(text)) = &candidate.token
        else {
            continue;
        };
        match timestamp_literal_text(text) {
            TimestampLiteralText::Kept => {}
            TimestampLiteralText::Instant => regions.push(LiteralRegion {
                start: with_span.span.start,
                end: candidate.span.end,
                replacement: format!("CAST('{}' AS TIMESTAMP_LTZ)", text.replace('\'', "''")),
            }),
            TimestampLiteralText::InvalidZone(zone) => {
                return Err(invalid_timestamp_literal_zone(zone));
            }
            TimestampLiteralText::Unreadable => {
                return Err(invalid_typed_literal(
                    sql,
                    with_span.span.start,
                    candidate.span.end,
                    "TIMESTAMP",
                    text,
                ));
            }
        }
    }
    Ok(regions)
}

#[cfg(test)]
mod tests {
    use datafusion::sql::sqlparser::dialect::GenericDialect;
    use datafusion::sql::sqlparser::tokenizer::Tokenizer;

    use super::*;

    fn replaced(sql: &str) -> Vec<String> {
        let tokens = Tokenizer::new(&GenericDialect {}, sql)
            .tokenize_with_location()
            .unwrap();
        plan_timestamp_ltz_literal_regions(&tokens)
            .into_iter()
            .map(|region| {
                format!(
                    "{}:{}-{}:{}={}",
                    region.start.line,
                    region.start.column,
                    region.end.line,
                    region.end.column,
                    region.replacement
                )
            })
            .collect()
    }

    #[test]
    fn a_typed_ltz_literal_becomes_a_cast_to_timestamp_ltz() {
        assert_eq!(
            replaced("SELECT TIMESTAMP_LTZ '2024-01-01 00:00:00'"),
            vec!["1:8-1:43=CAST('2024-01-01 00:00:00' AS TIMESTAMP_LTZ)"]
        );
        assert_eq!(
            replaced("SELECT timestamp_ltz'2024-01-01'"),
            vec!["1:8-1:33=CAST('2024-01-01' AS TIMESTAMP_LTZ)"]
        );
    }

    #[test]
    fn the_zoned_keyword_spelling_is_never_written_by_the_door() {
        for sql in [
            "SELECT TIMESTAMP_LTZ '2024-01-01 00:00:00'",
            "SELECT TIMESTAMP_LTZ \"2024-01-01\" + INTERVAL 1 HOUR",
        ] {
            for region in replaced(sql) {
                assert!(
                    !region.to_ascii_uppercase().contains("WITH TIME ZONE"),
                    "{region}"
                );
            }
        }
    }

    fn built(sql: &str) -> Result<Vec<String>> {
        let tokens = Tokenizer::new(&GenericDialect {}, sql)
            .tokenize_with_location()
            .unwrap();
        Ok(plan_built_timestamp_literal_regions(&tokens, sql)?
            .into_iter()
            .map(|region| region.replacement)
            .collect())
    }

    #[test]
    fn a_zoned_typed_literal_is_an_ltz_cast_in_a_built_session() {
        assert_eq!(
            built("SELECT id FROM t WHERE l >= TIMESTAMP '2024-11-03 06:00:00 UTC'").unwrap(),
            vec!["CAST('2024-11-03 06:00:00 UTC' AS TIMESTAMP_LTZ)"]
        );
        assert_eq!(
            built("SELECT timestamp'2024-11-03 11:00:00+05:30', TIMESTAMP '2024-11-03T06:00:00Z'")
                .unwrap(),
            vec![
                "CAST('2024-11-03 11:00:00+05:30' AS TIMESTAMP_LTZ)",
                "CAST('2024-11-03T06:00:00Z' AS TIMESTAMP_LTZ)"
            ]
        );
    }

    #[test]
    fn a_wall_a_name_a_cast_target_or_a_call_is_left_alone_in_a_built_session() {
        for sql in [
            "SELECT TIMESTAMP '2024-11-03 06:00:00'",
            "SELECT TIMESTAMP 'now', TIMESTAMP '2024'",
            "SELECT t.timestamp FROM t WHERE x = '2024-11-03 06:00:00 UTC'",
            "SELECT CAST('2024-11-03 06:00:00 UTC' AS TIMESTAMP)",
            "SELECT * FROM t TIMESTAMP AS OF '2024-11-03 06:00:00 UTC'",
            "CALL cat.system.expire_snapshots(table => 'db.t', older_than => TIMESTAMP '2024-11-03 06:00:00 UTC')",
        ] {
            assert!(built(sql).unwrap().is_empty(), "{sql}");
        }
    }

    #[test]
    fn an_invalid_zone_or_an_unreadable_text_is_refused_by_name_in_a_built_session() {
        let zone = built("SELECT TIMESTAMP '2024-11-03 06:00:00 Foo/Bar'")
            .unwrap_err()
            .to_string();
        assert!(
            zone.contains("[INVALID_TIMEZONE] The timezone: Foo/Bar is invalid."),
            "{zone}"
        );
        let failure = built("SELECT TIMESTAMP 'abc' AS v").unwrap_err();
        let datafusion::error::DataFusionError::SQL(error, _) = failure else {
            panic!("a parse error, got {failure}");
        };
        let datafusion::sql::sqlparser::parser::ParserError::ParserError(message) = *error else {
            panic!("a parser message, got {error}");
        };
        assert_eq!(
            message.lines().collect::<Vec<_>>(),
            vec![
                "[INVALID_TYPED_LITERAL] The value of the typed literal \"TIMESTAMP\" is invalid: \
                 'abc'. SQLSTATE: 42604",
                "== SQL (line 1, position 8) ==",
                "SELECT TIMESTAMP 'abc' AS v",
                "       ^^^^^^^^^^^^^^^",
            ]
        );
    }

    #[test]
    fn a_cast_target_or_a_quoted_name_is_left_alone() {
        assert!(replaced("SELECT CAST('2024-01-01' AS TIMESTAMP_LTZ)").is_empty());
        assert!(replaced("SELECT `timestamp_ltz` FROM t").is_empty());
        assert!(replaced("SELECT timestamp_ltz FROM t WHERE x = 'a'").is_empty());
    }
}
