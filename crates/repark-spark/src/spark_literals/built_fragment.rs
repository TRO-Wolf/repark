use std::borrow::Cow;

use datafusion::error::{DataFusionError, Result};
use datafusion::sql::sqlparser::dialect::GenericDialect;
use datafusion::sql::sqlparser::parser::ParserError;
use datafusion::sql::sqlparser::tokenizer::{Token, Tokenizer};

use super::{
    LiteralRegion, SparkLexDialect, apply_regions, canonical_rewrite, literal_token_value,
    sql_may_have_drop_temporary, sql_may_have_fromless_delete, sql_may_have_insert_partition,
    sql_may_have_numeric_suffix, sql_may_have_wildcard_exclude, sql_may_have_zero_x_hex,
    translate_parser_error,
};

#[allow(clippy::missing_errors_doc)]
pub fn canonicalize_fragment_for_default_parse(
    sql: &str,
    keep_verbatim: bool,
) -> Result<Cow<'_, str>> {
    if !keep_verbatim {
        return Ok(Cow::Borrowed(sql));
    }
    if !sql.as_bytes().contains(&b'\'') && !sql.as_bytes().contains(&b'"') {
        return Ok(Cow::Borrowed(sql));
    }
    let tokens = Tokenizer::new(&SparkLexDialect(GenericDialect {}), sql)
        .with_unescape(false)
        .tokenize_with_location()
        .map_err(|error| DataFusionError::SQL(Box::new(ParserError::from(error)), None))?;
    let mut regions = Vec::new();
    let mut index = 0;
    while index < tokens.len() {
        let Some(first_value) = literal_token_value(&tokens[index].token, true) else {
            index += 1;
            continue;
        };
        let start = tokens[index].span.start;
        let mut end = tokens[index].span.end;
        let mut merged = first_value;
        let mut cursor = index + 1;
        loop {
            let mut lookahead = cursor;
            while lookahead < tokens.len()
                && matches!(tokens[lookahead].token, Token::Whitespace(_))
            {
                lookahead += 1;
            }
            let Some(next_value) = tokens
                .get(lookahead)
                .and_then(|with_span| literal_token_value(&with_span.token, true))
            else {
                break;
            };
            merged.push_str(&next_value);
            end = tokens[lookahead].span.end;
            cursor = lookahead + 1;
        }
        regions.push(LiteralRegion {
            start,
            end,
            replacement: requote_default(&merged),
        });
        index = cursor;
    }
    if regions.is_empty() {
        return Ok(Cow::Borrowed(sql));
    }
    Ok(Cow::Owned(apply_regions(sql, &regions, false).sql))
}

fn requote_default(value: &str) -> String {
    format!("'{}'", value.replace('\\', "\\\\").replace('\'', "''"))
}

#[allow(clippy::missing_errors_doc)]
pub fn canonicalize_session(sql: &str, keep_verbatim: bool, built: bool) -> Result<Cow<'_, str>> {
    if !sql.as_bytes().contains(&b'\'')
        && !sql.as_bytes().contains(&b'"')
        && !sql.as_bytes().contains(&b'\\')
        && !sql_may_have_numeric_suffix(sql)
        && !sql_may_have_zero_x_hex(sql)
        && !sql_may_have_drop_temporary(sql)
        && !sql_may_have_fromless_delete(sql)
        && !sql_may_have_wildcard_exclude(sql)
        && !sql_may_have_insert_partition(sql)
        && !crate::spark_rewrites::create_options::sql_may_have_create_options(sql)
        && !crate::spark_rewrites::extract_field::sql_may_have_extract(sql)
    {
        return Ok(Cow::Borrowed(sql));
    }
    match canonical_rewrite(sql, keep_verbatim, built)? {
        Some(rewrite) => Ok(Cow::Owned(rewrite.sql)),
        None => Ok(Cow::Borrowed(sql)),
    }
}

#[must_use]
pub fn translate_downstream_error_session(
    original: &str,
    canonical: &str,
    error: DataFusionError,
    keep_verbatim: bool,
    built: bool,
) -> DataFusionError {
    let Ok(Some(planned)) = canonical_rewrite(original, keep_verbatim, built) else {
        return error;
    };
    if planned.sql != canonical {
        return error;
    }
    let rewrite = apply_regions(original, &planned.regions, true);
    if rewrite.sql != canonical {
        return error;
    }
    translate_parser_error(error, &rewrite)
}

#[must_use]
pub fn built_from_options(options: &datafusion::common::config::ConfigOptions) -> bool {
    repark_functions::timestamp_type::spark_timestamp_type_from_options(options).is_ntz()
}

#[must_use]
pub fn built_session(ctx: &datafusion::prelude::SessionContext) -> bool {
    built_from_options(ctx.state_ref().read().config_options())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn default_value(fragment_out: &str) -> String {
        let canonical =
            super::super::canonicalize_verbatim(fragment_out, false).expect("reparse parses");
        let tokens = Tokenizer::new(&GenericDialect {}, canonical.as_ref())
            .tokenize_with_location()
            .expect("canonical tokenizes");
        tokens
            .iter()
            .find_map(|with_span| match &with_span.token {
                Token::SingleQuotedString(raw) => Some(raw.clone()),
                _ => None,
            })
            .expect("one literal")
    }

    #[test]
    fn verbatim_fragments_come_back_default_stable() {
        for (fragment, holddown) in [
            ("'it''s'", "'it''''s'"),
            ("'a\\b'", "'a\\\\b'"),
            ("'k\\\\''m'", "'k\\\\\\\\''''m'"),
            ("\"q\"\"q\"", "'q\"\"q'"),
            ("'plain'", "'plain'"),
        ] {
            let rendered =
                canonicalize_fragment_for_default_parse(fragment, true).expect("fragment renders");
            assert_eq!(rendered.as_ref(), holddown, "{fragment}");
        }
    }

    #[test]
    fn verbatim_values_survive_a_forced_default_reparse() {
        for (fragment, value) in [
            ("'it''s'", "it''s"),
            ("'a\\b'", "a\\b"),
            ("'k\\\\''m'", "k\\\\''m"),
            ("\"q\"\"q\"", "q\"\"q"),
            ("'plain'", "plain"),
        ] {
            let rendered =
                canonicalize_fragment_for_default_parse(fragment, true).expect("fragment renders");
            assert_eq!(default_value(rendered.as_ref()), value, "{fragment}");
        }
    }

    #[test]
    fn default_fragments_come_back_borrowed() {
        for fragment in ["'it''s'", "'a\\\\b'", "s = 'x' AND t = 1", "id = 1"] {
            assert!(
                matches!(
                    canonicalize_fragment_for_default_parse(fragment, false).expect("renders"),
                    Cow::Borrowed(_)
                ),
                "{fragment}"
            );
        }
    }

    #[test]
    fn adjacent_literals_merge_before_requote() {
        let rendered = canonicalize_fragment_for_default_parse("'a' 'b'", true).expect("renders");
        assert_eq!(rendered.as_ref(), "'ab'");
        let rendered =
            canonicalize_fragment_for_default_parse("'a\\\\' 'b'", true).expect("renders");
        assert_eq!(rendered.as_ref(), "'a\\\\\\\\b'");
        assert_eq!(default_value(rendered.as_ref()), "a\\\\b");
    }
}
