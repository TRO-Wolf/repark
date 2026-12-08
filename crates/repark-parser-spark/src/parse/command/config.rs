use repark_error::{Condition, Error};
use repark_plan_spec::{ConfigAction, Statement, StatementKind};

use super::statement;
use crate::keyword::Keyword;
use crate::parse::{Parser, refuse};
use crate::token::TokenKind;
use crate::value::identifier_value;

pub(crate) const SESSION_ZONE_KEY: &str = "spark.sql.session.timeZone";

pub(crate) fn java_trim(text: &str) -> &str {
    text.trim_matches(|c: char| c <= ' ')
}

fn key_character(c: char) -> bool {
    c.is_ascii_alphanumeric() || matches!(c, '_' | '\\' | '.' | ':')
}

fn java_space(c: char) -> bool {
    matches!(c, ' ' | '\t' | '\n' | '\u{b}' | '\u{c}' | '\r')
}

fn config_key(text: &str) -> Option<&str> {
    let end = text.find(|c: char| !key_character(c)).unwrap_or(text.len());
    let (key, rest) = text.split_at(end);
    (!key.is_empty() && rest.chars().all(java_space)).then_some(key)
}

fn config_key_value(text: &str) -> Option<(&str, &str)> {
    let end = text.find(|c: char| !key_character(c)).unwrap_or(text.len());
    let (key, rest) = text.split_at(end);
    if key.is_empty() {
        return None;
    }
    let rest = rest.trim_start_matches(java_space);
    let value = rest.strip_prefix('=')?;
    let body_end = value.find(';').unwrap_or(value.len());
    let (body, tail) = value.split_at(body_end);
    tail.chars().all(|c| c == ';').then_some((key, body))
}

fn without_trailing_semicolons(text: &str) -> &str {
    text.trim_end_matches(';')
}

impl<'a> Parser<'a> {
    fn statement_end(&self) -> usize {
        let mut end = self.tokens.len().saturating_sub(1);
        while end > self.at && self.token_at(end - 1).kind == TokenKind::Semicolon {
            end -= 1;
        }
        end
    }

    fn consume_to(&mut self, end: usize) {
        while self.at < end {
            self.bump();
        }
    }

    fn remainder_after(&self, index: usize) -> &'a str {
        let from = self.token_at(index).byte_end;
        self.text.get(from..).unwrap_or_default()
    }

    pub(crate) fn set_statement(&mut self, start: usize) -> Result<Statement, Error> {
        if self.kind_at(1) == TokenKind::DoubleQuoted
            && !self.options().words.double_quoted_identifiers
        {
            return Err(self.syntax_error_at(self.token_at(self.at + 1)));
        }
        if self.is_at(1, Keyword::Catalog) && !self.equals_follows(2) && !self.ends_at(2) {
            return self.set_catalog(start);
        }
        if self.is_named(1, "ROLE") && !self.equals_follows(2) {
            let end = self.statement_end();
            self.consume_to(end);
            return Err(self.built_error(
                start,
                Condition::InvalidStatementOrClause,
                &[("operation", "SET ROLE".to_string())],
            ));
        }
        if self.is_at(1, Keyword::Time) && self.is_at(2, Keyword::Zone) && !self.equals_follows(3) {
            return self.set_time_zone(start);
        }
        if (self.is_at(1, Keyword::Variable) || self.is_at(1, Keyword::Var))
            && !self.equals_follows(2)
        {
            let saved = self.checkpoint();
            let committed = self.options().identifier_clause_only
                && self.is_at(2, Keyword::Identifier)
                && self.kind_at(3) == TokenKind::LeftParen;
            match self.set_variable(start) {
                Err(error) if error.condition() == Condition::ParseSyntaxError && !committed => {
                    self.restore(saved);
                }
                other => return other,
            }
        }
        self.set_configuration(start)
    }

    fn equals_follows(&self, ahead: usize) -> bool {
        self.kind_at(ahead) == TokenKind::Equal
    }

    fn set_configuration(&mut self, start: usize) -> Result<Statement, Error> {
        let set = self.at;
        self.bump();
        let end = self.statement_end();
        let last = end.saturating_sub(1);
        let quoted_value = end > set + 2
            && self.token_at(last).kind == TokenKind::BackQuoted
            && self.token_at(last - 1).kind == TokenKind::Equal;
        let quoted_key = self.kind() == TokenKind::BackQuoted
            || (self.kind() == TokenKind::DoubleQuoted
                && self.options().words.double_quoted_identifiers);
        if quoted_key && quoted_value && end == set + 4 {
            let key = identifier_value(self.text_of(self.token()));
            let value = identifier_value(self.text_of(self.token_at(last)));
            self.consume_to(end);
            return Ok(self.config(start, ConfigAction::Assign { key, value }));
        }
        if quoted_key && (end == set + 2 || self.token_at(set + 2).kind == TokenKind::Equal) {
            let key = identifier_value(self.text_of(self.token()));
            if end == set + 2 {
                self.consume_to(end);
                return Ok(self.config(start, ConfigAction::Get { key }));
            }
            let rest = java_trim(self.remainder_after(set + 2));
            self.consume_to(end);
            let body_end = rest.find(';').unwrap_or(rest.len());
            let (body, tail) = rest.split_at(body_end);
            if !tail.chars().all(|c| c == ';') {
                return Err(self.built_error(
                    start,
                    Condition::InvalidPropertyValue,
                    &[
                        ("value", format!("\"{rest}\"")),
                        ("key", format!("\"{key}\"")),
                    ],
                ));
            }
            return Ok(self.config(
                start,
                ConfigAction::Assign {
                    key,
                    value: body.to_string(),
                },
            ));
        }
        if quoted_value {
            let equals = self.token_at(last - 1);
            let between = self
                .text
                .get(self.token_at(set).byte_end..equals.byte_start)
                .unwrap_or_default();
            let candidate = java_trim(between);
            let value = identifier_value(self.text_of(self.token_at(last)));
            self.consume_to(end);
            let Some(key) = config_key(candidate) else {
                return Err(self.built_error(
                    start,
                    Condition::InvalidPropertyKey,
                    &[
                        ("key", format!("\"{candidate}\"")),
                        ("value", format!("\"{value}\"")),
                    ],
                ));
            };
            return Ok(self.config(
                start,
                ConfigAction::Assign {
                    key: key.to_string(),
                    value,
                },
            ));
        }
        let rest = without_trailing_semicolons(java_trim(self.remainder_after(set)));
        self.consume_to(end);
        if let Some((key, value)) = config_key_value(rest) {
            return Ok(self.config(
                start,
                ConfigAction::Assign {
                    key: key.to_string(),
                    value: java_trim(value).to_string(),
                },
            ));
        }
        if let Some(key) = config_key(rest) {
            return Ok(self.config(
                start,
                ConfigAction::Get {
                    key: key.to_string(),
                },
            ));
        }
        if java_trim(rest) == "-v" {
            return Ok(self.config(start, ConfigAction::List { verbose: true }));
        }
        if java_trim(rest).is_empty() {
            return Ok(self.config(start, ConfigAction::List { verbose: false }));
        }
        Err(self.built_error(start, Condition::InvalidSetSyntax, &[]))
    }

    fn config(&self, start: usize, action: ConfigAction) -> Statement {
        statement(self.origin_from(start), StatementKind::SetConfig { action })
    }

    pub(crate) fn reset_statement(&mut self, start: usize) -> Result<Statement, Error> {
        let word_at = self.at;
        self.bump();
        let end = self.statement_end();
        if self.kind() == TokenKind::BackQuoted && end == word_at + 2 {
            let key = identifier_value(self.text_of(self.token()));
            self.consume_to(end);
            return Ok(statement(
                self.origin_from(start),
                StatementKind::Reset { key: Some(key) },
            ));
        }
        let rest = without_trailing_semicolons(java_trim(self.remainder_after(word_at)));
        self.consume_to(end);
        if let Some(key) = config_key(rest) {
            return Ok(statement(
                self.origin_from(start),
                StatementKind::Reset {
                    key: Some(key.to_string()),
                },
            ));
        }
        if java_trim(rest).is_empty() {
            return Ok(statement(
                self.origin_from(start),
                StatementKind::Reset { key: None },
            ));
        }
        Err(self.built_error(start, Condition::InvalidResetCommandFormat, &[]))
    }

    fn set_time_zone(&mut self, start: usize) -> Result<Statement, Error> {
        self.bump();
        self.bump();
        self.bump();
        let end = self.statement_end();
        if self.is(Keyword::Local) && end == self.at + 1 {
            self.bump();
            return Err(refuse::outside(self, start));
        }
        if self.is_string_at(0) {
            let saved = self.at;
            let value = self.unescaped_string()?;
            if self.at == end {
                return Ok(self.config(
                    start,
                    ConfigAction::Assign {
                        key: SESSION_ZONE_KEY.to_string(),
                        value,
                    },
                ));
            }
            self.at = saved;
        }
        if self.is(Keyword::Interval) {
            let saved = self.at;
            let interval_start = self.at;
            if let Ok(value) = self.expression()
                && self.at == end
            {
                return self.zone_offset(start, interval_start, &value);
            }
            self.at = saved;
        }
        self.consume_to(end);
        Err(self.built_error(start, Condition::LegacyErrorTemp0045, &[]))
    }

    fn zone_offset(
        &mut self,
        start: usize,
        interval_start: usize,
        value: &repark_plan_spec::Expr,
    ) -> Result<Statement, Error> {
        use repark_plan_spec::ExprKind;
        use repark_types::Scalar;
        let micros = if let ExprKind::Literal { value } = &value.kind {
            if let Scalar::DayTimeInterval(interval) = value {
                let day = 86_400_000_000_i64;
                let days_written = (interval_start..self.at).any(|index| {
                    matches!(
                        self.token_at(index).kind,
                        TokenKind::Keyword(Keyword::Day | Keyword::Days)
                    )
                });
                if days_written {
                    let days = i32::try_from(interval.micros() / day).unwrap_or(i32::MAX);
                    Some((0, days, interval.micros() % day))
                } else {
                    Some((0, 0, interval.micros()))
                }
            } else if let Scalar::YearMonthInterval(interval) = value {
                Some((interval.months(), 0, 0))
            } else if let Scalar::CalendarInterval(interval) = value {
                Some((interval.months, interval.days, interval.micros))
            } else {
                None
            }
        } else {
            None
        };
        let Some((months, days, micros)) = micros else {
            return Err(self.syntax_error_at(self.token_at(interval_start)));
        };
        let out_of_range = |input: String| {
            self.whole(refuse::bare(
                Condition::InvalidIntervalFormatTimezoneIntervalOutOfRange,
                &[("input", input)],
            ))
        };
        if months != 0 {
            return Err(out_of_range(months.to_string()));
        }
        if days != 0 {
            return Err(out_of_range(days.to_string()));
        }
        let hour = 3_600_000_000_i64;
        if micros.unsigned_abs() > 18 * hour.unsigned_abs() {
            return Err(out_of_range((micros.abs() / hour).to_string()));
        }
        if micros % 1_000_000 != 0 {
            return Err(out_of_range((micros / 1_000_000).to_string()));
        }
        let seconds = micros / 1_000_000;
        Ok(self.config(
            start,
            ConfigAction::Assign {
                key: SESSION_ZONE_KEY.to_string(),
                value: offset_text(seconds),
            },
        ))
    }
}

fn offset_text(seconds: i64) -> String {
    if seconds == 0 {
        return "Z".to_string();
    }
    let sign = if seconds < 0 { '-' } else { '+' };
    let total = seconds.abs();
    let (hours, minutes, rest) = (total / 3600, (total / 60) % 60, total % 60);
    if rest == 0 {
        format!("{sign}{hours:02}:{minutes:02}")
    } else {
        format!("{sign}{hours:02}:{minutes:02}:{rest:02}")
    }
}
