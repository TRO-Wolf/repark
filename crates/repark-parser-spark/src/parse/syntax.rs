use std::sync::Arc;

use repark_error::{Condition, Error, Family, Position, QueryContext};

use crate::keyword::Keyword;
use crate::token::TokenKind;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Expected {
    pub(crate) index: usize,
    pub(crate) kind: TokenKind,
}

pub(crate) struct Attempt<T> {
    pub(crate) result: Result<T, Error>,
    pub(crate) expected: Option<Expected>,
    pub(crate) failed: usize,
    pub(crate) next: TokenKind,
    pub(crate) reached: usize,
}

pub(crate) fn with_command(error: Error, text: &str) -> Error {
    if error.context().is_none() && error.condition().family() == Family::Parse {
        error.with_context(QueryContext::Command(Arc::from(text)))
    } else {
        error
    }
}

pub(crate) fn positioned(error: Error) -> Error {
    match error.context() {
        Some(QueryContext::Fragment(fragment)) => {
            let position = Position {
                text: Arc::clone(&fragment.text),
                line: fragment.span.line,
                column: fragment.span.column,
            };
            error.with_context(QueryContext::Position(position))
        }
        Some(QueryContext::Position(_) | QueryContext::Command(_)) | None => error,
    }
}

pub(crate) fn is_bare_syntax(error: &Error) -> bool {
    error.condition() == Condition::ParseSyntaxError
        && error.parameter("hint").is_some_and(str::is_empty)
}

pub(crate) fn hinted(error: &Error, hint: String) -> Error {
    let shown = error.parameter("error").unwrap_or_default().to_string();
    let context = error.context().cloned();
    let fresh = Error::new(
        Condition::ParseSyntaxError,
        [("error", shown), ("hint", hint)],
    )
    .unwrap_or_else(Error::from);
    match context {
        Some(context) => fresh.with_context(context),
        None => fresh,
    }
}

pub(crate) fn extra_input(error: &Error) -> Error {
    let shown = error.parameter("error").unwrap_or_default().to_string();
    hinted(error, format!(": extra input {shown}"))
}

pub(crate) fn recovered<T>(
    attempt: Attempt<T>,
    inserted: impl FnOnce(Expected) -> Attempt<T>,
) -> Result<T, Error> {
    let error = match attempt.result {
        Err(error) if is_bare_syntax(&error) => error,
        other => return other,
    };
    let Some(expected) = attempt.expected.filter(|seen| seen.index == attempt.failed) else {
        return Err(error);
    };
    if attempt.next == expected.kind {
        return Err(extra_input(&error));
    }
    let Some(shown) = display(expected.kind) else {
        return Err(error);
    };
    let again = inserted(expected);
    let at_end = attempt.next == TokenKind::End && error.parameter("error") == Some("end of input");
    let completed = match &again.result {
        Ok(_) => true,
        Err(other) => at_end && other.condition() != Condition::ParseSyntaxError,
    };
    if completed || again.reached > expected.index + 1 {
        Err(hinted(&error, format!(": missing {shown}")))
    } else {
        Err(error)
    }
}

pub(crate) fn display(kind: TokenKind) -> Option<String> {
    let literal = match kind {
        TokenKind::Keyword(keyword) => return Some(keyword_display(keyword)),
        TokenKind::Equal => return Some("EQ".to_string()),
        TokenKind::LessEqual => return Some("LTE".to_string()),
        TokenKind::GreaterEqual => return Some("GTE".to_string()),
        TokenKind::Semicolon => ";",
        TokenKind::LeftParen => "(",
        TokenKind::RightParen => ")",
        TokenKind::Comma => ",",
        TokenKind::Dot => ".",
        TokenKind::LeftBracket => "[",
        TokenKind::RightBracket => "]",
        TokenKind::NullSafeEqual => "<=>",
        TokenKind::AngleNotEqual => "<>",
        TokenKind::BangNotEqual => "!=",
        TokenKind::Less => "<",
        TokenKind::Greater => ">",
        TokenKind::Plus => "+",
        TokenKind::Minus => "-",
        TokenKind::Asterisk => "*",
        TokenKind::Slash => "/",
        TokenKind::Percent => "%",
        TokenKind::Tilde => "~",
        TokenKind::Ampersand => "&",
        TokenKind::Pipe => "|",
        TokenKind::Concat => "||",
        TokenKind::PipeOperator => "|>",
        TokenKind::Caret => "^",
        TokenKind::Colon => ":",
        TokenKind::DoubleColon => "::",
        TokenKind::Arrow => "->",
        TokenKind::FatArrow => "=>",
        TokenKind::HintStart => "/*+",
        TokenKind::HintEnd => "*/",
        TokenKind::Question => "?",
        TokenKind::Bang
        | TokenKind::ShiftLeft
        | TokenKind::ShiftRight
        | TokenKind::ShiftRightUnsigned
        | TokenKind::String
        | TokenKind::DoubleQuoted
        | TokenKind::BigintNumber
        | TokenKind::SmallintNumber
        | TokenKind::TinyintNumber
        | TokenKind::Integer
        | TokenKind::Exponent
        | TokenKind::Decimal
        | TokenKind::FloatNumber
        | TokenKind::DoubleNumber
        | TokenKind::BigDecimalNumber
        | TokenKind::Identifier
        | TokenKind::BackQuoted
        | TokenKind::LineComment
        | TokenKind::BlockComment
        | TokenKind::Whitespace
        | TokenKind::Unrecognized
        | TokenKind::End => return None,
    };
    Some(format!("'{literal}'"))
}

fn keyword_display(keyword: Keyword) -> String {
    if keyword.has_alias() {
        keyword.spelling().to_string()
    } else {
        format!("'{}'", keyword.spelling())
    }
}

#[cfg(test)]
mod tests;
