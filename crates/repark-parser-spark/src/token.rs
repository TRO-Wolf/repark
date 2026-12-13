use repark_error::Span;

use crate::keyword::Keyword;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum TokenKind {
    Semicolon,
    LeftParen,
    RightParen,
    Comma,
    Dot,
    LeftBracket,
    RightBracket,
    Bang,
    Keyword(Keyword),
    Equal,
    NullSafeEqual,
    AngleNotEqual,
    BangNotEqual,
    Less,
    LessEqual,
    Greater,
    GreaterEqual,
    ShiftLeft,
    ShiftRight,
    ShiftRightUnsigned,
    Plus,
    Minus,
    Asterisk,
    Slash,
    Percent,
    Tilde,
    Ampersand,
    Pipe,
    Concat,
    PipeOperator,
    Caret,
    Colon,
    DoubleColon,
    Arrow,
    FatArrow,
    HintStart,
    HintEnd,
    Question,
    String,
    DoubleQuoted,
    BigintNumber,
    SmallintNumber,
    TinyintNumber,
    Integer,
    Exponent,
    Decimal,
    FloatNumber,
    DoubleNumber,
    BigDecimalNumber,
    Identifier,
    BackQuoted,
    LineComment,
    BlockComment,
    Whitespace,
    Unrecognized,
    End,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Channel {
    Default,
    Hidden,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Token {
    pub kind: TokenKind,
    pub span: Span,
    pub byte_start: usize,
    pub byte_end: usize,
}

impl TokenKind {
    #[must_use]
    pub fn channel(self) -> Channel {
        match self {
            TokenKind::LineComment | TokenKind::BlockComment | TokenKind::Whitespace => {
                Channel::Hidden
            }
            TokenKind::Semicolon
            | TokenKind::LeftParen
            | TokenKind::RightParen
            | TokenKind::Comma
            | TokenKind::Dot
            | TokenKind::LeftBracket
            | TokenKind::RightBracket
            | TokenKind::Bang
            | TokenKind::Keyword(_)
            | TokenKind::Equal
            | TokenKind::NullSafeEqual
            | TokenKind::AngleNotEqual
            | TokenKind::BangNotEqual
            | TokenKind::Less
            | TokenKind::LessEqual
            | TokenKind::Greater
            | TokenKind::GreaterEqual
            | TokenKind::ShiftLeft
            | TokenKind::ShiftRight
            | TokenKind::ShiftRightUnsigned
            | TokenKind::Plus
            | TokenKind::Minus
            | TokenKind::Asterisk
            | TokenKind::Slash
            | TokenKind::Percent
            | TokenKind::Tilde
            | TokenKind::Ampersand
            | TokenKind::Pipe
            | TokenKind::Concat
            | TokenKind::PipeOperator
            | TokenKind::Caret
            | TokenKind::Colon
            | TokenKind::DoubleColon
            | TokenKind::Arrow
            | TokenKind::FatArrow
            | TokenKind::HintStart
            | TokenKind::HintEnd
            | TokenKind::Question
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
            | TokenKind::Unrecognized
            | TokenKind::End => Channel::Default,
        }
    }
}

impl Token {
    #[must_use]
    pub fn channel(&self) -> Channel {
        self.kind.channel()
    }

    #[must_use]
    pub fn text<'a>(&self, source: &'a str) -> &'a str {
        source
            .get(self.byte_start..self.byte_end)
            .unwrap_or_default()
    }
}

#[cfg(test)]
mod tests;
