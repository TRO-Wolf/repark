use repark_error::Span;

use super::{Channel, Token, TokenKind};
use crate::keyword::Keyword;

#[test]
fn comments_and_whitespace_are_hidden_and_hints_are_not() {
    for kind in [
        TokenKind::LineComment,
        TokenKind::BlockComment,
        TokenKind::Whitespace,
    ] {
        assert_eq!(kind.channel(), Channel::Hidden);
    }
    for kind in [
        TokenKind::HintStart,
        TokenKind::HintEnd,
        TokenKind::Unrecognized,
        TokenKind::End,
        TokenKind::Keyword(Keyword::Select),
    ] {
        assert_eq!(kind.channel(), Channel::Default);
    }
}

#[test]
fn a_token_reads_its_text_from_the_source_by_bytes() {
    let token = Token {
        kind: TokenKind::Identifier,
        span: Span {
            start: 1,
            stop: 2,
            line: 1,
            column: 1,
        },
        byte_start: 4,
        byte_end: 6,
    };
    assert_eq!(token.text("\u{1f600}ab c"), "ab");
    assert_eq!(token.channel(), Channel::Default);
    assert_eq!(token.text("\u{1f600}"), "");
}
