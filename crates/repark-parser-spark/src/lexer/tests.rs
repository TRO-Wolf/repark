use super::{Lexed, tokenize};
use crate::keyword::Keyword;
use crate::token::{Channel, TokenKind};
use repark_error::Condition;

fn visible(text: &str) -> Vec<TokenKind> {
    tokenize(text).visible().map(|token| token.kind).collect()
}

fn texts(lexed: &Lexed, text: &str) -> Vec<String> {
    lexed
        .tokens()
        .iter()
        .map(|token| token.text(text).to_string())
        .collect()
}

#[test]
fn null_safe_equal_is_one_token() {
    assert_eq!(
        visible("a<=>b"),
        [
            TokenKind::Identifier,
            TokenKind::NullSafeEqual,
            TokenKind::Identifier,
            TokenKind::End
        ]
    );
    assert_eq!(
        visible("<= <> >= !> !< != == = !"),
        [
            TokenKind::LessEqual,
            TokenKind::AngleNotEqual,
            TokenKind::GreaterEqual,
            TokenKind::LessEqual,
            TokenKind::GreaterEqual,
            TokenKind::BangNotEqual,
            TokenKind::Equal,
            TokenKind::Equal,
            TokenKind::Bang,
            TokenKind::End
        ]
    );
}

#[test]
fn nested_comment_closes_at_its_own_end() {
    let text = "/* a /* b */ c */ d */";
    let lexed = tokenize(text);
    assert_eq!(
        texts(&lexed, text),
        ["/* a /* b */ c */", " ", "d", " ", "*/", ""]
    );
    assert_eq!(lexed.unclosed_comment(), None);
    assert_eq!(
        visible("/* /*+ x */ y"),
        [TokenKind::Identifier, TokenKind::End]
    );
}

#[test]
fn an_unclosed_comment_runs_to_the_end_and_reports_spark_s_error() {
    let text = "SELECT 1 /* a /* b */";
    let lexed = tokenize(text);
    let comment = lexed.tokens().iter().rev().nth(1).map(|token| token.kind);
    assert_eq!(comment, Some(TokenKind::BlockComment));
    let span = lexed
        .unclosed_comment_span()
        .map(|span| (span.start, span.stop));
    assert_eq!(span, Some((9, 20)));
    let error = lexed.unclosed_comment().map(repark_error::Error::condition);
    assert_eq!(error, Some(Condition::UnclosedBracketedComment));
    assert!(tokenize("/*/**/").unclosed_comment().is_some());
    assert!(tokenize("/**/").unclosed_comment().is_none());
    assert_eq!(
        visible("/*+ y */"),
        [
            TokenKind::HintStart,
            TokenKind::Identifier,
            TokenKind::HintEnd,
            TokenKind::End
        ]
    );
}

#[test]
fn offsets_count_code_points_not_bytes() {
    let text = "SELECT '\u{1f600}\u{e9}',\n  y";
    let lexed = tokenize(text);
    let last = lexed
        .tokens()
        .iter()
        .find(|token| token.kind == TokenKind::Identifier);
    let span = last.map(|token| {
        (
            token.span.start,
            token.span.stop,
            token.span.line,
            token.span.column,
        )
    });
    assert_eq!(span, Some((15, 15, 2, 2)));
    let bytes = last.map(|token| (token.byte_start, token.byte_end));
    assert_eq!(bytes, Some((19, 20)));
    let end = lexed
        .tokens()
        .last()
        .map(|token| (token.span.start, token.span.column));
    assert_eq!(end, Some((16, 3)));
}

#[test]
fn shift_right_depends_on_the_type_nesting() {
    assert_eq!(visible("a >> b >>> c")[1], TokenKind::ShiftRight);
    assert_eq!(visible("a >>> c")[1], TokenKind::ShiftRightUnsigned);
    let typed = visible("ARRAY<ARRAY<INT>> >> 1");
    assert_eq!(
        typed[5..],
        [
            TokenKind::Greater,
            TokenKind::Greater,
            TokenKind::ShiftRight,
            TokenKind::Integer,
            TokenKind::End
        ]
    );
    assert_eq!(
        visible("array(1), 8 >> 1")[6..8],
        [TokenKind::Greater, TokenKind::Greater]
    );
}

#[test]
fn numbers_take_spark_s_shapes() {
    let kinds = |text: &str| visible(text).into_iter().next();
    for (text, kind) in [
        ("1", TokenKind::Integer),
        ("1L", TokenKind::BigintNumber),
        ("1s", TokenKind::SmallintNumber),
        ("1Y", TokenKind::TinyintNumber),
        ("1.", TokenKind::Decimal),
        (".1", TokenKind::Decimal),
        ("1e3", TokenKind::Exponent),
        ("1.5E-3", TokenKind::Exponent),
        ("1.0BD", TokenKind::BigDecimalNumber),
        ("1F", TokenKind::FloatNumber),
        ("1D", TokenKind::DoubleNumber),
        ("1abc", TokenKind::Identifier),
        ("1.5x", TokenKind::Integer),
        ("1.5\u{e9}", TokenKind::Decimal),
        ("1.5\u{131}", TokenKind::Integer),
        ("1\u{17f}", TokenKind::SmallintNumber),
    ] {
        assert_eq!(kinds(text), Some(kind), "{text}");
    }
    assert_eq!(
        visible("t1.a"),
        [
            TokenKind::Identifier,
            TokenKind::Dot,
            TokenKind::Identifier,
            TokenKind::End
        ]
    );
}

#[test]
fn quotes_take_the_longest_closed_literal() {
    let lexed = tokenize("'ab''cd");
    assert_eq!(texts(&lexed, "'ab''cd"), ["'ab'", "'", "cd", ""]);
    assert_eq!(visible("r'x' rr'x'")[0], TokenKind::String);
    assert_eq!(visible("`a``b`"), [TokenKind::BackQuoted, TokenKind::End]);
    assert_eq!(
        visible("\"x\"\"y\""),
        [TokenKind::DoubleQuoted, TokenKind::End]
    );
    assert_eq!(
        visible("'\\"),
        [
            TokenKind::Unrecognized,
            TokenKind::Unrecognized,
            TokenKind::End
        ]
    );
}

#[test]
fn words_are_keywords_identifiers_or_uris() {
    assert_eq!(
        visible("\u{17f}elect x file://a/b-c.d s3://b"),
        [
            TokenKind::Keyword(Keyword::Select),
            TokenKind::Keyword(Keyword::X),
            TokenKind::Identifier,
            TokenKind::Identifier,
            TokenKind::Colon,
            TokenKind::Slash,
            TokenKind::Slash,
            TokenKind::Identifier,
            TokenKind::End
        ]
    );
    assert_eq!(visible("a$b")[1], TokenKind::Unrecognized);
    assert_eq!(visible("\u{345}a"), [TokenKind::Identifier, TokenKind::End]);
}

#[test]
fn comments_and_space_are_hidden_tokens() {
    let text = "-- a \\\n b\r\nx\u{3000}\u{2029}";
    let lexed = tokenize(text);
    let hidden: Vec<String> = lexed
        .tokens()
        .iter()
        .filter(|token| token.channel() == Channel::Hidden)
        .map(|token| token.text(text).to_string())
        .collect();
    assert_eq!(hidden, ["-- a \\\n b\r\n", "\u{3000}"]);
    assert_eq!(visible(text)[1], TokenKind::Unrecognized);
}

#[test]
fn the_end_token_follows_the_last_character() {
    let lexed = tokenize("");
    assert_eq!(lexed.tokens().len(), 1);
    let end = lexed
        .tokens()
        .first()
        .map(|token| (token.kind, token.span.start, token.span.line));
    assert_eq!(end, Some((TokenKind::End, 0, 1)));
}
