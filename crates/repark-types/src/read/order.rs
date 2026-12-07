use super::lex::Tok;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum End {
    Keyword,
    Complex,
    Plain,
}

pub(super) struct Dashed {
    pub(super) ident: String,
    pub(super) depth: usize,
    pub(super) colon: bool,
    pub(super) typed: Option<(usize, End)>,
    pub(super) later: bool,
}

const TYPE_KEYWORDS: [&str; 31] = [
    "BOOLEAN",
    "TINYINT",
    "BYTE",
    "SMALLINT",
    "SHORT",
    "INT",
    "INTEGER",
    "BIGINT",
    "LONG",
    "FLOAT",
    "REAL",
    "DOUBLE",
    "DATE",
    "TIMESTAMP",
    "TIMESTAMP_LTZ",
    "TIMESTAMP_NTZ",
    "BINARY",
    "VOID",
    "VARIANT",
    "STRING",
    "INTERVAL",
    "DECIMAL",
    "DEC",
    "NUMERIC",
    "TIME",
    "ARRAY",
    "MAP",
    "STRUCT",
    "CHAR",
    "CHARACTER",
    "VARCHAR",
];

const CLAUSE_KEYWORDS: [&str; 3] = ["COMMENT", "NOT", "NULL"];

pub(super) fn type_keyword(upper: &str) -> bool {
    TYPE_KEYWORDS.contains(&upper)
}

pub(super) fn clause_keyword(upper: &str) -> bool {
    CLAUSE_KEYWORDS.contains(&upper)
}

pub(super) fn unclosed_after(end: End, next: &Tok) -> bool {
    match end {
        End::Plain => true,
        End::Complex => !matches!(
            next,
            Tok::Text(_) | Tok::Int(_) | Tok::Number(_) | Tok::Other('?' | '~')
        ),
        End::Keyword => match next {
            Tok::Text(_)
            | Tok::Int(_)
            | Tok::Number(_)
            | Tok::LParen
            | Tok::HintEnd
            | Tok::Op("->" | "=>") => true,
            Tok::Other(c) => !"+*/%=[];^|&".contains(*c),
            Tok::Word(_)
            | Tok::Quoted(_)
            | Tok::Lt
            | Tok::Gt
            | Tok::Neq
            | Tok::Comma
            | Tok::Colon
            | Tok::DoubleColon
            | Tok::RParen
            | Tok::Dot
            | Tok::Bang
            | Tok::Minus
            | Tok::Op(_) => false,
        },
    }
}

pub(super) fn dashed_wins(dashed: &Dashed, failed_at: usize) -> bool {
    if dashed.later {
        return false;
    }
    match dashed.typed {
        None => false,
        Some((_, End::Plain)) => true,
        Some((at, End::Keyword)) if at == failed_at => false,
        Some((_, End::Keyword | End::Complex)) => !dashed.colon,
    }
}
