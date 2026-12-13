use std::collections::BTreeSet;
use std::fs;
use std::time::Instant;

use repark_error::Condition;
use repark_error::text::unescape;
use repark_parser_spark::{
    Channel, Keyword, LexOptions, StringLiterals, TokenKind, identifier_value, string_value,
    tokenize,
};

const FIXTURE: &str = include_str!("fixtures/tokens.txt");

struct Cell {
    id: String,
    source: String,
    statement: String,
    tokens: Vec<Vec<String>>,
    values: Vec<Vec<String>>,
    identifiers: Vec<Vec<String>>,
    unclosed: Option<Vec<String>>,
}

#[derive(Default)]
struct Tally {
    texts: usize,
    tokens: usize,
    values: usize,
    differing: Vec<String>,
}

fn read_cells(text: &str) -> Vec<Cell> {
    let mut cells = Vec::new();
    let mut current: Option<Cell> = None;
    for line in text.lines() {
        let mut fields = line.split('\t');
        let key = fields.next().unwrap_or_default();
        let values: Vec<String> = fields
            .map(|field| unescape(field).expect("a well-formed escape"))
            .collect();
        if key == "cell" {
            assert!(current.is_none(), "a cell opens inside a cell");
            current = Some(Cell {
                id: values[0].clone(),
                source: String::new(),
                statement: String::new(),
                tokens: Vec::new(),
                values: Vec::new(),
                identifiers: Vec::new(),
                unclosed: None,
            });
            continue;
        }
        if key == "end" {
            cells.push(current.take().expect("an end closes a cell"));
            continue;
        }
        let cell = current.as_mut().expect("a field sits inside a cell");
        match key {
            "source" => cell.source.clone_from(&values[0]),
            "statement" => cell.statement.clone_from(&values[0]),
            "token" => cell.tokens.push(values),
            "value" => cell.values.push(values),
            "identifier" => cell.identifiers.push(values),
            "unclosed" => cell.unclosed = Some(values),
            "spark" | "recorded" | "settings" | "door" => {}
            other => panic!("cell {}: unknown field {other}", cell.id),
        }
    }
    assert!(current.is_none(), "the last cell is closed");
    cells
}

fn keyword_name(keyword: Keyword) -> String {
    match keyword {
        Keyword::X => "BINARY_HEX".to_string(),
        Keyword::Identifier => "IDENTIFIER_KW".to_string(),
        Keyword::Percent => "PERCENTLIT".to_string(),
        Keyword::Minus => "SETMINUS".to_string(),
        other => other.spelling().to_string(),
    }
}

fn spark_name(kind: TokenKind) -> String {
    let name = match kind {
        TokenKind::Keyword(keyword) => return keyword_name(keyword),
        TokenKind::Semicolon => "SEMICOLON",
        TokenKind::LeftParen => "LEFT_PAREN",
        TokenKind::RightParen => "RIGHT_PAREN",
        TokenKind::Comma => "COMMA",
        TokenKind::Dot => "DOT",
        TokenKind::LeftBracket => "LEFT_BRACKET",
        TokenKind::RightBracket => "RIGHT_BRACKET",
        TokenKind::Bang => "BANG",
        TokenKind::Equal => "EQ",
        TokenKind::NullSafeEqual => "NSEQ",
        TokenKind::AngleNotEqual => "NEQ",
        TokenKind::BangNotEqual => "NEQJ",
        TokenKind::Less => "LT",
        TokenKind::LessEqual => "LTE",
        TokenKind::Greater => "GT",
        TokenKind::GreaterEqual => "GTE",
        TokenKind::ShiftLeft => "SHIFT_LEFT",
        TokenKind::ShiftRight => "SHIFT_RIGHT",
        TokenKind::ShiftRightUnsigned => "SHIFT_RIGHT_UNSIGNED",
        TokenKind::Plus => "PLUS",
        TokenKind::Minus => "MINUS",
        TokenKind::Asterisk => "ASTERISK",
        TokenKind::Slash => "SLASH",
        TokenKind::Percent => "PERCENT",
        TokenKind::Tilde => "TILDE",
        TokenKind::Ampersand => "AMPERSAND",
        TokenKind::Pipe => "PIPE",
        TokenKind::Concat => "CONCAT_PIPE",
        TokenKind::PipeOperator => "OPERATOR_PIPE",
        TokenKind::Caret => "HAT",
        TokenKind::Colon => "COLON",
        TokenKind::DoubleColon => "DOUBLE_COLON",
        TokenKind::Arrow => "ARROW",
        TokenKind::FatArrow => "FAT_ARROW",
        TokenKind::HintStart => "HENT_START",
        TokenKind::HintEnd => "HENT_END",
        TokenKind::Question => "QUESTION",
        TokenKind::String => "STRING_LITERAL",
        TokenKind::DoubleQuoted => "DOUBLEQUOTED_STRING",
        TokenKind::BigintNumber => "BIGINT_LITERAL",
        TokenKind::SmallintNumber => "SMALLINT_LITERAL",
        TokenKind::TinyintNumber => "TINYINT_LITERAL",
        TokenKind::Integer => "INTEGER_VALUE",
        TokenKind::Exponent => "EXPONENT_VALUE",
        TokenKind::Decimal => "DECIMAL_VALUE",
        TokenKind::FloatNumber => "FLOAT_LITERAL",
        TokenKind::DoubleNumber => "DOUBLE_LITERAL",
        TokenKind::BigDecimalNumber => "BIGDECIMAL_LITERAL",
        TokenKind::Identifier => "IDENTIFIER",
        TokenKind::BackQuoted => "BACKQUOTED_IDENTIFIER",
        TokenKind::LineComment => "SIMPLE_COMMENT",
        TokenKind::BlockComment => "BRACKETED_COMMENT",
        TokenKind::Whitespace => "WS",
        TokenKind::Unrecognized => "UNRECOGNIZED",
        TokenKind::End => "EOF",
    };
    name.to_string()
}

fn every_kind() -> Vec<TokenKind> {
    let mut kinds: Vec<TokenKind> = Keyword::all().map(TokenKind::Keyword).collect();
    kinds.extend([
        TokenKind::Semicolon,
        TokenKind::LeftParen,
        TokenKind::RightParen,
        TokenKind::Comma,
        TokenKind::Dot,
        TokenKind::LeftBracket,
        TokenKind::RightBracket,
        TokenKind::Bang,
        TokenKind::Equal,
        TokenKind::NullSafeEqual,
        TokenKind::AngleNotEqual,
        TokenKind::BangNotEqual,
        TokenKind::Less,
        TokenKind::LessEqual,
        TokenKind::Greater,
        TokenKind::GreaterEqual,
        TokenKind::ShiftLeft,
        TokenKind::ShiftRight,
        TokenKind::ShiftRightUnsigned,
        TokenKind::Plus,
        TokenKind::Minus,
        TokenKind::Asterisk,
        TokenKind::Slash,
        TokenKind::Percent,
        TokenKind::Tilde,
        TokenKind::Ampersand,
        TokenKind::Pipe,
        TokenKind::Concat,
        TokenKind::PipeOperator,
        TokenKind::Caret,
        TokenKind::Colon,
        TokenKind::DoubleColon,
        TokenKind::Arrow,
        TokenKind::FatArrow,
        TokenKind::HintStart,
        TokenKind::HintEnd,
        TokenKind::Question,
        TokenKind::String,
        TokenKind::DoubleQuoted,
        TokenKind::BigintNumber,
        TokenKind::SmallintNumber,
        TokenKind::TinyintNumber,
        TokenKind::Integer,
        TokenKind::Exponent,
        TokenKind::Decimal,
        TokenKind::FloatNumber,
        TokenKind::DoubleNumber,
        TokenKind::BigDecimalNumber,
        TokenKind::Identifier,
        TokenKind::BackQuoted,
        TokenKind::LineComment,
        TokenKind::BlockComment,
        TokenKind::Whitespace,
        TokenKind::Unrecognized,
        TokenKind::End,
    ]);
    kinds
}

fn options(string_literals: StringLiterals) -> LexOptions {
    LexOptions {
        string_literals,
        ..LexOptions::default()
    }
}

fn ours(kind: TokenKind, span: repark_error::Span, text: &str) -> Vec<String> {
    let channel = match kind.channel() {
        Channel::Default => "0",
        Channel::Hidden => "1",
    };
    let (stop, text) = if kind == TokenKind::End {
        (
            (i64::try_from(span.start).unwrap_or(i64::MAX) - 1).to_string(),
            "<EOF>",
        )
    } else {
        (span.stop.to_string(), text)
    };
    vec![
        spark_name(kind),
        channel.to_string(),
        span.start.to_string(),
        stop,
        span.line.to_string(),
        span.column.to_string(),
        text.to_string(),
    ]
}

fn compare(cell: &Cell, tally: &mut Tally) {
    let lexed = tokenize(&cell.statement);
    let tokens = lexed.tokens();
    tally.texts += 1;
    tally.tokens += cell.tokens.len();
    let mut differ = |what: String| tally.differing.push(format!("{}: {what}", cell.id));
    if tokens.len() != cell.tokens.len() {
        differ(format!(
            "{} tokens, Spark {}",
            tokens.len(),
            cell.tokens.len()
        ));
    }
    for (index, (token, spark)) in tokens.iter().zip(&cell.tokens).enumerate() {
        let mine = ours(token.kind, token.span, token.text(&cell.statement));
        if &mine != spark {
            differ(format!("token {index}: {mine:?}, Spark {spark:?}"));
            break;
        }
    }
    let unclosed = lexed.unclosed_comment_span().map(|span| {
        vec![
            "comment".to_string(),
            span.start.to_string(),
            span.stop.to_string(),
        ]
    });
    if unclosed != cell.unclosed {
        differ(format!("unclosed {unclosed:?}, Spark {:?}", cell.unclosed));
    }
    let condition = lexed.unclosed_comment().map(repark_error::Error::condition);
    if condition.is_some() != unclosed.is_some()
        || condition.is_some_and(|found| found != Condition::UnclosedBracketedComment)
    {
        differ(format!("unclosed error {condition:?}"));
    }
    let text_of = |index: &str| {
        let index: usize = index.parse().expect("a token index");
        tokens[index].text(&cell.statement).to_string()
    };
    for value in &cell.values {
        let text = text_of(&value[0]);
        let mine = [
            StringLiterals::Unescaped,
            StringLiterals::AsWritten,
            StringLiterals::LegacyConsecutive,
        ]
        .map(|mode| string_value(&text, &options(mode)));
        let spark = [&value[1..3], &value[3..5], &value[5..7]];
        for (found, expected) in mine.iter().zip(spark) {
            tally.values += 1;
            if expected[0] != "ok" || found != &expected[1] {
                differ(format!("value of {text:?}: {found:?}, Spark {expected:?}"));
            }
        }
    }
    for identifier in &cell.identifiers {
        let text = text_of(&identifier[0]);
        tally.values += 1;
        let found = identifier_value(&text);
        if identifier[1] != "ok" || found != identifier[2] {
            differ(format!(
                "identifier {text:?}: {found:?}, Spark {identifier:?}"
            ));
        }
    }
}

#[test]
fn the_fixture_matches_spark_token_for_token() {
    let cells = read_cells(FIXTURE);
    let mut tally = Tally::default();
    for cell in &cells {
        compare(cell, &mut tally);
    }
    assert_eq!(tally.differing, Vec::<String>::new());
    assert!(
        tally.texts > 1000 && tally.tokens > 10_000,
        "{} texts",
        tally.texts
    );
}

#[test]
fn the_fixture_holds_every_kind_the_hard_cases_and_the_error() {
    let cells = read_cells(FIXTURE);
    let seen: BTreeSet<String> = cells
        .iter()
        .flat_map(|cell| cell.tokens.iter().map(|token| token[0].clone()))
        .collect();
    for kind in every_kind() {
        assert!(
            seen.contains(&spark_name(kind)),
            "{kind:?} is in the fixture"
        );
    }
    assert_eq!(seen.len(), every_kind().len());
    let sources: BTreeSet<&str> = cells.iter().map(|cell| cell.source.as_str()).collect();
    assert!(sources.iter().all(|source| !source.contains("spark-tests")));
    assert!(cells.iter().any(|cell| cell.unclosed.is_some()));
    assert!(cells.iter().filter(|cell| cell.source == "written").count() > 200);
}

fn corpus_files() -> Vec<std::path::PathBuf> {
    let directory = std::env::var("REPARK_LEXER_CORPUS")
        .expect("REPARK_LEXER_CORPUS names the corpus directory");
    let mut files: Vec<_> = fs::read_dir(directory)
        .expect("a corpus directory")
        .map(|entry| entry.expect("a directory entry").path())
        .filter(|path| path.extension().is_some_and(|extension| extension == "txt"))
        .collect();
    files.sort();
    files
}

#[test]
#[ignore = "reads the whole corpus from REPARK_LEXER_CORPUS"]
fn the_whole_corpus_matches_spark() {
    let mut tally = Tally::default();
    let mut statements: Vec<String> = Vec::new();
    for file in corpus_files() {
        let text = fs::read_to_string(&file).expect("a corpus file");
        for cell in read_cells(&text) {
            compare(&cell, &mut tally);
            statements.push(cell.statement);
        }
    }
    let bytes: usize = statements.iter().map(String::len).sum();
    let started = Instant::now();
    let mut produced = 0usize;
    for _ in 0..5 {
        for statement in &statements {
            produced += tokenize(statement).tokens().len();
        }
    }
    let seconds = started.elapsed().as_secs_f64() / 5.0;
    println!(
        "corpus: {} texts, {} tokens, {} values compared, {} differing; {bytes} bytes lexed in {seconds:.3} s, {:.1} MB/s, {produced} tokens",
        tally.texts,
        tally.tokens,
        tally.values,
        tally.differing.len(),
        f64::from(u32::try_from(bytes).unwrap_or(u32::MAX)) / 1_000_000.0 / seconds,
    );
    for line in tally.differing.iter().take(50) {
        println!("{line}");
    }
    assert_eq!(tally.differing.len(), 0);
}

struct Mutator(u64);

impl Mutator {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, bound: usize) -> usize {
        usize::try_from(self.next() % u64::try_from(bound.max(1)).unwrap_or(1)).unwrap_or(0)
    }

    fn mutate(&mut self, text: &str) -> String {
        let mut characters: Vec<char> = text.chars().collect();
        let at = self.below(characters.len() + 1);
        let inserted = [
            '\u{e9}',
            '\u{1f600}',
            '\u{131}',
            '\u{345}',
            '\u{3000}',
            '\0',
            '\'',
            '`',
            '"',
            '/',
            '*',
            '-',
            '\\',
            '\n',
        ];
        match self.below(6) {
            0 if at < characters.len() => {
                characters.remove(at);
            }
            1 if at < characters.len() => characters.insert(at, characters[at]),
            2 if at + 1 < characters.len() => characters.swap(at, at + 1),
            3 => characters.truncate(at),
            _ => characters.insert(at, inserted[self.below(inserted.len())]),
        }
        characters.into_iter().collect()
    }
}

fn assert_covers(text: &str) {
    let lexed = tokenize(text);
    let tokens = lexed.tokens();
    let mut byte = 0;
    let mut start = 0;
    for token in tokens {
        assert_eq!(token.byte_start, byte, "{text:?}");
        assert_eq!(token.span.start, start, "{text:?}");
        byte = token.byte_end;
        start = token.span.stop + 1;
    }
    assert_eq!(tokens.last().map(|token| token.kind), Some(TokenKind::End));
    assert_eq!(byte, text.len());
}

fn mutate_all(seeds: &[String], count: usize) -> usize {
    let mut mutator = Mutator(0x9e37_79b9_7f4a_7c15);
    let mut bytes = 0;
    for round in 0..count {
        let seed = &seeds[round % seeds.len()];
        let mut text = mutator.mutate(seed);
        if round % 3 == 0 {
            text = mutator.mutate(&text);
        }
        bytes += text.len();
        assert_covers(&text);
    }
    bytes
}

#[test]
fn mutated_fixture_texts_end_in_tokens() {
    let seeds: Vec<String> = read_cells(FIXTURE)
        .into_iter()
        .map(|cell| cell.statement)
        .collect();
    assert!(mutate_all(&seeds, 20_000) > 0);
    let deep = "/*".repeat(100_000) + &"(".repeat(100_000) + &"'".repeat(100_001);
    assert_covers(&deep);
}

#[test]
#[ignore = "reads the whole corpus from REPARK_LEXER_CORPUS"]
fn two_hundred_thousand_mutated_corpus_texts_end_in_tokens() {
    let mut seeds = Vec::new();
    for file in corpus_files() {
        let text = fs::read_to_string(&file).expect("a corpus file");
        seeds.extend(read_cells(&text).into_iter().map(|cell| cell.statement));
    }
    let started = Instant::now();
    let bytes = mutate_all(&seeds, 200_000);
    println!(
        "fuzz: 200000 mutated texts, {bytes} bytes, {:.3} s",
        started.elapsed().as_secs_f64()
    );
    let mut times = Vec::new();
    for size in [10_000usize, 100_000, 1_000_000] {
        let text = "SELECT a, 'b''c', 1.5e3 /* d */ FROM t -- e\n".repeat(size / 40);
        let started = Instant::now();
        assert_covers(&text);
        times.push((text.len(), started.elapsed().as_secs_f64()));
    }
    println!("linear: {times:?}");
}
