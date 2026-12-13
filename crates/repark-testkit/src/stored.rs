mod answer;
mod lines;
mod refusal;
mod typing;

use std::collections::BTreeMap;
use std::path::Path;

pub use answer::{
    Answer, Binding, Column, Order, PrintedLiteral, PrintedType, Provenance, Row, Rows,
};
pub use refusal::{Context, SparkError};
pub use typing::{Modes, TupleAnswer, Typed, Typing};

use crate::failure::KitError;
use lines::{Block, Cursor, block_digest, blocks, check_digest};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Verdict,
    Columns,
    Rows,
    Table,
    Printed,
    Facts,
    Binding,
    Typing,
}

impl Kind {
    fn from_word(word: &str) -> Option<Self> {
        match word {
            "verdict" => Some(Self::Verdict),
            "columns" => Some(Self::Columns),
            "rows" => Some(Self::Rows),
            "table" => Some(Self::Table),
            "printed" => Some(Self::Printed),
            "facts" => Some(Self::Facts),
            "binding" => Some(Self::Binding),
            "typing" => Some(Self::Typing),
            _ => None,
        }
    }

    #[must_use]
    pub fn word(self) -> &'static str {
        match self {
            Self::Verdict => "verdict",
            Self::Columns => "columns",
            Self::Rows => "rows",
            Self::Table => "table",
            Self::Printed => "printed",
            Self::Facts => "facts",
            Self::Binding => "binding",
            Self::Typing => "typing",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Entry {
    Statement,
    Expression,
    Type,
    Literal,
    Unary,
    Binary,
    Ternary,
}

impl Entry {
    fn for_kind(kind: Kind, word: &str) -> Option<Self> {
        match (kind, word) {
            (Kind::Verdict, "statement") => Some(Self::Statement),
            (Kind::Verdict, "expression") => Some(Self::Expression),
            (Kind::Printed, "type") => Some(Self::Type),
            (Kind::Printed, "literal") => Some(Self::Literal),
            (Kind::Typing, "unary") => Some(Self::Unary),
            (Kind::Typing, "binary") => Some(Self::Binary),
            (Kind::Typing, "ternary") => Some(Self::Ternary),
            (
                Kind::Verdict
                | Kind::Columns
                | Kind::Rows
                | Kind::Table
                | Kind::Printed
                | Kind::Facts
                | Kind::Binding
                | Kind::Typing,
                _,
            ) => None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Request {
    id: String,
    kind: Kind,
    entry: Option<Entry>,
    setup: Vec<String>,
    question: String,
    read: Option<String>,
}

impl Request {
    fn parse_facts(cursor: &mut Cursor<'_>, id: &str) -> Result<Self, KitError> {
        let word = cursor.text("kind")?;
        let kind =
            Kind::from_word(&word).ok_or_else(|| cursor.error(format!("unknown kind {word:?}")))?;
        let entry = match cursor.maybe_text("entry")? {
            Some(word) => Some(Entry::for_kind(kind, &word).ok_or_else(|| {
                cursor.error(format!("kind {} takes no entry {word:?}", kind.word()))
            })?),
            None => None,
        };
        if matches!(kind, Kind::Verdict | Kind::Printed | Kind::Typing) && entry.is_none() {
            return Err(cursor.error(format!("kind {} needs an entry", kind.word())));
        }
        Ok(Self {
            id: id.to_string(),
            kind,
            entry,
            setup: Vec::new(),
            question: String::new(),
            read: None,
        })
    }

    fn parse_tail(mut self, cursor: &mut Cursor<'_>) -> Result<Self, KitError> {
        self.setup = cursor
            .many("setup", 1)?
            .into_iter()
            .map(<[String]>::concat)
            .collect();
        self.question = cursor.text("question")?;
        self.read = cursor.maybe_text("read")?;
        if (self.kind == Kind::Table) != self.read.is_some() {
            return Err(
                cursor.error("a table cell, and only a table cell, names the table to read")
            );
        }
        Ok(self)
    }

    fn parse(block: &Block) -> Result<(Self, String), KitError> {
        let mut cursor = Cursor::new(&block.id, &block.lines);
        let request = Self::parse_facts(&mut cursor, &block.id)?;
        let settings = cursor.many("setting", 2)?;
        let mut keys: Vec<&String> = settings.iter().filter_map(|pair| pair.first()).collect();
        keys.sort();
        keys.dedup();
        if keys.len() != settings.len() {
            return Err(cursor.error("a setting is given twice"));
        }
        if let Some(catalog) = cursor.maybe_text("catalog")?
            && catalog != "iceberg"
        {
            return Err(cursor.error(format!("unknown catalog {catalog:?}")));
        }
        let request = request.parse_tail(&mut cursor)?;
        cursor.finish()?;
        Ok((request, block_digest(&block.raw)))
    }

    #[must_use]
    pub fn id(&self) -> &str {
        &self.id
    }

    #[must_use]
    pub fn kind(&self) -> Kind {
        self.kind
    }

    #[must_use]
    pub fn entry(&self) -> Option<Entry> {
        self.entry
    }

    #[must_use]
    pub fn setup(&self) -> &[String] {
        &self.setup
    }

    #[must_use]
    pub fn question(&self) -> &str {
        &self.question
    }

    #[must_use]
    pub fn read(&self) -> Option<&str> {
        self.read.as_deref()
    }
}

#[derive(Debug)]
pub struct AnswerSet {
    answers: Vec<Answer>,
}

fn read_file(path: &Path) -> Result<String, KitError> {
    std::fs::read_to_string(path).map_err(|e| KitError::new(format!("{}: {e}", path.display())))
}

fn file_name(path: &Path) -> String {
    path.file_name().map_or_else(
        || path.display().to_string(),
        |name| name.to_string_lossy().into_owned(),
    )
}

impl AnswerSet {
    pub fn load(requests: &Path, answers: &Path) -> Result<Self, KitError> {
        let requests_text = read_file(requests)?;
        let answers_text = read_file(answers)?;
        Self::read(&requests_text, &answers_text).map_err(|e| e.in_file(&file_name(answers)))
    }

    pub fn read(requests: &str, answers: &str) -> Result<Self, KitError> {
        let mut asked = Vec::new();
        for block in blocks(requests)? {
            asked.push(Request::parse(&block)?);
        }
        let mut stored: BTreeMap<String, Answer> = BTreeMap::new();
        for block in blocks(answers)? {
            check_digest(&block)?;
            let answer = Answer::parse(&block)?;
            if stored.insert(block.id.clone(), answer).is_some() {
                return Err(KitError::in_cell(&block.id, "answered twice"));
            }
        }
        let mut ordered: Vec<Answer> = Vec::with_capacity(asked.len());
        for (request, digest) in asked {
            if ordered.iter().any(|seen| seen.id() == request.id()) {
                return Err(KitError::in_cell(request.id(), "requested twice"));
            }
            let answer = stored.remove(request.id()).ok_or_else(|| {
                KitError::in_cell(request.id(), "no answer recorded; run the recorder")
            })?;
            if answer.request_digest() != digest || answer.request() != &request {
                return Err(KitError::in_cell(
                    request.id(),
                    "the answer was recorded for another request; record it again",
                ));
            }
            ordered.push(answer);
        }
        if let Some(orphan) = stored.keys().next() {
            return Err(KitError::in_cell(orphan, "an answer with no request"));
        }
        Ok(Self { answers: ordered })
    }

    pub fn get(&self, id: &str) -> Result<&Answer, KitError> {
        self.answers
            .iter()
            .find(|answer| answer.id() == id)
            .ok_or_else(|| KitError::in_cell(id, "no such cell in this set"))
    }

    #[must_use]
    pub fn answers(&self) -> &[Answer] {
        &self.answers
    }
}

#[cfg(test)]
mod tests;
