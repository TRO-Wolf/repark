use repark_error::text::read_value;
use repark_types::{DataType, Field};

use super::lines::Cursor;
use crate::failure::KitError;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Modes {
    Both,
    Ansi,
    Legacy,
}

impl Modes {
    #[must_use]
    pub fn covers(self, ansi: bool) -> bool {
        match self {
            Modes::Both => true,
            Modes::Ansi => ansi,
            Modes::Legacy => !ansi,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Typed {
    Typed {
        tree: String,
        data_type: DataType,
        nullable: bool,
        name: String,
    },
    Refused {
        condition: String,
        parameters: Vec<(String, String)>,
    },
    Unheld(String),
}

#[derive(Clone, Debug)]
pub struct TupleAnswer {
    pub tuple: Vec<usize>,
    pub modes: Modes,
    pub answer: Typed,
}

#[derive(Clone, Debug)]
pub struct Typing {
    columns: Vec<Field>,
    tuples: Vec<TupleAnswer>,
}

impl Typing {
    #[must_use]
    pub fn columns(&self) -> &[Field] {
        &self.columns
    }

    #[must_use]
    pub fn tuples(&self) -> &[TupleAnswer] {
        &self.tuples
    }

    #[must_use]
    pub fn find(&self, tuple: &[usize], ansi: bool) -> Option<&TupleAnswer> {
        self.tuples
            .iter()
            .find(|found| found.tuple == tuple && found.modes.covers(ansi))
    }
}

fn modes(cursor: &Cursor<'_>, word: &str) -> Result<Modes, KitError> {
    match word {
        "both" => Ok(Modes::Both),
        "ansi" => Ok(Modes::Ansi),
        "legacy" => Ok(Modes::Legacy),
        other => Err(cursor.error(format!("unknown modes {other:?}"))),
    }
}

fn tuple_of(cursor: &Cursor<'_>, text: &str) -> Result<Vec<usize>, KitError> {
    text.split(',')
        .map(|part| {
            part.parse::<usize>()
                .map_err(|_| cursor.error(format!("a bad tuple {text:?}")))
        })
        .collect()
}

fn answer_of(cursor: &Cursor<'_>, fields: &[String]) -> Result<Typed, KitError> {
    match fields {
        [word, tree, data_type, nullable, name] if word == "typed" => {
            let data_type: DataType = read_value(data_type)
                .map_err(|e| cursor.error(format!("a bad type {data_type:?}: {}", e.message())))?;
            let nullable = match nullable.as_str() {
                "true" => true,
                "false" => false,
                other => return Err(cursor.error(format!("a bad nullability {other:?}"))),
            };
            Ok(Typed::Typed {
                tree: tree.clone(),
                data_type,
                nullable,
                name: name.clone(),
            })
        }
        [word, condition, parameters @ ..] if word == "refused" => {
            let parameters = parameters
                .iter()
                .map(|pair| {
                    pair.split_once('=')
                        .map(|(key, value)| (key.to_string(), value.to_string()))
                        .ok_or_else(|| cursor.error(format!("a bad parameter {pair:?}")))
                })
                .collect::<Result<Vec<_>, _>>()?;
            Ok(Typed::Refused {
                condition: condition.clone(),
                parameters,
            })
        }
        [word, reason] if word == "unheld" => Ok(Typed::Unheld(reason.clone())),
        _ => Err(cursor.error("a tuple answer is typed, refused or unheld")),
    }
}

pub(super) fn parse_typing(cursor: &mut Cursor<'_>) -> Result<Typing, KitError> {
    let mut columns = Vec::new();
    while let Some(field) = cursor.maybe("column", 1)? {
        let text = field.concat();
        let field: Field = read_value(&text)
            .map_err(|e| cursor.error(format!("a bad column {text:?}: {}", e.message())))?;
        columns.push(field);
    }
    let mut tuples = Vec::new();
    while let Some(fields) = cursor.maybe_any("tuple") {
        let [tuple, word, rest @ ..] = fields else {
            return Err(cursor.error("a tuple line names its tuple and modes"));
        };
        tuples.push(TupleAnswer {
            tuple: tuple_of(cursor, tuple)?,
            modes: modes(cursor, word)?,
            answer: answer_of(cursor, rest)?,
        });
    }
    Ok(Typing { columns, tuples })
}
