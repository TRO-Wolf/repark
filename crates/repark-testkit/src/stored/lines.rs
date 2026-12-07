use repark_error::text::unescape;

use crate::digest::sha256_hex;
use crate::failure::KitError;

pub(super) struct Line {
    pub(super) key: String,
    pub(super) fields: Vec<String>,
}

pub(super) struct Block {
    pub(super) id: String,
    pub(super) raw: Vec<String>,
    pub(super) lines: Vec<Line>,
}

fn parse_line(id: &str, raw: &str) -> Result<Line, KitError> {
    let mut parts = raw.split('\t');
    let key = parts.next().unwrap_or_default().to_string();
    let fields = parts
        .map(|part| {
            unescape(part).ok_or_else(|| KitError::in_cell(id, format!("a bad escape in {raw:?}")))
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Line { key, fields })
}

fn close(raw: Vec<String>) -> Result<Block, KitError> {
    let head = raw.first().map(String::as_str).unwrap_or_default();
    let id = match head.split_once('\t') {
        Some(("cell", id)) if !id.is_empty() && !id.contains('\t') => {
            unescape(id).ok_or_else(|| KitError::new(format!("a bad cell id {head:?}")))?
        }
        Some(_) | None => return Err(KitError::new(format!("a bad cell line {head:?}"))),
    };
    let inner = raw.get(1..raw.len().saturating_sub(1)).unwrap_or_default();
    let lines = inner
        .iter()
        .map(|line| parse_line(&id, line))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Block { id, raw, lines })
}

pub(super) fn blocks(text: &str) -> Result<Vec<Block>, KitError> {
    if !text.is_empty() && !text.ends_with('\n') {
        return Err(KitError::new("a stored file ends with a line feed"));
    }
    let mut out = Vec::new();
    let mut current: Option<Vec<String>> = None;
    for (index, raw) in text.split_terminator('\n').enumerate() {
        let key = raw.split('\t').next().unwrap_or_default();
        match current.as_mut() {
            None if key == "cell" => current = Some(vec![raw.to_string()]),
            None => {
                return Err(KitError::new(format!(
                    "line {}: expected a cell line, found {raw:?}",
                    index + 1
                )));
            }
            Some(lines) => {
                lines.push(raw.to_string());
                if key == "end" {
                    if raw != "end" {
                        return Err(KitError::new(format!(
                            "line {}: end takes no field",
                            index + 1
                        )));
                    }
                    if let Some(done) = current.take() {
                        out.push(close(done)?);
                    }
                }
            }
        }
    }
    match current {
        Some(open) => Err(KitError::new(format!(
            "{:?} has no end line",
            open.first().cloned().unwrap_or_default()
        ))),
        None => Ok(out),
    }
}

pub(super) fn pair(fields: &[String]) -> (String, String) {
    (
        fields.first().cloned().unwrap_or_default(),
        fields.get(1).cloned().unwrap_or_default(),
    )
}

pub(super) fn block_digest(raw: &[String]) -> String {
    let mut text = String::new();
    for line in raw {
        text.push_str(line);
        text.push('\n');
    }
    sha256_hex(text.as_bytes())
}

pub(super) fn check_digest(block: &Block) -> Result<(), KitError> {
    let count = block.raw.len();
    let stored = match block.raw.get(count.saturating_sub(2)) {
        Some(line) if count >= 3 => line.strip_prefix("digest\t"),
        Some(_) | None => None,
    };
    let Some(stored) = stored else {
        return Err(KitError::in_cell(
            &block.id,
            "the answer has no digest line, so nothing shows it is the recorder's",
        ));
    };
    let computed = block_digest(block.raw.get(..count - 2).unwrap_or_default());
    if stored == computed {
        Ok(())
    } else {
        Err(KitError::in_cell(
            &block.id,
            format!(
                "digest {stored} does not match the answer's content ({computed}): it was changed after the recorder wrote it"
            ),
        ))
    }
}

pub(super) struct Cursor<'a> {
    id: &'a str,
    lines: &'a [Line],
    at: usize,
}

impl<'a> Cursor<'a> {
    pub(super) fn new(id: &'a str, lines: &'a [Line]) -> Self {
        Self { id, lines, at: 0 }
    }

    pub(super) fn peek(&self) -> Option<&'a str> {
        self.lines.get(self.at).map(|line| line.key.as_str())
    }

    pub(super) fn error(&self, message: impl std::fmt::Display) -> KitError {
        KitError::in_cell(self.id, message)
    }

    pub(super) fn maybe(
        &mut self,
        key: &str,
        count: usize,
    ) -> Result<Option<&'a [String]>, KitError> {
        let Some(line) = self.lines.get(self.at) else {
            return Ok(None);
        };
        if line.key != key {
            return Ok(None);
        }
        if line.fields.len() != count {
            return Err(self.error(format!(
                "{key} takes {count} fields, found {}",
                line.fields.len()
            )));
        }
        self.at += 1;
        Ok(Some(&line.fields))
    }

    pub(super) fn maybe_any(&mut self, key: &str) -> Option<&'a [String]> {
        let line = self.lines.get(self.at)?;
        if line.key != key {
            return None;
        }
        self.at += 1;
        Some(&line.fields)
    }

    pub(super) fn one(&mut self, key: &str, count: usize) -> Result<&'a [String], KitError> {
        match self.maybe(key, count)? {
            Some(fields) => Ok(fields),
            None => Err(self.error(format!(
                "expected a {key} line, found {}",
                self.peek().unwrap_or("the end of the cell")
            ))),
        }
    }

    pub(super) fn text(&mut self, key: &str) -> Result<String, KitError> {
        Ok(self.one(key, 1)?.concat())
    }

    pub(super) fn maybe_text(&mut self, key: &str) -> Result<Option<String>, KitError> {
        Ok(self.maybe(key, 1)?.map(<[String]>::concat))
    }

    pub(super) fn many(&mut self, key: &str, count: usize) -> Result<Vec<&'a [String]>, KitError> {
        let mut out = Vec::new();
        while let Some(fields) = self.maybe(key, count)? {
            out.push(fields);
        }
        Ok(out)
    }

    pub(super) fn finish(&self) -> Result<(), KitError> {
        match self.peek() {
            None => Ok(()),
            Some(key) => Err(self.error(format!("unexpected {key} line"))),
        }
    }
}
