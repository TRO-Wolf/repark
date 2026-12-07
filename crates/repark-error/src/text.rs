mod doc;
mod forms;
mod read;

pub use doc::Writer;
pub use read::{Reader, Token};

use crate::error::Error;

pub const MAX_DEPTH: usize = 65_536;

pub trait Text: Sized {
    const MAX_DEPTH: usize = MAX_DEPTH;

    fn write(&self, w: &mut Writer);

    fn read(r: &mut Reader) -> Result<Self, Error>;
}

#[must_use]
pub fn print_value<T: Text>(value: &T) -> String {
    let mut writer = Writer::new();
    value.write(&mut writer);
    writer.finish()
}

pub fn read_value<T: Text>(text: &str) -> Result<T, Error> {
    let mut reader = Reader::new(text, T::MAX_DEPTH.min(MAX_DEPTH))?;
    let value = T::read(&mut reader)?;
    reader.finish()?;
    Ok(value)
}

#[must_use]
pub fn escape(value: &str) -> String {
    let mut escaped = String::with_capacity(value.len());
    for character in value.chars() {
        match character {
            '\\' => escaped.push_str("\\\\"),
            '\t' => escaped.push_str("\\t"),
            '\n' => escaped.push_str("\\n"),
            '\r' => escaped.push_str("\\r"),
            other => escaped.push(other),
        }
    }
    escaped
}

#[must_use]
pub fn unescape(escaped: &str) -> Option<String> {
    let mut value = String::with_capacity(escaped.len());
    let mut characters = escaped.chars();
    while let Some(character) = characters.next() {
        match character {
            '\\' => value.push(match characters.next()? {
                '\\' => '\\',
                't' => '\t',
                'n' => '\n',
                'r' => '\r',
                _ => return None,
            }),
            '\t' | '\n' | '\r' => return None,
            other => value.push(other),
        }
    }
    Some(value)
}

#[cfg(test)]
mod tests;
