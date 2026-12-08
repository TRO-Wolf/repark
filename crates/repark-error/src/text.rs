mod doc;
mod forms;
mod read;

pub use doc::Writer;
pub use read::{MAX_TEXT_BYTES, Reader, Token};

use crate::error::Error;
use crate::stack;

pub const MAX_DEPTH: usize = 65_536;

pub trait Text: Sized + Send + Sync {
    const MAX_DEPTH: usize = MAX_DEPTH;

    fn write(&self, w: &mut Writer);

    fn read(r: &mut Reader) -> Result<Self, Error>;
}

fn recurses<T: Text>() -> bool {
    T::MAX_DEPTH < MAX_DEPTH
}

pub fn print_value<T: Text>(value: &T) -> Result<String, Error> {
    let print = || {
        let mut writer = Writer::new();
        value.write(&mut writer);
        writer.finish()
    };
    if !recurses::<T>() {
        return print();
    }
    let mut shallow = Writer::bounded(stack::CALLER_DEPTH);
    value.write(&mut shallow);
    if !shallow.is_cut() {
        return shallow.finish();
    }
    match stack::with_depth(T::MAX_DEPTH, print) {
        Ok(text) => text,
        Err(_) => stack::exhausted(stack::stack_for(T::MAX_DEPTH)),
    }
}

pub fn read_value<T: Text>(text: &str) -> Result<T, Error> {
    let mut reader = Reader::new(text, T::MAX_DEPTH.min(MAX_DEPTH))?;
    let depth = if recurses::<T>() { reader.depth() } else { 0 };
    stack::with_depth(depth, move || {
        let value = T::read(&mut reader)?;
        reader.finish()?;
        Ok(value)
    })?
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
