use std::collections::BTreeMap;

use repark_error::Error;
use repark_error::text::{Reader, Text, Token, Writer};

use super::invalid;
use crate::columns::{Metadata, MetadataValue};
use crate::failure::{MAX_NESTING, too_deep};

enum Put<'a> {
    Object(&'a BTreeMap<String, MetadataValue>),
    Entry(&'a String, &'a MetadataValue),
    Value(&'a MetadataValue),
    Close,
}

fn write_from(first: Put<'_>, w: &mut Writer) {
    let mut steps = vec![first];
    while let Some(step) = steps.pop() {
        match step {
            Put::Object(map) => {
                w.open_list();
                steps.push(Put::Close);
                steps.extend(map.iter().rev().map(|(key, value)| Put::Entry(key, value)));
            }
            Put::Entry(key, value) => {
                w.open("entry");
                w.string(key);
                steps.extend([Put::Close, Put::Value(value)]);
            }
            Put::Value(MetadataValue::Null) => w.atom("null"),
            Put::Value(MetadataValue::Boolean(value)) => value.write(w),
            Put::Value(MetadataValue::Long(value)) => {
                w.open("long");
                value.write(w);
                w.close();
            }
            Put::Value(MetadataValue::Double(value)) => {
                w.open("double");
                value.write(w);
                w.close();
            }
            Put::Value(MetadataValue::String(value)) => w.string(value),
            Put::Value(MetadataValue::Metadata(Metadata(map))) => {
                w.open("metadata");
                steps.extend([Put::Close, Put::Object(map)]);
            }
            Put::Value(MetadataValue::Array(items)) => {
                w.open("array");
                w.open_list();
                steps.extend([Put::Close, Put::Close]);
                steps.extend(items.iter().rev().map(Put::Value));
            }
            Put::Close => w.close(),
        }
    }
}

enum Frame {
    Object {
        map: BTreeMap<String, MetadataValue>,
        key: Option<String>,
        wrapped: bool,
    },
    Array(Vec<MetadataValue>),
}

enum Start {
    Leaf(MetadataValue),
    Open(Frame),
}

fn start(r: &mut Reader) -> Result<Start, Error> {
    match r.peek() {
        Some(Token::Str(_)) => return r.string().map(|s| Start::Leaf(MetadataValue::String(s))),
        Some(Token::Atom(atom)) if atom == "null" => {
            r.atom()?;
            return Ok(Start::Leaf(MetadataValue::Null));
        }
        Some(Token::Atom(_)) => {
            return bool::read(r).map(|b| Start::Leaf(MetadataValue::Boolean(b)));
        }
        Some(Token::Open | Token::Close | Token::ListOpen | Token::ListClose) | None => {}
    }
    let tag = r.open_any()?;
    let leaf = match tag.as_str() {
        "long" => MetadataValue::Long(i64::read(r)?),
        "double" => MetadataValue::Double(f64::read(r)?),
        "metadata" | "array" => {
            r.expect(&Token::ListOpen)?;
            return Ok(Start::Open(if tag == "array" {
                Frame::Array(Vec::new())
            } else {
                Frame::Object {
                    map: BTreeMap::new(),
                    key: None,
                    wrapped: true,
                }
            }));
        }
        other => return Err(r.error(&format!("unknown metadata value ({other}"))),
    };
    r.close()?;
    Ok(Start::Leaf(leaf))
}

fn attach(r: &mut Reader, parent: &mut Frame, value: MetadataValue) -> Result<(), Error> {
    match parent {
        Frame::Object { map, key, .. } => {
            let name = key
                .take()
                .ok_or_else(|| r.error("a metadata value has no key"))?;
            if map.contains_key(&name) {
                return Err(r.error(&format!("metadata key {name:?} appears twice")));
            }
            map.insert(name, value);
            r.close()
        }
        Frame::Array(items) => {
            items.push(value);
            Ok(())
        }
    }
}

fn finish(r: &mut Reader, frame: Frame) -> Result<MetadataValue, Error> {
    match frame {
        Frame::Object { map, wrapped, .. } => {
            if wrapped {
                r.close()?;
            }
            Ok(MetadataValue::Metadata(Metadata(map)))
        }
        Frame::Array(items) => {
            r.close()?;
            Ok(MetadataValue::Array(items))
        }
    }
}

fn read_tree(r: &mut Reader, root: Frame) -> Result<MetadataValue, Error> {
    let mut frames = vec![root];
    loop {
        if r.list_end() {
            let frame = frames
                .pop()
                .ok_or_else(|| r.error("metadata closes twice"))?;
            let value = finish(r, frame)?;
            match frames.last_mut() {
                None => return Ok(value),
                Some(parent) => attach(r, parent, value)?,
            }
            continue;
        }
        if let Some(Frame::Object { key, .. }) = frames.last_mut() {
            r.open("entry")?;
            *key = Some(r.string()?);
        }
        match start(r)? {
            Start::Leaf(value) => {
                let parent = frames
                    .last_mut()
                    .ok_or_else(|| r.error("a metadata value has no parent"))?;
                attach(r, parent, value)?;
            }
            Start::Open(frame) => {
                frames.push(frame);
                if frames.len() > MAX_NESTING {
                    return Err(invalid(r, "metadata", too_deep()));
                }
            }
        }
    }
}

impl Text for Metadata {
    fn write(&self, w: &mut Writer) {
        write_from(Put::Object(&self.0), w);
    }

    fn read(r: &mut Reader) -> Result<Self, Error> {
        r.expect(&Token::ListOpen)?;
        let root = Frame::Object {
            map: BTreeMap::new(),
            key: None,
            wrapped: false,
        };
        let mut value = read_tree(r, root)?;
        match &mut value {
            MetadataValue::Metadata(metadata) => Ok(std::mem::take(metadata)),
            MetadataValue::Null
            | MetadataValue::Boolean(_)
            | MetadataValue::Long(_)
            | MetadataValue::Double(_)
            | MetadataValue::String(_)
            | MetadataValue::Array(_) => Err(r.error("metadata read as another value")),
        }
    }
}

impl Text for MetadataValue {
    fn write(&self, w: &mut Writer) {
        write_from(Put::Value(self), w);
    }

    fn read(r: &mut Reader) -> Result<Self, Error> {
        match start(r)? {
            Start::Leaf(value) => Ok(value),
            Start::Open(frame) => read_tree(r, frame),
        }
    }
}
