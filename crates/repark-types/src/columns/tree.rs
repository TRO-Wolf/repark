use std::fmt;
use std::fmt::Write as _;

use super::{Metadata, MetadataValue};

enum Step<'a> {
    Visit(&'a MetadataValue),
    Array(usize),
    Object(Vec<&'a String>),
}

enum Piece<'a> {
    Text(String),
    Value(&'a MetadataValue),
}

impl MetadataValue {
    fn leaf_copy(&self) -> MetadataValue {
        match self {
            Self::Null | Self::Metadata(_) | Self::Array(_) => Self::Null,
            Self::Boolean(v) => Self::Boolean(*v),
            Self::Long(v) => Self::Long(*v),
            Self::Double(v) => Self::Double(*v),
            Self::String(v) => Self::String(v.clone()),
        }
    }

    fn take_children(&mut self, into: &mut Vec<MetadataValue>) {
        match self {
            Self::Metadata(Metadata(map)) => into.extend(std::mem::take(map).into_values()),
            Self::Array(items) => into.append(items),
            Self::Null | Self::Boolean(_) | Self::Long(_) | Self::Double(_) | Self::String(_) => {}
        }
    }

    fn nested(&self) -> bool {
        match self {
            Self::Metadata(Metadata(map)) => !map.is_empty(),
            Self::Array(items) => !items.is_empty(),
            Self::Null | Self::Boolean(_) | Self::Long(_) | Self::Double(_) | Self::String(_) => {
                false
            }
        }
    }
}

impl Clone for MetadataValue {
    fn clone(&self) -> Self {
        let mut steps = vec![Step::Visit(self)];
        let mut built: Vec<MetadataValue> = Vec::new();
        while let Some(step) = steps.pop() {
            match step {
                Step::Visit(Self::Array(items)) => {
                    steps.push(Step::Array(items.len()));
                    steps.extend(items.iter().rev().map(Step::Visit));
                }
                Step::Visit(Self::Metadata(Metadata(map))) => {
                    steps.push(Step::Object(map.keys().collect()));
                    steps.extend(map.values().rev().map(Step::Visit));
                }
                Step::Visit(leaf) => built.push(leaf.leaf_copy()),
                Step::Array(count) => {
                    let items = built.split_off(built.len().saturating_sub(count));
                    built.push(Self::Array(items));
                }
                Step::Object(keys) => {
                    let values = built.split_off(built.len().saturating_sub(keys.len()));
                    let map = keys.into_iter().cloned().zip(values).collect();
                    built.push(Self::Metadata(Metadata(map)));
                }
            }
        }
        built.pop().unwrap_or(Self::Null)
    }
}

impl Drop for MetadataValue {
    fn drop(&mut self) {
        if !self.nested() {
            return;
        }
        let mut pending = Vec::new();
        self.take_children(&mut pending);
        while let Some(mut node) = pending.pop() {
            node.take_children(&mut pending);
        }
    }
}

fn leaf_equal(a: &MetadataValue, b: &MetadataValue) -> bool {
    match (a, b) {
        (MetadataValue::Null, MetadataValue::Null) => true,
        (MetadataValue::Boolean(x), MetadataValue::Boolean(y)) => x == y,
        (MetadataValue::Long(x), MetadataValue::Long(y)) => x == y,
        (MetadataValue::Double(x), MetadataValue::Double(y)) => x.to_bits() == y.to_bits(),
        (MetadataValue::String(x), MetadataValue::String(y)) => x == y,
        (
            MetadataValue::Null
            | MetadataValue::Boolean(_)
            | MetadataValue::Long(_)
            | MetadataValue::Double(_)
            | MetadataValue::String(_)
            | MetadataValue::Metadata(_)
            | MetadataValue::Array(_),
            _,
        ) => false,
    }
}

impl PartialEq for MetadataValue {
    fn eq(&self, other: &Self) -> bool {
        let mut pending = vec![(self, other)];
        while let Some(pair) = pending.pop() {
            let equal = match pair {
                (Self::Array(x), Self::Array(y)) => {
                    pending.extend(x.iter().zip(y));
                    x.len() == y.len()
                }
                (Self::Metadata(Metadata(x)), Self::Metadata(Metadata(y))) => {
                    pending.extend(x.values().zip(y.values()));
                    x.len() == y.len() && x.keys().eq(y.keys())
                }
                (left, right) => leaf_equal(left, right),
            };
            if !equal {
                return false;
            }
        }
        true
    }
}

fn leaf_text(value: &MetadataValue) -> String {
    match value {
        MetadataValue::Null | MetadataValue::Metadata(_) | MetadataValue::Array(_) => {
            "null".to_string()
        }
        MetadataValue::Boolean(v) => v.to_string(),
        MetadataValue::Long(v) => v.to_string(),
        MetadataValue::Double(v) => v.to_string(),
        MetadataValue::String(v) => format!("{v:?}"),
    }
}

impl fmt::Debug for MetadataValue {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut text = String::new();
        let mut stack = vec![Piece::Value(self)];
        while let Some(piece) = stack.pop() {
            match piece {
                Piece::Text(part) => text.push_str(&part),
                Piece::Value(Self::Array(items)) => {
                    let mut parts = vec![Piece::Text("[".to_string())];
                    for (index, item) in items.iter().enumerate() {
                        if index > 0 {
                            parts.push(Piece::Text(",".to_string()));
                        }
                        parts.push(Piece::Value(item));
                    }
                    parts.push(Piece::Text("]".to_string()));
                    stack.extend(parts.into_iter().rev());
                }
                Piece::Value(Self::Metadata(Metadata(map))) => {
                    let mut parts = vec![Piece::Text("{".to_string())];
                    for (index, (key, item)) in map.iter().enumerate() {
                        let mut label = String::new();
                        if index > 0 {
                            label.push(',');
                        }
                        let _ = write!(label, "{key:?}:");
                        parts.push(Piece::Text(label));
                        parts.push(Piece::Value(item));
                    }
                    parts.push(Piece::Text("}".to_string()));
                    stack.extend(parts.into_iter().rev());
                }
                Piece::Value(leaf) => text.push_str(&leaf_text(leaf)),
            }
        }
        formatter.write_str(&text)
    }
}
