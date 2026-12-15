use crate::text::{Reader, Text, Token, Writer};
use crate::walk::{Visit, Walk};
use repark_error::Error;
use repark_error::stack::{At, Deep};
use repark_error::stack::{Depth, moved, moved_fmt};
use repark_types::{DataType, Field, Metadata};
use std::fmt;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ExtensionType {
    TimestampNs,
    TimestampTzNs,
}

repark_error::deep_leaf!(ExtensionType);

impl ExtensionType {
    #[must_use]
    pub fn data_type(self) -> DataType {
        match self {
            Self::TimestampNs => DataType::TimestampNs,
            Self::TimestampTzNs => DataType::TimestampTzNs,
        }
    }

    #[must_use]
    pub fn word(self) -> &'static str {
        match self {
            Self::TimestampNs => "timestamp_ns",
            Self::TimestampTzNs => "timestamp_tz_ns",
        }
    }
}

pub struct WrittenField {
    pub name: String,
    pub data_type: WrittenType,
    pub nullable: bool,
    pub metadata: Metadata,
}

repark_error::deep_struct!(WrittenField {
    name,
    data_type,
    nullable,
    metadata
});

enum Nested {
    Array {
        element: Box<WrittenType>,
        contains_null: bool,
    },
    Map {
        key: Box<WrittenType>,
        value: Box<WrittenType>,
        value_contains_null: bool,
    },
    Struct(Vec<WrittenField>),
}

repark_error::deep_enum!(Nested {
    Array { element, contains_null },
    Map { key, value, value_contains_null },
    Struct(fields),
});

pub struct NestedType(Nested);

impl Deep for NestedType {
    fn clone_at(&self, depth: Depth) -> Self {
        let Some(depth) = depth.next() else {
            return moved(|depth| self.clone_at(depth));
        };
        NestedType(self.0.clone_at(depth))
    }

    fn eq_at(&self, other: &Self, depth: Depth) -> bool {
        let Some(depth) = depth.next() else {
            return moved(|depth| self.eq_at(other, depth));
        };
        self.0.eq_at(&other.0, depth)
    }

    fn debug_at(&self, f: &mut fmt::Formatter<'_>, depth: Depth) -> fmt::Result {
        let Some(depth) = depth.next() else {
            return moved_fmt(f, &|f, depth| self.debug_at(f, depth));
        };
        f.debug_tuple("NestedType")
            .field(&At(&self.0, depth))
            .finish()
    }
}

repark_error::deep_entry!(NestedType);

#[derive(Debug, Clone, Copy)]
pub enum NestedView<'a> {
    Array {
        element: &'a WrittenType,
        contains_null: bool,
    },
    Map {
        key: &'a WrittenType,
        value: &'a WrittenType,
        value_contains_null: bool,
    },
    Struct(&'a [WrittenField]),
}

impl NestedType {
    #[must_use]
    pub fn view(&self) -> NestedView<'_> {
        match &self.0 {
            Nested::Array {
                element,
                contains_null,
            } => NestedView::Array {
                element,
                contains_null: *contains_null,
            },
            Nested::Map {
                key,
                value,
                value_contains_null,
            } => NestedView::Map {
                key,
                value,
                value_contains_null: *value_contains_null,
            },
            Nested::Struct(fields) => NestedView::Struct(fields),
        }
    }
}

pub enum WrittenType {
    Spark(DataType),
    Extension(ExtensionType),
    Nested(NestedType),
}

repark_error::deep_enum!(WrittenType {
    Spark(data_type),
    Extension(extension),
    Nested(nested),
});

impl WrittenType {
    #[must_use]
    pub fn array(element: WrittenType, contains_null: bool) -> Self {
        match element {
            Self::Spark(data_type) => Self::Spark(DataType::array(data_type, contains_null)),
            Self::Extension(_) | Self::Nested(_) => Self::Nested(NestedType(Nested::Array {
                element: Box::new(element),
                contains_null,
            })),
        }
    }

    #[must_use]
    pub fn map(key: WrittenType, value: WrittenType, value_contains_null: bool) -> Self {
        match (key, value) {
            (Self::Spark(key), Self::Spark(value)) => {
                Self::Spark(DataType::map(key, value, value_contains_null))
            }
            (key, value) => Self::Nested(NestedType(Nested::Map {
                key: Box::new(key),
                value: Box::new(value),
                value_contains_null,
            })),
        }
    }

    pub fn structure(fields: Vec<WrittenField>) -> Result<Self, Error> {
        if fields
            .iter()
            .all(|field| matches!(field.data_type, Self::Spark(_)))
        {
            let spark = fields
                .into_iter()
                .filter_map(|field| match field.data_type {
                    Self::Spark(data_type) => Some(
                        Field::new(field.name, data_type, field.nullable)
                            .with_metadata(field.metadata),
                    ),
                    Self::Extension(_) | Self::Nested(_) => None,
                })
                .collect::<Result<Vec<Field>, Error>>()?;
            return Ok(Self::Spark(DataType::Struct(spark)));
        }
        Ok(Self::Nested(NestedType(Nested::Struct(fields))))
    }

    #[must_use]
    pub fn has_extension(&self) -> bool {
        !matches!(self, Self::Spark(_))
    }
}

fn write_field(w: &mut Writer, field: &WrittenField) {
    w.open("field");
    w.string(&field.name);
    field.data_type.write(w);
    field.nullable.write(w);
    if !field.metadata.is_empty() {
        w.field("metadata");
        field.metadata.write(w);
    }
    w.close();
}

fn read_field(r: &mut Reader) -> Result<(WrittenField, Option<i32>), Error> {
    r.open("field")?;
    let name = r.string()?;
    let data_type = WrittenType::read(r)?;
    let nullable = bool::read(r)?;
    let mut metadata = Metadata::new();
    let mut id = None;
    if matches!(r.peek(), Some(Token::Atom(atom)) if atom == ":metadata") {
        r.field("metadata")?;
        metadata = Metadata::read(r)?;
    }
    if matches!(r.peek(), Some(Token::Atom(atom)) if atom == ":id") {
        r.field("id")?;
        id = Some(i32::read(r)?);
    }
    r.close()?;
    let field = WrittenField {
        name,
        data_type,
        nullable,
        metadata,
    };
    Ok((field, id))
}

impl Text for WrittenType {
    const MAX_DEPTH: usize = crate::text::MAX_PLAN_DEPTH;

    fn write(&self, w: &mut Writer) {
        if w.is_cut() {
            return;
        }
        match self {
            Self::Spark(data_type) => data_type.write(w),
            Self::Extension(extension) => w.atom(extension.word()),
            Self::Nested(nested) => match &nested.0 {
                Nested::Array {
                    element,
                    contains_null,
                } => {
                    w.open("array");
                    element.write(w);
                    contains_null.write(w);
                    w.close();
                }
                Nested::Map {
                    key,
                    value,
                    value_contains_null,
                } => {
                    w.open("map");
                    key.write(w);
                    value.write(w);
                    value_contains_null.write(w);
                    w.close();
                }
                Nested::Struct(fields) => {
                    w.open("struct");
                    for field in fields {
                        write_field(w, field);
                    }
                    w.close();
                }
            },
        }
    }

    fn read(r: &mut Reader) -> Result<Self, Error> {
        if let Some(Token::Atom(atom)) = r.peek() {
            let extension = match atom.as_str() {
                "timestamp_ns" => Some(ExtensionType::TimestampNs),
                "timestamp_tz_ns" => Some(ExtensionType::TimestampTzNs),
                _other => None,
            };
            if let Some(extension) = extension {
                r.atom()?;
                return Ok(Self::Extension(extension));
            }
            return DataType::read(r).map(Self::Spark);
        }
        let tag = r.peek_tag().unwrap_or_default();
        match tag.as_str() {
            "array" => {
                r.open("array")?;
                let element = Self::read(r)?;
                let contains_null = bool::read(r)?;
                r.close()?;
                Ok(Self::array(element, contains_null))
            }
            "map" => {
                r.open("map")?;
                let key = Self::read(r)?;
                let value = Self::read(r)?;
                let value_contains_null = bool::read(r)?;
                r.close()?;
                Ok(Self::map(key, value, value_contains_null))
            }
            "struct" => read_struct(r),
            _other => DataType::read(r).map(Self::Spark),
        }
    }
}

fn read_struct(r: &mut Reader) -> Result<WrittenType, Error> {
    r.open("struct")?;
    let mut fields = Vec::new();
    let mut ids = Vec::new();
    while matches!(r.peek(), Some(Token::Open)) {
        let (field, id) = read_field(r)?;
        fields.push(field);
        ids.push(id);
    }
    r.close()?;
    let read = WrittenType::structure(fields).map_err(|e| r.error(&e.message()))?;
    match read {
        WrittenType::Spark(spark) => {
            let DataType::Struct(fields) = &spark else {
                return Err(r.error("a struct type read as another type"));
            };
            let fields = fields
                .iter()
                .cloned()
                .zip(ids)
                .map(|(field, id)| match id {
                    Some(id) => field.with_id(repark_types::FieldId::new(id)),
                    None => field,
                })
                .collect();
            Ok(WrittenType::Spark(DataType::Struct(fields)))
        }
        WrittenType::Extension(_) => Err(r.error("a struct type read as another type")),
        WrittenType::Nested(nested) => {
            if ids.iter().any(Option::is_some) {
                return Err(r.error("a field id on a struct that holds an extension type"));
            }
            Ok(WrittenType::Nested(nested))
        }
    }
}

impl Walk for WrittenType {
    fn step<'a>(&'a self, _f: &mut dyn FnMut(Visit<'a>), _pending: &mut Vec<&'a dyn Walk>) {}
}

#[cfg(test)]
mod tests;
