use std::collections::BTreeMap;
use std::sync::Arc;

use repark_error::Error;

use crate::logical::DataType;

mod tree;

pub const COMMENT_KEY: &str = "comment";

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct FieldId(i32);

impl FieldId {
    #[must_use]
    pub fn new(id: i32) -> Self {
        Self(id)
    }

    #[must_use]
    pub fn get(self) -> i32 {
        self.0
    }
}

pub enum MetadataValue {
    Null,
    Boolean(bool),
    Long(i64),
    Double(f64),
    String(String),
    Metadata(Metadata),
    Array(Vec<MetadataValue>),
}

impl Eq for MetadataValue {}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Metadata(pub(crate) BTreeMap<String, MetadataValue>);

impl Metadata {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    #[must_use]
    pub fn with(mut self, key: impl Into<String>, value: MetadataValue) -> Self {
        self.0.insert(key.into(), value);
        self
    }

    #[must_use]
    pub fn get(&self, key: &str) -> Option<&MetadataValue> {
        self.0.get(key)
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn iter(&self) -> impl Iterator<Item = (&String, &MetadataValue)> {
        self.0.iter()
    }

    #[must_use]
    pub fn without(mut self, key: &str) -> Self {
        self.0.remove(key);
        self
    }
}

#[derive(Debug, Clone)]
pub struct Field {
    name: String,
    data_type: Arc<DataType>,
    nullable: bool,
    metadata: Metadata,
    id: Option<FieldId>,
}

impl Field {
    #[must_use]
    pub fn new(name: impl Into<String>, data_type: DataType, nullable: bool) -> Self {
        Self {
            name: name.into(),
            data_type: Arc::new(data_type),
            nullable,
            metadata: Metadata::new(),
            id: None,
        }
    }

    pub fn with_metadata(mut self, metadata: Metadata) -> Result<Self, Error> {
        let found = match metadata.get(COMMENT_KEY) {
            None | Some(MetadataValue::Null | MetadataValue::String(_)) => None,
            Some(MetadataValue::Boolean(_)) => Some("BOOLEAN"),
            Some(MetadataValue::Long(_)) => Some("BIGINT"),
            Some(MetadataValue::Double(_)) => Some("DOUBLE"),
            Some(MetadataValue::Metadata(_)) => Some("METADATA"),
            Some(MetadataValue::Array(_)) => Some("ARRAY"),
        };
        if let Some(found) = found {
            return Err(crate::failure::mismatch("STRING", found));
        }
        self.metadata = metadata;
        Ok(self)
    }

    #[must_use]
    pub fn with_metadata_of(mut self, field: &Field) -> Self {
        self.metadata = field.metadata.clone();
        self
    }

    #[must_use]
    pub fn with_comment(mut self, comment: impl Into<String>) -> Self {
        self.metadata = self
            .metadata
            .with(COMMENT_KEY, MetadataValue::String(comment.into()));
        self
    }

    #[must_use]
    pub fn with_id(mut self, id: FieldId) -> Self {
        self.id = Some(id);
        self
    }

    pub(crate) fn shared_type(&self) -> &Arc<DataType> {
        &self.data_type
    }

    pub(crate) fn take_type(&mut self) -> Arc<DataType> {
        std::mem::replace(&mut self.data_type, DataType::placeholder())
    }

    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    #[must_use]
    pub fn data_type(&self) -> &DataType {
        &self.data_type
    }

    #[must_use]
    pub fn nullable(&self) -> bool {
        self.nullable
    }

    #[must_use]
    pub fn metadata(&self) -> &Metadata {
        &self.metadata
    }

    #[must_use]
    pub fn id(&self) -> Option<FieldId> {
        self.id
    }

    #[must_use]
    pub fn comment(&self) -> Option<&str> {
        match self.metadata.get(COMMENT_KEY) {
            Some(MetadataValue::String(text)) => Some(text.as_str()),
            Some(
                MetadataValue::Null
                | MetadataValue::Boolean(_)
                | MetadataValue::Long(_)
                | MetadataValue::Double(_)
                | MetadataValue::Metadata(_)
                | MetadataValue::Array(_),
            )
            | None => None,
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct Schema {
    fields: Vec<Field>,
}

impl Schema {
    #[must_use]
    pub fn new(fields: Vec<Field>) -> Self {
        Self { fields }
    }

    #[must_use]
    pub fn fields(&self) -> &[Field] {
        &self.fields
    }

    #[must_use]
    pub fn into_fields(self) -> Vec<Field> {
        self.fields
    }

    #[must_use]
    pub fn to_struct(&self) -> DataType {
        DataType::Struct(self.fields.clone())
    }

    #[must_use]
    pub fn field_by_id(&self, id: FieldId) -> Option<&Field> {
        self.fields.iter().find(|f| f.id == Some(id))
    }
}

#[cfg(test)]
mod tests;
