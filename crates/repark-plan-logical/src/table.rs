use repark_types::{Field, Schema};

use crate::id::Column;

pub enum CatalogRef {
    Named(String),
    Session,
}

pub enum Selector {
    Current,
    Snapshot(i64),
    Timestamp(i64),
    Branch(String),
    Tag(String),
    Version(String),
}

pub struct TableRef {
    pub catalog: CatalogRef,
    pub name: Vec<String>,
    pub schema: Schema,
    pub metadata: Schema,
    pub snapshot: Option<i64>,
    pub selector: Selector,
}

pub enum ScanSource {
    Field(u32),
    Metadata(u32),
    RowId,
}

pub struct ScanColumn {
    pub column: Column,
    pub source: ScanSource,
}

pub struct Scan {
    pub table: TableRef,
    pub columns: Vec<ScanColumn>,
}

impl TableRef {
    #[must_use]
    pub fn field(&self, ordinal: u32) -> Option<&Field> {
        self.schema.fields().get(usize::try_from(ordinal).ok()?)
    }

    #[must_use]
    pub fn metadata_field(&self, ordinal: u32) -> Option<&Field> {
        self.metadata.fields().get(usize::try_from(ordinal).ok()?)
    }
}

impl Scan {
    pub fn row_ids(&self) -> impl Iterator<Item = &Column> {
        self.columns
            .iter()
            .filter(|scan_column| matches!(scan_column.source, ScanSource::RowId))
            .map(|scan_column| &scan_column.column)
    }
}

repark_error::deep_enum!(CatalogRef { Named(name), Session });
repark_error::deep_enum!(Selector {
    Current,
    Snapshot(value),
    Timestamp(value),
    Branch(name),
    Tag(name),
    Version(text),
});
repark_error::deep_struct!(TableRef {
    catalog,
    name,
    schema,
    metadata,
    snapshot,
    selector
});
repark_error::deep_enum!(ScanSource {
    Field(ordinal),
    Metadata(ordinal),
    RowId
});
repark_error::deep_struct!(ScanColumn { column, source });
repark_error::deep_struct!(Scan { table, columns });
