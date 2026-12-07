use repark_error::Error;
use repark_plan_logical::{Ids, Scan, ScanColumn, ScanSource, TableRef};
use repark_types::{DataType, Field};

use crate::describe::TableDescription;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Read {
    Field(u32),
    Metadata(u32),
    RowId,
}

pub const ROW_ID_LABEL: &str = "_row_id";

impl TableDescription {
    #[must_use]
    pub fn table_ref(&self) -> TableRef {
        TableRef {
            catalog: self.name.catalog.clone(),
            name: self.name.identifier.parts(),
            schema: self.schema.clone(),
            metadata: self.metadata.clone(),
            snapshot: self.version.snapshot,
            selector: self.version.selector.clone(),
        }
    }

    #[must_use]
    pub fn row_id_type(&self) -> Option<DataType> {
        let row_id = self.row_id.as_ref()?;
        let mut fields = Vec::with_capacity(row_id.columns.len());
        for column in &row_id.columns {
            let field = self.metadata.fields().get(usize::try_from(*column).ok()?)?;
            let mut part = Field::new(field.name(), field.data_type().clone(), field.nullable());
            if let Some(id) = field.id() {
                part = part.with_id(id);
            }
            fields.push(part);
        }
        Some(DataType::Struct(fields))
    }

    pub fn scan(&self, ids: &mut Ids, reads: &[Read]) -> Result<Scan, Error> {
        let table = self.table_ref();
        let mut columns = Vec::with_capacity(reads.len());
        for read in reads {
            let (field, source) = match read {
                Read::Field(ordinal) => (table.field(*ordinal), ScanSource::Field(*ordinal)),
                Read::Metadata(ordinal) => (
                    table.metadata_field(*ordinal),
                    ScanSource::Metadata(*ordinal),
                ),
                Read::RowId => {
                    let data_type = self.row_id_type().ok_or_else(|| {
                        Error::internal(format!(
                            "{} has no row identifier to read",
                            self.name.quoted()
                        ))
                    })?;
                    columns.push(ScanColumn {
                        column: ids.column(ROW_ID_LABEL, data_type, false),
                        source: ScanSource::RowId,
                    });
                    continue;
                }
            };
            let field = field.ok_or_else(|| {
                Error::internal(format!("{} has no column for {read:?}", self.name.quoted()))
            })?;
            columns.push(ScanColumn {
                column: ids.column(field.name(), field.data_type().clone(), field.nullable()),
                source,
            });
        }
        Ok(Scan { table, columns })
    }

    pub fn scan_all(&self, ids: &mut Ids) -> Result<Scan, Error> {
        let mut reads: Vec<Read> = (0..self.schema.fields().len())
            .filter_map(|at| u32::try_from(at).ok().map(Read::Field))
            .collect();
        reads.extend(
            (0..self.metadata.fields().len())
                .filter_map(|at| u32::try_from(at).ok().map(Read::Metadata)),
        );
        if self.row_id.is_some() {
            reads.push(Read::RowId);
        }
        self.scan(ids, &reads)
    }
}

#[cfg(test)]
mod tests;
