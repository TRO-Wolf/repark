mod kind;
mod meta;
mod value;

use repark_error::Error;
use repark_error::text::{Reader, Text, Writer};

use crate::collate::Collation;
use crate::columns::{Field, Schema};

fn invalid(r: &Reader, what: &str, cause: Error) -> Error {
    r.error(&format!("invalid {what}: {}", cause.message()))
        .with_cause(cause)
}

impl Text for Collation {
    fn write(&self, w: &mut Writer) {
        w.string(&self.name());
    }

    fn read(r: &mut Reader) -> Result<Self, Error> {
        let name = r.string()?;
        let collation = Collation::from_name(&name).map_err(|e| invalid(r, "collation", e))?;
        if collation.name() != name {
            return Err(r.error(&format!("collation {name} is written {}", collation.name())));
        }
        Ok(collation)
    }
}

impl Text for Schema {
    fn write(&self, w: &mut Writer) {
        w.open_list();
        for field in self.fields() {
            field.write(w);
        }
        w.close();
    }

    fn read(r: &mut Reader) -> Result<Self, Error> {
        Vec::<Field>::read(r).map(Schema::new)
    }
}

repark_error::deep_leaf!(
    crate::logical::DataType,
    crate::literal::Scalar,
    crate::columns::Metadata,
    crate::columns::MetadataValue,
    Field,
    Schema,
    Collation,
);

#[cfg(test)]
mod tests;
