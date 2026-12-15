use std::collections::BTreeSet;

use repark_error::Error;
use repark_plan_logical::{CatalogRef, Selector};
use repark_types::{DataType, Field, Schema};

use crate::capability::Capability;
use crate::describe::{
    PartitionField, Relation, SortField, TableDescription, Transform, ViewDescription, ViewKind,
};

pub(crate) fn invalid(what: &str, detail: &str) -> Error {
    Error::internal(format!("the description of {what} is invalid: {detail}"))
}

impl Relation {
    pub fn check(&self) -> Result<(), Error> {
        match self {
            Relation::Table(table) => table.check(),
            Relation::View(view) => view.check(),
        }
    }
}

impl TableDescription {
    pub fn check(&self) -> Result<(), Error> {
        let what = self.name.quoted();
        let fail = |detail: &str| Err(invalid(&what, detail));
        if self.name.identifier.name.is_empty() {
            return fail("the name is empty");
        }
        if self.identity.is_empty() {
            return fail("the identity is empty");
        }
        if let Some(id) = repeated_field_id(&[&self.schema, &self.metadata]) {
            return fail(&format!("the field id {id} is used twice"));
        }
        if let Some(row_id) = &self.row_id {
            let count = self.metadata.fields().len();
            let mut seen = BTreeSet::new();
            if row_id.columns.is_empty() {
                return fail("the row identifier has no column");
            }
            for column in &row_id.columns {
                if usize::try_from(*column).map_or(true, |at| at >= count) || !seen.insert(column) {
                    return fail(&format!(
                        "the row identifier names metadata column {column} of {count}, or names it twice"
                    ));
                }
            }
        } else if self.capabilities.changes_rows() {
            return fail("a row change is declared without a row identifier");
        }
        for field in &self.partitioning {
            check_partition(&self.schema, field).map_err(|detail| invalid(&what, &detail))?;
        }
        for field in &self.sort_order {
            check_sort(&self.schema, field).map_err(|detail| invalid(&what, &detail))?;
        }
        self.check_version()
            .map_err(|detail| invalid(&what, &detail))
    }

    fn check_version(&self) -> Result<(), String> {
        let needs = match &self.version.selector {
            Selector::Current => None,
            Selector::Snapshot(id) => {
                if self.version.snapshot != Some(*id) {
                    return Err(format!(
                        "the snapshot selector {id} reads snapshot {:?}",
                        self.version.snapshot
                    ));
                }
                Some(Capability::TimeTravel)
            }
            Selector::Timestamp(_) | Selector::Version(_) => Some(Capability::TimeTravel),
            Selector::Branch(_) => Some(Capability::Branches),
            Selector::Tag(_) => Some(Capability::Tags),
        };
        match needs {
            Some(capability) if !self.capabilities.supports(capability) => Err(format!(
                "the version {:?} needs the capability {capability:?}",
                self.version.selector
            )),
            Some(_) | None => Ok(()),
        }
    }
}

impl ViewDescription {
    pub fn check(&self) -> Result<(), Error> {
        let what = self.name.quoted();
        let fail = |detail: &str| Err(invalid(&what, detail));
        if self.name.identifier.name.is_empty() {
            return fail("the name is empty");
        }
        if self.text.trim().is_empty() {
            return fail("the text is empty");
        }
        if self.query_columns.len() != self.columns.fields().len() {
            return fail("the query's columns and the declared columns differ in number");
        }
        let session = matches!(self.name.catalog, CatalogRef::Session);
        let fits = match self.kind {
            ViewKind::Permanent => !session && self.temporaries.is_empty(),
            ViewKind::Temporary => session && self.name.identifier.namespace.is_empty(),
            ViewKind::GlobalTemporary => session && self.name.identifier.namespace.len() == 1,
        };
        if !fits {
            return fail(&format!(
                "a {:?} view cannot have this name or refer to temporary views",
                self.kind
            ));
        }
        Ok(())
    }
}

fn repeated_field_id(schemas: &[&Schema]) -> Option<i32> {
    let mut seen = BTreeSet::new();
    let mut fields: Vec<&Field> = schemas
        .iter()
        .flat_map(|schema| schema.fields().iter())
        .collect();
    let mut types: Vec<&DataType> = Vec::new();
    loop {
        if let Some(field) = fields.pop() {
            if let Some(id) = field.id()
                && !seen.insert(id.get())
            {
                return Some(id.get());
            }
            types.push(field.data_type());
            continue;
        }
        let data_type = types.pop()?;
        push_children(data_type, &mut fields, &mut types);
    }
}

fn push_children<'a>(
    data_type: &'a DataType,
    fields: &mut Vec<&'a Field>,
    types: &mut Vec<&'a DataType>,
) {
    match data_type {
        DataType::Struct(children) => fields.extend(children.iter()),
        DataType::Array { element, .. } => types.push(element),
        DataType::Map { key, value, .. } => {
            types.push(key);
            types.push(value);
        }
        DataType::Null
        | DataType::Boolean
        | DataType::Byte
        | DataType::Short
        | DataType::Integer
        | DataType::Long
        | DataType::Float
        | DataType::Double
        | DataType::Decimal(_)
        | DataType::String(_)
        | DataType::Char(_)
        | DataType::Varchar(_)
        | DataType::Binary
        | DataType::Date
        | DataType::Timestamp
        | DataType::TimestampNtz
        | DataType::TimestampNs
        | DataType::TimestampTzNs
        | DataType::Time(_)
        | DataType::CalendarInterval
        | DataType::YearMonthInterval(_)
        | DataType::DayTimeInterval(_)
        | DataType::Variant
        | DataType::Geometry(_)
        | DataType::Geography(_) => {}
    }
}

pub(crate) fn field_at<'a>(schema: &'a Schema, path: &[u32]) -> Option<&'a Field> {
    let (first, rest) = path.split_first()?;
    let mut field = schema.fields().get(usize::try_from(*first).ok()?)?;
    for step in rest {
        let DataType::Struct(children) = field.data_type() else {
            return None;
        };
        field = children.get(usize::try_from(*step).ok()?)?;
    }
    Some(field)
}

fn check_transform(transform: Transform) -> Result<(), String> {
    match transform {
        Transform::Bucket(0) | Transform::Truncate(0) => {
            Err(format!("the transform {transform:?} has width 0"))
        }
        Transform::Identity
        | Transform::Bucket(_)
        | Transform::Truncate(_)
        | Transform::Year
        | Transform::Month
        | Transform::Day
        | Transform::Hour
        | Transform::Void => Ok(()),
    }
}

fn check_partition(schema: &Schema, field: &PartitionField) -> Result<(), String> {
    if field_at(schema, &field.source).is_none() {
        return Err(format!(
            "the partition field {:?} reads {:?}, which the schema does not have",
            field.name, field.source
        ));
    }
    check_transform(field.transform)
}

fn check_sort(schema: &Schema, field: &SortField) -> Result<(), String> {
    if field_at(schema, &field.source).is_none() {
        return Err(format!(
            "the sort field reads {:?}, which the schema does not have",
            field.source
        ));
    }
    check_transform(field.transform)
}
