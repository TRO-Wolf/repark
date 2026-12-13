use std::collections::BTreeMap;

use repark_plan_logical::Selector;
use repark_types::Schema;

use crate::capability::{Capabilities, Capability};
use crate::name::RelationName;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum TimeTravel {
    Version(String),
    Timestamp(i64),
}

#[derive(Clone, Debug, PartialEq)]
pub struct Version {
    pub selector: Selector,
    pub snapshot: Option<i64>,
}

impl Version {
    #[must_use]
    pub fn current(snapshot: Option<i64>) -> Version {
        Version {
            selector: Selector::Current,
            snapshot,
        }
    }

    #[must_use]
    pub fn answering(travel: &TimeTravel) -> Version {
        Version {
            selector: match travel {
                TimeTravel::Version(version) => Selector::Version(version.clone()),
                TimeTravel::Timestamp(at) => Selector::Timestamp(*at),
            },
            snapshot: None,
        }
    }

    #[must_use]
    pub fn answers(&self, travel: &TimeTravel) -> bool {
        match (travel, &self.selector) {
            (TimeTravel::Timestamp(wanted), Selector::Timestamp(found)) => wanted == found,
            (TimeTravel::Version(wanted), Selector::Snapshot(found)) => {
                wanted.parse::<i64>().ok() == Some(*found)
            }
            (
                TimeTravel::Version(wanted),
                Selector::Branch(found) | Selector::Tag(found) | Selector::Version(found),
            ) => wanted == found,
            (
                TimeTravel::Timestamp(_),
                Selector::Current
                | Selector::Snapshot(_)
                | Selector::Branch(_)
                | Selector::Tag(_)
                | Selector::Version(_),
            )
            | (TimeTravel::Version(_), Selector::Current | Selector::Timestamp(_)) => false,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Transform {
    Identity,
    Bucket(u32),
    Truncate(u32),
    Year,
    Month,
    Day,
    Hour,
    Void,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PartitionField {
    pub source: Vec<u32>,
    pub transform: Transform,
    pub name: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SortField {
    pub source: Vec<u32>,
    pub transform: Transform,
    pub ascending: bool,
    pub nulls_first: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RowIdentifier {
    pub columns: Vec<u32>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct TableDescription {
    pub name: RelationName,
    pub identity: String,
    pub schema: Schema,
    pub metadata: Schema,
    pub row_id: Option<RowIdentifier>,
    pub partitioning: Vec<PartitionField>,
    pub sort_order: Vec<SortField>,
    pub properties: BTreeMap<String, String>,
    pub version: Version,
    pub capabilities: Capabilities,
}

impl TableDescription {
    #[must_use]
    pub fn new(name: RelationName, identity: &str, schema: Schema) -> TableDescription {
        TableDescription {
            name,
            identity: identity.to_string(),
            schema,
            metadata: Schema::default(),
            row_id: None,
            partitioning: Vec::new(),
            sort_order: Vec::new(),
            properties: BTreeMap::new(),
            version: Version::current(None),
            capabilities: Capabilities::default(),
        }
    }

    #[must_use]
    pub fn supports(&self, capability: Capability) -> bool {
        self.capabilities.supports(capability)
    }

    #[must_use]
    pub fn same_table(&self, other: &TableDescription) -> bool {
        self.name == other.name && self.identity == other.identity
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ViewKind {
    Permanent,
    Temporary,
    GlobalTemporary,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ViewDescription {
    pub name: RelationName,
    pub kind: ViewKind,
    pub text: String,
    pub catalog: String,
    pub namespace: Vec<String>,
    pub settings: BTreeMap<String, String>,
    pub columns: Schema,
    pub query_columns: Vec<String>,
    pub temporaries: Vec<Vec<String>>,
    pub properties: BTreeMap<String, String>,
}

impl ViewDescription {
    #[must_use]
    pub fn new(
        name: RelationName,
        kind: ViewKind,
        text: &str,
        created_in: (&str, &[&str]),
        columns: Schema,
    ) -> ViewDescription {
        let query_columns = columns
            .fields()
            .iter()
            .map(|field| field.name().to_string())
            .collect();
        ViewDescription {
            name,
            kind,
            text: text.to_string(),
            catalog: created_in.0.to_string(),
            namespace: created_in
                .1
                .iter()
                .map(|part| (*part).to_string())
                .collect(),
            settings: BTreeMap::new(),
            columns,
            query_columns,
            temporaries: Vec::new(),
            properties: BTreeMap::new(),
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum Relation {
    Table(TableDescription),
    View(ViewDescription),
}

impl Relation {
    #[must_use]
    pub fn name(&self) -> &RelationName {
        match self {
            Relation::Table(table) => &table.name,
            Relation::View(view) => &view.name,
        }
    }

    #[must_use]
    pub fn table(&self) -> Option<&TableDescription> {
        match self {
            Relation::Table(table) => Some(table),
            Relation::View(_) => None,
        }
    }

    #[must_use]
    pub fn view(&self) -> Option<&ViewDescription> {
        match self {
            Relation::View(view) => Some(view),
            Relation::Table(_) => None,
        }
    }
}

#[cfg(test)]
pub(crate) mod tests;
