#![deny(clippy::wildcard_enum_match_arm)]
#![allow(clippy::missing_errors_doc, clippy::missing_panics_doc)]

mod capability;
mod check;
mod describe;
mod load;
mod loaded;
mod lookup;
mod name;
mod scan;
mod stored;

pub use capability::{Capabilities, Capability, RowChange, RowMode};
pub use describe::{
    PartitionField, Relation, RowIdentifier, SortField, TableDescription, TimeTravel, Transform,
    Version, ViewDescription, ViewKind,
};
pub use load::{Answer, Catalog, Pending, Request};
pub use loaded::Descriptions;
pub use lookup::{
    Context, Reference, RelationLookup, Temporaries, find_temporary, namespace_request,
    relation_request, schema_not_found, table_or_view_not_found, time_travel_unsupported,
};
pub use name::{Identifier, RelationName, quoted};
pub use scan::{ROW_ID_LABEL, Read};
