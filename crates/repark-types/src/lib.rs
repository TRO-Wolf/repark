#![deny(clippy::wildcard_enum_match_arm)]
#![allow(clippy::missing_errors_doc, clippy::missing_panics_doc)]

mod collate;
mod columns;
mod compare;
mod failure;
mod fold;
pub mod keys;
mod literal;
mod logical;
mod print;
mod stored;
mod zone;

pub use collate::Collation;
pub use columns::{COMMENT_KEY, Field, FieldId, Metadata, MetadataValue, Schema};
pub use failure::MAX_NESTING;
pub use literal::{
    ArrayValue, CalendarIntervalValue, CharValue, DayTimeValue, DecimalValue, Equality, MapValue,
    Scalar, StructValue, TimeValue, YearMonthValue,
};
pub use logical::{
    CharLength, DEFAULT_DECIMAL, DEFAULT_TIME_PRECISION, DataType, DayTimeField, DayTimeRange,
    DecimalType, GEOGRAPHY_SRIDS, GEOMETRY_SRIDS, GeographySrid, GeometrySrid, MAX_CHAR_LENGTH,
    MAX_DECIMAL_PRECISION, MAX_TIME_PRECISION, TimePrecision, YearMonthField, YearMonthRange,
};
pub use print::{DEFAULT_MAX_TO_STRING_FIELDS, quote_if_needed};
pub use zone::{LocalOffsets, RegionRules, Resolved, SHORT_ZONE_IDS, Zone, ZoneName, ZoneRules};
