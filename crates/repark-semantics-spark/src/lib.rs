#![deny(clippy::wildcard_enum_match_arm)]
#![allow(clippy::missing_errors_doc, clippy::missing_panics_doc)]

mod casts;
mod class;
mod coercion;
mod collation;
mod common;
mod dialect;
mod identifiers;
mod names;
mod operators;
mod output;
mod types;

pub use casts::{
    CAST_ROWS, CastRow, Context, Forced, NULL_ROWS, NullRow, When, can_cast, can_fail,
    force_nullable, up_cast,
};
pub use class::{Class, class_of};
pub use coercion::{EXPECTS, SparkCoercion, implicit_type};
pub use collation::{COLLATING, CollatingRow};
pub use common::{Width, tightest, wider, wider_common};
pub use dialect::Spark;
pub use identifiers::SparkIdentifiers;
pub use names::{Answer, Cited, NameTable, QualifierRow, SPARK_NAMES, StepRow};
pub use operators::{
    LITERAL_FUNCTIONS, LiteralRow, OPERATORS, OperatorRow, SparkOperators, Style, declarations,
    style_of,
};
pub use output::{OUTPUT_CELLS, SPELLINGS, SparkOutputNames, Spelling};
pub use types::SparkTypes;
