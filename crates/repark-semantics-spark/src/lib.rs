#![deny(clippy::wildcard_enum_match_arm)]
#![allow(clippy::missing_errors_doc, clippy::missing_panics_doc)]

mod dialect;
mod identifiers;
mod names;
mod operators;
mod output;

pub use dialect::Spark;
pub use identifiers::SparkIdentifiers;
pub use names::{Answer, Cited, NameTable, QualifierRow, SPARK_NAMES, StepRow};
pub use operators::SparkOperators;
pub use output::{OUTPUT_CELLS, SparkOutputNames};
