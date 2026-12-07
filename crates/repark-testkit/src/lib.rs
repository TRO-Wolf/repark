#![deny(clippy::wildcard_enum_match_arm)]
#![allow(clippy::missing_errors_doc, clippy::missing_panics_doc)]

pub mod catalog_lookup;
pub mod digest;
pub mod failure;
pub mod function_lookup;
pub mod golden;
pub mod plan_match;
pub mod source;
pub mod stored;
