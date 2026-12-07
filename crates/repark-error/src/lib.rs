#![deny(clippy::wildcard_enum_match_arm)]
#![allow(clippy::missing_errors_doc, clippy::missing_panics_doc)]

mod codec;
mod condition;
mod context;
mod error;
pub mod stack;
mod template;
pub mod text;

pub use condition::{Condition, Family};
pub use context::{Fragment, Position, QueryContext, Span, SqlObject};
pub use error::{Error, ParameterError};
