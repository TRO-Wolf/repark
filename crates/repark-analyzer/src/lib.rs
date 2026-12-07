#![deny(clippy::wildcard_enum_match_arm)]
#![allow(clippy::missing_errors_doc, clippy::missing_panics_doc)]

mod analyze;
mod call;
mod expr;
mod lookup;
mod output;
mod prepass;
mod reach;
mod relation;
mod rules;
mod scope;
mod star;
mod unsupported;

pub use analyze::{Inputs, ViewBodies, analyze};
pub use output::{Shape, ShapeKind};
pub use prepass::{Refers, Written, refers, refers_in};
pub use rules::{
    Container, Dialect, Identifiers, Interpretation, KeyKind, NameRules, Naming, OnFailure,
    Operators, OutputNames, QualifierMatch, RelationKind, StarTarget, Step,
};
pub use scope::{Access, Entry, Scope, ScopeColumn, ScopeStack, Sees};
pub use unsupported::{Unsupported, not_supported_yet};
