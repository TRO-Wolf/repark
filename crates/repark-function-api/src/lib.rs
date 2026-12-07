#![deny(clippy::wildcard_enum_match_arm)]
#![allow(clippy::missing_errors_doc, clippy::missing_panics_doc)]

mod declaration;
mod expect;
mod failure;
mod id;
mod lookup;
mod mode;
mod rule;
mod signature;
mod stored;

pub use declaration::{
    AggregateShape, Declaration, Determinism, Failure, Frame, GeneratorShape, Kind, Parameter,
    Place, Properties, Signature, WindowShape, WithinGroup,
};
pub use expect::Expect;
pub use failure::{MAX_ARGUMENTS, ordinal, quoted_id, quoted_type};
pub use id::{FunctionId, MAX_NAME, Origin};
pub use lookup::{FunctionLookup, Resolved, Slot, Written};
pub use mode::{Facet, Mode, Setting, TimestampKind};
pub use rule::{
    Argument, Arguments, Bound, CallStyle, CallText, Coercion, Column, CommonKind, Conversion,
    Converted, DataRule, Fill, Linear, ListStyle, NamedRule, Nullable, Output, Refusal, ResolveFn,
    ResultType, RuleInput, Site, TypeRule, Variable, VariablesFn, unexpected_input, wrong_count,
};
pub use signature::ResolvedSignature;

pub const DOC_ROOT: &str = "https://spark.apache.org/docs/latest";
