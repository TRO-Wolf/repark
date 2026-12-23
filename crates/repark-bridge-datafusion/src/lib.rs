#![deny(clippy::wildcard_enum_match_arm)]
#![allow(clippy::missing_errors_doc, clippy::missing_panics_doc)]

mod casts;
mod check;
mod combine;
mod declared;
mod depth;
mod exprs;
mod functions;
mod generate;
mod grouping;
mod left;
mod names;
mod planning;
mod rename;
mod rules;
mod subquery;
mod translate;
mod types;
mod window;

pub use check::{Class, Drift, Stage, joins_by_name};
pub use functions::Functions;
pub use names::{NAMINGS, Naming};
pub use rename::{Rename, rename_batch};
pub use repark_plan_logical::{ColumnId, Statement};
pub use rules::{
    GENERATOR_RULES, REMOVED_ANALYZER_RULES, analyzer, generator_rules, kept_analyzer_rules,
    planning_state,
};
pub use translate::Tables;

pub use planning::{
    ANALYSIS, Outcome, Planned, Report, TRANSLATION, bridge, bridge_named, bridge_then,
};
