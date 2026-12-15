#![deny(clippy::wildcard_enum_match_arm)]
#![allow(clippy::missing_errors_doc, clippy::missing_panics_doc)]

mod aggregates;
mod casts;
mod changes;
mod class;
mod coercion;
mod collation;
mod common;
mod dialect;
mod fields;
mod generators;
mod identifiers;
mod joins;
mod names;
mod nanos;
mod operators;
mod output;
mod precedence;
mod relations;
mod settings;
mod sorts;
mod subqueries;
mod types;
mod windows;

pub use aggregates::{AggregateTable, GROUP_BY_ALIASES, GROUP_BY_ORDINAL, SPARK_AGGREGATES};
pub use casts::{
    CAST_ROWS, CastRow, Context, FAIL_ROWS, FailRow, Fails, Forced, NULL_ROWS, NullRow, When,
    can_cast, can_fail, fail_row, force_nullable, up_cast,
};
pub use changes::{SPARK_CHANGES, SparkChanges, refusal_parameters};
pub use class::{Class, class_of};
pub use coercion::{EXPECTS, SparkCoercion, implicit_type};
pub use collation::{COLLATING, CollatingRow};
pub use common::{Merge, Width, tightest, wider, wider_common};
pub use dialect::Spark;
pub use generators::{GeneratorTable, SPARK_GENERATORS};
pub use identifiers::SparkIdentifiers;
pub use joins::{JoinTable, SPARK_JOINS};
pub use names::{Answer, Cited, NameTable, QualifierRow, SPARK_NAMES, StepRow};
pub use nanos::{NULL_CARRIERS, nullable as nanos_nullable, refused as nanos_refused};
pub use operators::{
    BOOLEAN_EQUALITY, Beyond, BooleanRow, FAILING, FailingRow, LITERAL_FUNCTIONS, LITERAL_REWRITES,
    LiteralRow, OPERATORS, OperatorRow, RewriteRow, Round, SparkOperators, Style, UNIT_FORMS,
    declarations, failing_row, style_of,
};
pub use output::{
    OUTPUT_CELLS, SPELLINGS, SYNONYMS, SparkOutputNames, Spelling, Synonym, SynonymForm,
};
pub use precedence::{SPARK_PRECEDENCE, SparkPrecedence};
pub use relations::{RelationTable, SPARK_RELATIONS, spark_error};
pub use settings::{Modelled, SETTINGS, SettingRow};
pub use sorts::{ORDER_BY_ORDINAL, SPARK_SORTS, SortTable, Unsortable};
pub use subqueries::{InTypes, Placement, SPARK_SUBQUERIES, SubqueryTable};
pub use types::SparkTypes;
pub use windows::{SPARK_WINDOWS, WindowTable};
