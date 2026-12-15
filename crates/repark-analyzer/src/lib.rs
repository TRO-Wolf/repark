#![deny(clippy::wildcard_enum_match_arm)]
#![allow(clippy::missing_errors_doc, clippy::missing_panics_doc)]

mod analyze;
mod between;
mod call;
mod change;
mod derived;
mod expr;
mod generate;
mod group;
mod inline;
mod join;
mod lambda;
mod lateral;
mod lookup;
mod metadata;
mod nanos;
mod output;
mod precedence;
mod prepass;
mod reach;
mod relation;
mod rules;
mod scope;
mod setop;
mod sort;
mod star;
mod structure;
mod subquery;
mod unsupported;
mod window;

pub use analyze::{Inputs, ViewBodies, analyze, analyze_reached};
pub use nanos::over_nanos;
pub use output::{CollationOrigin, OrderStyle, Shape, ShapeKind, ShapedOrder, Subqueried};
pub use prepass::{Refers, Written, refers, refers_in};
pub use relation::travel_of;
pub use repark_plan_logical::{FrameUnit, JoinKind};
pub use rules::{
    AggregateFilterRefusal, AggregateRules, AssignmentFault, Between, BoundText, Branches,
    Canonical, CastForm, ChangeRefusal, ChangeRules, Collating, CommonNames, Container, Dialect,
    Domain, EarlyCheck, Edge, FieldName, FixedFrame, FrameCheck, FrameFault, GeneratorPlace,
    GeneratorRefusal, GeneratorRules, GroupSource, HavingSource, Identifiers, Interpretation,
    JoinRules, JoinSide, KeyKind, LimitClause, LimitValue, LongQualifiers, Misplaced, NameRules,
    Naming, Nanos, Offending, OnFailure, Operand, Operators, OutputNames, Precedence,
    QualifierMatch, RelationKind, RelationRules, RelationSource, Replaced, Rewrite, Rules, Seat,
    SetOperation, SetOperator, SortRules, SortSource, Standing, StarTarget, Step, Strength,
    SubqueryForm, SubqueryPlace, SubqueryRefusal, SubqueryRules, TableFunction, TypeRules,
    Unranked, UsingKey, WindowArgument, WindowName, WindowPlace, WindowRefusal, WindowRules,
    WithinGroupRefusal, WithinGroupRole,
};
pub use scope::{Access, Entry, Scope, ScopeColumn, ScopeStack, Sees};
pub use unsupported::{Unsupported, not_supported_yet};
