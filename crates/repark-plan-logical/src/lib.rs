#![deny(clippy::wildcard_enum_match_arm)]
#![allow(clippy::missing_errors_doc, clippy::missing_panics_doc)]

mod build;
mod explain;
mod expr;
mod id;
mod invariant;
mod plan;
mod statement;
mod table;
mod text;
mod validate;
mod walk;

pub use explain::{Explain, explain};
pub use expr::{
    AggregateCall, Call, Case, Cast, CastKind, ElementAccess, Expr, ExprKind, FieldAccess, Frame,
    FrameBound, FrameUnit, Lambda, OuterReference, Quantifier, Reference, SortKey, Subquery,
    SubqueryKind, When, WindowCall, WindowFunction,
};
pub use id::{Column, ColumnId, Ids};
pub use invariant::Invariant;
pub use plan::{
    Aggregate, AggregateDef, Definition, DependentJoin, DependentKind, Filter, Generate, Grouping,
    Join, JoinKind, Limit, Plan, PlanKind, Project, ProjectItem, SetKind, SetOperation, Shown,
    Sort, Values, Window, WindowDef,
};
pub use statement::{
    Assignment, Delete, Insert, InsertMode, Merge, MergeAction, MergeClause, MergeWhen,
    OutputColumn, OutputShown, Query, Replace, Statement, StatementKind, Update,
};
pub use table::{CatalogRef, Scan, ScanColumn, ScanSource, Selector, TableRef};
pub use text::nesting;
pub use validate::validate;
pub use walk::{Node, walk};
