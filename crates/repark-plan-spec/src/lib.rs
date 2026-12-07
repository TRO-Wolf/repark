#![deny(clippy::wildcard_enum_match_arm)]
#![allow(clippy::missing_errors_doc, clippy::missing_panics_doc)]

#[macro_use]
mod macros;
mod build;
mod check;
mod clause;
mod ddl;
mod deep;
mod expr;
mod name;
mod origin;
mod payload;
mod relation;
mod statement;
mod text;
mod walk;
mod written;

pub use check::check;
pub use clause::{
    Assignment, ColumnDef, ColumnPosition, Cte, MergeAction, MergeClause, MergeWhen, NamedValue,
    NamedWindow, NullOrder, PartitionValue, Property, SortDirection, SortItem,
};
pub use ddl::{
    AddPartition, AlterColumn, AlterNamespaceAction, AlterTableAction, AlterViewAction,
    AnalyzeColumns, ColumnChange, ConfigAction, CreateMode, DataAccess, DescribeTarget, DropObject,
    ExplainMode, FunctionBody, FunctionResource, FunctionReturns, FunctionScope, InsertMode,
    InsertTarget, ObjectKind, RefKind, RefreshTarget, SaveMode, SchemaBinding, ShowWhat, SqlBody,
    UseKind, ViewBody, ViewColumn, ViewKind, WriteBuckets, WriteDistribution, WriteTarget,
};
pub use expr::{
    BinaryOp, CallScope, CastMode, Expr, ExprKind, FrameBound, FrameKind, FunctionCode,
    GroupingKind, LikeKind, NullTreatment, Parameter, Quantifier, UnaryOp, WhenThen, WindowFrame,
    WindowSpec,
};
pub use name::Name;
pub use origin::{CallSite, Origin};
pub use payload::Payload;
pub use relation::{
    AsOfDirection, DataFormat, FilterClause, Fraction, JoinCondition, JoinKind, NaKind, Relation,
    RelationKind, Rename, RepartitionKeys, Replacement, SetOp, StatKind, StateInfo, TextFormat,
    TimeTravel,
};
pub use statement::{Statement, StatementKind};
pub use walk::{Visit, Walk};
pub use written::{ExtensionType, NestedType, NestedView, WrittenField, WrittenType};
