use std::sync::Arc;

use repark_error::{Condition, Error, Fragment, QueryContext};
use repark_plan_spec::Origin;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Unsupported {
    Statement(&'static str),
    RowChange(&'static str),
    ChangeForm(&'static str),
    Relation(&'static str),
    Join,
    LateralSubquery,
    Lateral(&'static str),
    Correlated(&'static str),
    Aggregate,
    GroupingSets(&'static str),
    Window,
    SetByName,
    RecursiveCte,
    Expansion,
    LimitValue,
    OrderBy,
    PartitionOrder,
    Limit,
    Generator,
    TimeTravel(&'static str),
    RelationOptions,
    Subquery,
    OuterReference,
    LateralReference,
    StackOuterCount,
    TableArgumentSubquery,
    Lambda,
    Expression(&'static str),
    GroupKey(&'static str),
    UnknownFunction(String),
    ArgumentCount(String, usize),
    CallForm(&'static str),
    Constructor(&'static str),
    FunctionKind(String),
    Conversion(String),
    InlineCall(String),
    OutputName(&'static str),
    MetadataColumn(String),
    MetadataTravel,
    MetadataAggregate,
    MetadataJoined,
    MetadataGroupingSets,
    MetadataUngrouped,
    ReservedName(String),
    UnresolvedMetadata(String),
    DataFrameReference,
    ArrayOfStructField,
    ViewSchema(String),
    ColumnAliases,
    LongQualifier,
    LateralAlias,
    LateralAliasIn(&'static str),
    SessionVariable(String),
    Setting(String),
    CharColumn,
    Condition(&'static str),
    Nesting,
    TimeExpressionDisabled,
    TimeRelation,
    Nanosecond(&'static str),
}

impl Unsupported {
    #[must_use]
    pub fn construct(&self) -> String {
        match self {
            Unsupported::Statement(kind) => format!("the statement {kind}"),
            Unsupported::RowChange(kind) => format!("the row change {kind}"),
            Unsupported::ChangeForm(form) => (*form).to_string(),
            Unsupported::Relation(kind) => format!("the relation {kind}"),
            Unsupported::Join => "a join".to_string(),
            Unsupported::LateralSubquery => "a LATERAL subquery".to_string(),
            Unsupported::Lateral(what) => format!("a LATERAL {what}"),
            Unsupported::Correlated(what) => format!("a scalar, EXISTS or IN {what}"),
            Unsupported::Aggregate => "GROUP BY or an aggregate".to_string(),
            Unsupported::GroupingSets(what) => format!("GROUPING SETS, ROLLUP or CUBE with {what}"),
            Unsupported::Window => "a window".to_string(),
            Unsupported::SetByName => "a set operation by name".to_string(),
            Unsupported::RecursiveCte => "a recursive common table expression".to_string(),
            Unsupported::LimitValue => "a LIMIT or OFFSET value that is no literal".to_string(),
            Unsupported::Expansion => {
                "common table expressions read more often than the binding budget".to_string()
            }
            Unsupported::OrderBy => "ORDER BY".to_string(),
            Unsupported::PartitionOrder => "SORT BY, DISTRIBUTE BY or CLUSTER BY".to_string(),
            Unsupported::Limit => "LIMIT or OFFSET".to_string(),
            Unsupported::Generator => "a generator".to_string(),
            Unsupported::TimeTravel(form) => format!("time travel {form}"),
            Unsupported::RelationOptions => "relation options".to_string(),
            Unsupported::Subquery => "a subquery".to_string(),
            Unsupported::OuterReference => "an outer reference".to_string(),
            Unsupported::LateralReference => {
                "a column of an earlier relation in a table function's argument".to_string()
            }
            Unsupported::StackOuterCount => "a stack count that is an outer reference".to_string(),
            Unsupported::TableArgumentSubquery => {
                "a scalar subquery in a table function's argument".to_string()
            }
            Unsupported::Lambda => "a lambda".to_string(),
            Unsupported::Expression(kind) => format!("the expression {kind}"),
            Unsupported::GroupKey(kind) => (*kind).to_string(),
            Unsupported::UnknownFunction(name) => {
                format!("the function {name}, which the function lookup does not hold")
            }
            Unsupported::ArgumentCount(name, count) => {
                format!(
                    "the function {name} with an argument count of {count}, which it does not take"
                )
            }
            Unsupported::CallForm(form) => format!("a call with {form}"),
            Unsupported::Constructor(what) => (*what).to_string(),
            Unsupported::FunctionKind(name) => format!("the non-scalar function {name}"),
            Unsupported::Conversion(what) => format!("a type conversion for {what}"),
            Unsupported::InlineCall(name) => {
                format!("the call {name} in an inline table, whose foldability is not declared")
            }
            Unsupported::OutputName(kind) => format!("the output name of {kind}"),
            Unsupported::MetadataColumn(name) => format!("the metadata column {name}"),
            Unsupported::MetadataTravel => {
                "a metadata column on a read by snapshot id or timestamp".to_string()
            }
            Unsupported::MetadataAggregate => {
                "an ungrouped min, max or count over a metadata column".to_string()
            }
            Unsupported::MetadataJoined => {
                "a metadata column after a USING or NATURAL join".to_string()
            }
            Unsupported::MetadataGroupingSets => {
                "a metadata column in an aggregate under GROUPING SETS, ROLLUP or CUBE".to_string()
            }
            Unsupported::MetadataUngrouped => {
                "an ungrouped metadata column in ORDER BY or HAVING over an aggregate".to_string()
            }
            Unsupported::ReservedName(name) => {
                format!("the column {name}, whose name an Iceberg metadata column reserves")
            }
            Unsupported::UnresolvedMetadata(name) => {
                format!("the unresolved metadata column {name}")
            }
            Unsupported::DataFrameReference => "a DataFrame column reference".to_string(),
            Unsupported::ArrayOfStructField => "a field of an array of structs".to_string(),
            Unsupported::ViewSchema(name) => format!("the view {name}, whose columns need a cast"),
            Unsupported::ColumnAliases => "a column alias list of another length".to_string(),
            Unsupported::LongQualifier => "a qualifier longer than the lookup order".to_string(),
            Unsupported::LateralAlias => "a lateral column alias".to_string(),
            Unsupported::LateralAliasIn(place) => format!("a lateral column alias {place}"),
            Unsupported::SessionVariable(name) => format!("the session variable {name}"),
            Unsupported::Setting(name) => format!("the setting {name}"),
            Unsupported::CharColumn => "a table with a CHAR or VARCHAR column".to_string(),
            Unsupported::Nesting => format!(
                "a statement that nests deeper than {} levels",
                repark_error::stack::PLAN_NESTING_LIMIT
            ),
            Unsupported::Condition(name) => {
                format!("the error {name}, which the condition table does not hold")
            }
            Unsupported::TimeExpressionDisabled => {
                "a TIME expression with the TIME type off".to_string()
            }
            Unsupported::TimeRelation => {
                "a relation with a TIME column with the TIME type off".to_string()
            }
            Unsupported::Nanosecond(what) => format!("{what} over a nanosecond timestamp"),
        }
    }

    #[must_use]
    pub fn unit(&self) -> &'static str {
        match self {
            Unsupported::Statement(_) => "S5",
            Unsupported::RowChange(_)
            | Unsupported::ChangeForm(_)
            | Unsupported::MetadataColumn(_)
            | Unsupported::MetadataTravel
            | Unsupported::MetadataAggregate
            | Unsupported::MetadataJoined
            | Unsupported::MetadataGroupingSets
            | Unsupported::MetadataUngrouped
            | Unsupported::ReservedName(_)
            | Unsupported::UnresolvedMetadata(_) => "A6",
            Unsupported::Join
            | Unsupported::Aggregate
            | Unsupported::GroupingSets(_)
            | Unsupported::Window
            | Unsupported::SetByName
            | Unsupported::RecursiveCte
            | Unsupported::Expansion
            | Unsupported::LimitValue
            | Unsupported::OrderBy
            | Unsupported::PartitionOrder
            | Unsupported::Limit
            | Unsupported::Generator
            | Unsupported::Relation(_)
            | Unsupported::TimeTravel(_)
            | Unsupported::RelationOptions
            | Unsupported::FunctionKind(_)
            | Unsupported::CallForm(_)
            | Unsupported::Constructor(_)
            | Unsupported::ArrayOfStructField
            | Unsupported::LongQualifier
            | Unsupported::LateralAlias
            | Unsupported::LateralAliasIn(_)
            | Unsupported::Nesting => "A3",
            Unsupported::Subquery
            | Unsupported::OuterReference
            | Unsupported::LateralReference
            | Unsupported::StackOuterCount
            | Unsupported::TableArgumentSubquery
            | Unsupported::LateralSubquery
            | Unsupported::Lateral(_)
            | Unsupported::Correlated(_) => "A4",
            Unsupported::Condition(_) => "A5",
            Unsupported::Lambda
            | Unsupported::Expression(_)
            | Unsupported::GroupKey(_)
            | Unsupported::UnknownFunction(_)
            | Unsupported::ArgumentCount(..)
            | Unsupported::Conversion(_)
            | Unsupported::InlineCall(_)
            | Unsupported::OutputName(_)
            | Unsupported::ViewSchema(_)
            | Unsupported::ColumnAliases
            | Unsupported::SessionVariable(_)
            | Unsupported::Setting(_)
            | Unsupported::CharColumn
            | Unsupported::TimeExpressionDisabled
            | Unsupported::TimeRelation => "A2",
            Unsupported::DataFrameReference => "B3",
            Unsupported::Nanosecond(_) => "NS1",
        }
    }
}

#[must_use]
pub fn placed(error: Error, origin: &Origin, text: Option<&str>) -> Error {
    match (origin.span(), text) {
        (Some(span), Some(text)) if error.context().is_none() => {
            error.with_context(QueryContext::Fragment(Fragment {
                object: None,
                text: Arc::from(text),
                span,
            }))
        }
        (Some(_) | None, Some(_) | None) => error,
    }
}

#[must_use]
pub fn not_supported_yet(what: &Unsupported, origin: &Origin, text: Option<&str>) -> Error {
    let error = Error::new(
        Condition::ReparkNotSupportedYet,
        [
            ("construct", what.construct()),
            ("unit", what.unit().to_string()),
        ],
    )
    .unwrap_or_else(Error::from);
    placed(error, origin, text)
}
