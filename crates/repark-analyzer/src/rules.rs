use repark_conf::Snapshot;
use repark_error::{Condition, Error};
use repark_function_api::{Argument, Coercion, FunctionId, Mode};
use repark_plan_logical::FrameUnit;
use repark_plan_spec::{BinaryOp, Expr, LikeKind, UnaryOp};
use repark_types::{DataType, Scalar};

use crate::output::{CollationOrigin, Shape};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Interpretation {
    Qualified(usize),
    Bare,
    HiddenQualified(usize),
    HiddenBare,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QualifierMatch {
    Suffix,
    Whole,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LongQualifiers {
    Refuse,
    EveryLength { beyond: usize },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OnFailure {
    Refuse,
    FallThrough,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RelationKind {
    Table,
    TemporaryView,
    View,
    Derived,
    CommonTable,
    Inline,
}

#[derive(Clone, Copy, Debug)]
pub struct Naming<'a> {
    pub kind: RelationKind,
    pub name: &'a [String],
    pub alias: Option<&'a str>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Container {
    Struct,
    ArrayOfStruct,
    Array,
    Map,
    Other,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeyKind {
    Name,
    Text,
    Value,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Step {
    Field,
    ArrayFields,
    Item,
    MapValue,
    RefuseBase,
    RefuseKey,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StarTarget {
    Relation,
    Column,
}

pub trait NameRules {
    fn order(&self) -> &[Interpretation];

    fn qualifier_match(&self) -> QualifierMatch;

    fn long_qualifiers(&self) -> LongQualifiers {
        LongQualifiers::Refuse
    }

    fn qualifiers(&self, naming: Naming<'_>) -> Vec<Vec<String>>;

    fn on_failure(&self) -> OnFailure;

    fn step(&self, container: Container, key: KeyKind) -> Step;

    fn star(&self) -> &[StarTarget];

    fn literal_functions(&self) -> &[&'static str];

    fn lateral_aliases(&self) -> bool;
}

pub trait Identifiers {
    fn same(&self, written: &str, declared: &str, case_sensitive: bool) -> bool;
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FieldName {
    Written(String),
    Placed(String),
}

impl FieldName {
    #[must_use]
    pub fn text(&self) -> &str {
        match self {
            FieldName::Written(text) | FieldName::Placed(text) => text,
        }
    }
}

pub trait OutputNames {
    fn name(&self, shape: &Shape) -> Option<String>;

    fn field(&self, argument: &Expr, place: usize, zipped: bool) -> FieldName;

    fn sql(&self, shape: &Shape) -> Option<String>;

    fn spoken(&self, written: &str, count: usize) -> Option<String>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CastForm {
    Cast,
    Try,
}

pub struct Operand<'a> {
    pub data_type: &'a DataType,
    pub nullable: bool,
    pub sql: &'a str,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Strength {
    Default,
    Implicit,
    Explicit,
}

#[derive(Clone, Copy, Debug)]
pub enum Collating<'a> {
    Call(&'a FunctionId),
    Case,
}

pub struct Branches<'a> {
    pub conditions: &'a [DataType],
    pub condition_sql: &'a [String],
    pub values: &'a [DataType],
    pub sql: &'a str,
}

pub trait TypeRules {
    fn written(&self, written: &DataType) -> Result<DataType, Error>;

    fn cast(
        &self,
        input: &Operand<'_>,
        to: &DataType,
        form: CastForm,
        mode: &Mode,
    ) -> Result<bool, Error>;

    fn case(&self, branches: &Branches<'_>, mode: &Mode) -> Result<DataType, Error>;

    fn element(
        &self,
        container: &Operand<'_>,
        key: &Operand<'_>,
        mode: &Mode,
    ) -> Result<Option<DataType>, Error>;

    fn may_be_null(&self, from: &DataType, to: &DataType, mode: &Mode) -> bool;

    fn chained(
        &self,
        function: &FunctionId,
        arguments: &[Argument],
        mode: &Mode,
    ) -> Vec<Option<DataType>>;

    fn spelled(&self, function: &FunctionId, types: &[DataType], mode: &Mode) -> Option<String>;

    fn fails(&self, function: &FunctionId, types: &[DataType], mode: &Mode) -> Option<bool>;

    fn collate(&self, input: &Operand<'_>, collation: &str) -> Result<DataType, Error>;

    fn collated(
        &self,
        site: Collating<'_>,
        strengths: &[Strength],
        types: &[DataType],
    ) -> Result<Vec<Option<DataType>>, Error>;

    fn collated_origins(
        &self,
        site: Collating<'_>,
        strengths: &[Strength],
        origins: &[Option<CollationOrigin>],
        types: &[DataType],
    ) -> Result<Vec<Option<DataType>>, Error> {
        let _ = origins;
        self.collated(site, strengths, types)
    }

    fn inline_column(&self, types: &[DataType], name: &str, mode: &Mode)
    -> Result<DataType, Error>;

    fn set_column(
        &self,
        operation: SetOperation,
        position: usize,
        types: &[DataType],
        mode: &Mode,
    ) -> Result<DataType, Error>;

    fn set_output(
        &self,
        operation: SetOperation,
        names: &[String],
        types: &[DataType],
    ) -> Result<(), Error>;

    fn set_merged(&self, operation: SetOperation, left: &DataType, right: &DataType) -> DataType;

    fn set_resolved(&self, operation: SetOperation, types: &[DataType]) -> bool;

    fn implicit_cast(&self, _to: &DataType) -> Result<(), Error> {
        Ok(())
    }

    fn check_call(
        &self,
        _function: &FunctionId,
        _arguments: &[Argument],
        _mode: &Mode,
    ) -> Result<(), Error> {
        Ok(())
    }

    fn allow_cast(&self, _to: &DataType) -> bool {
        true
    }

    fn allow_call(&self, _function: &FunctionId, _arguments: &[Argument], _mode: &Mode) -> bool {
        true
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SetOperator {
    Union,
    Intersect,
    Except,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SetOperation {
    pub operator: SetOperator,
    pub distinct: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LimitClause {
    Limit,
    Offset,
}

pub struct LimitValue<'a> {
    pub clause: LimitClause,
    pub data_type: &'a DataType,
    pub foldable: bool,
    pub value: Option<&'a Scalar>,
    pub sql: Option<&'a str>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RelationSource {
    CommonTable,
    Catalog,
}

pub trait RelationRules {
    fn order(&self) -> &[RelationSource];

    fn renamed(&self, kind: RelationKind, alias: &str, columns: usize, names: usize) -> Error;

    fn inline_name(&self, position: usize) -> String;

    fn inline_arity(&self, expected: usize, found: usize, row: usize) -> Error;

    fn inline_value(&self, sql: &str) -> Error;

    fn evaluated_late(&self, function: &str) -> bool;

    fn limit(&self, value: &LimitValue<'_>) -> Result<Option<u64>, Error>;

    fn limit_and_offset(&self, limit: u64, offset: u64) -> Result<(), Error>;

    fn travel_time(&self, at: &repark_plan_spec::Expr, zone: &str) -> Result<i64, Error>;

    fn set_arity(&self, operation: SetOperation, first: usize, found: usize) -> Error;
}

#[derive(Clone, Copy, Debug)]
pub struct Between {
    pub name: &'static str,
    pub lower: &'static str,
    pub upper: &'static str,
    pub both: &'static str,
    pub shared: &'static str,
}

pub trait Operators {
    fn unary(&self, op: &UnaryOp) -> Option<&'static str>;

    fn binary(&self, op: &BinaryOp) -> Option<&'static str>;

    fn in_list(&self) -> Option<&'static str>;

    fn like(&self, kind: &LikeKind) -> Option<&'static str>;

    fn between(&self) -> Option<Between>;

    fn grammar_only(&self, _name: &str) -> bool {
        false
    }

    fn replaced(
        &self,
        function: &FunctionId,
        arguments: &[Argument],
        mode: &Mode,
    ) -> Option<Replaced>;

    fn case_nullable(
        &self,
        conditions: &[Option<bool>],
        values: &[bool],
        otherwise: Option<bool>,
    ) -> bool;
}

#[derive(Clone, Debug, PartialEq)]
pub enum Rewrite {
    Argument(usize),
    Call(&'static str, Vec<Rewrite>),
}

#[derive(Clone, Debug, PartialEq)]
pub enum Replaced {
    Arguments(Vec<Option<repark_types::Scalar>>),
    Value(repark_types::Scalar),
    Rewrite(Rewrite),
}

pub struct Rules<'a> {
    pub mode: Mode,
    pub coercion: Box<dyn Coercion + 'a>,
    pub types: Box<dyn TypeRules + 'a>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SortSource {
    Output,
    Input,
}

pub trait SortRules {
    fn sources(&self) -> &[SortSource];

    fn on_failure(&self) -> OnFailure;

    fn ascending(&self) -> bool;

    fn nulls_first(&self, ascending: bool) -> bool;

    fn ordinal(&self, value: &Scalar, settings: &Snapshot) -> Option<i64>;

    fn out_of_range(&self, ordinal: i64, count: usize) -> Error;

    fn all(&self) -> Option<&'static str>;

    fn orderable(
        &self,
        data_type: &DataType,
        sql: &str,
        ascending: bool,
        nulls_first: bool,
    ) -> Result<(), Error>;

    fn distinct(&self, names: &[String], types: &[DataType]) -> Result<(), Error>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GroupSource {
    Input,
    Alias,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Misplaced {
    Where,
    Grouping,
    Nested,
    Ordinal,
    StarOrdinal,
    SortOverHaving,
    Nondeterministic,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Offending {
    pub sql: Option<String>,
    pub qualified: Option<String>,
    pub position: Option<(i64, String)>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HavingSource {
    Keys,
    Output,
    Input,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WithinGroupRole {
    OrderKeys,
    OrderedInput,
    Mode,
}

pub enum AggregateFilterRefusal<'a> {
    UnsupportedSyntax {
        name: &'a str,
        syntax: &'a str,
    },
    NonDeterministic {
        filter_sql: &'a str,
    },
    NotBoolean {
        filter_sql: &'a str,
    },
    ContainsAggregate {
        filter_sql: &'a str,
        agg_sql: &'a str,
    },
    ContainsWindow {
        filter_sql: &'a str,
        window_sql: &'a str,
    },
}

pub enum WithinGroupRefusal<'a> {
    DistinctUnsupported {
        name: &'a str,
    },
    Missing {
        name: &'a str,
    },
    WrongNumOrderings {
        name: &'a str,
        expected: usize,
        actual: usize,
    },
    DistinctMismatch {
        name: &'a str,
        arg_sql: &'a str,
        order_sqls: &'a [String],
    },
}

pub trait AggregateRules {
    fn sources(&self) -> &[GroupSource];

    fn aliases(&self, settings: &Snapshot) -> bool;

    fn ordinal(&self, value: &Scalar, settings: &Snapshot) -> Option<i64>;

    fn out_of_range(&self, ordinal: i64, count: usize) -> Error;

    fn all(&self) -> Option<&'static str>;

    fn missing(&self, sql: &str, grouped: bool) -> Error;

    fn misplaced(&self, place: Misplaced, offending: &Offending) -> Error;

    fn groupable(&self, data_type: &DataType, sql: &str) -> Result<(), Error>;

    fn having(&self) -> &[HavingSource];

    fn spelled(&self, written: &str, count: usize) -> Option<(String, usize)>;

    fn canonical(&self) -> &'static Canonical {
        &Canonical::LITERAL
    }

    fn within_group_role(&self, _canonical: &str) -> Option<WithinGroupRole> {
        None
    }

    fn syntax_name(&self, _written: &str, canonical: &str) -> String {
        canonical.to_string()
    }

    fn within_group_name(&self, _written: &str, canonical: &str) -> String {
        canonical.to_string()
    }

    fn filter_refusal(&self, refusal: &AggregateFilterRefusal<'_>) -> Error {
        let construct = match refusal {
            AggregateFilterRefusal::UnsupportedSyntax { syntax, .. } => {
                format!("a call with {syntax}")
            }
            AggregateFilterRefusal::NonDeterministic { .. }
            | AggregateFilterRefusal::NotBoolean { .. }
            | AggregateFilterRefusal::ContainsAggregate { .. }
            | AggregateFilterRefusal::ContainsWindow { .. } => "a call with FILTER".to_string(),
        };
        Error::new(
            Condition::ReparkNotSupportedYet,
            [("construct", construct), ("unit", "A3".to_string())],
        )
        .unwrap_or_else(Error::from)
    }

    fn within_group_refusal(&self, _refusal: &WithinGroupRefusal<'_>) -> Error {
        Error::new(
            Condition::ReparkNotSupportedYet,
            [
                ("construct", "a call with WITHIN GROUP".to_string()),
                ("unit", "A3".to_string()),
            ],
        )
        .unwrap_or_else(Error::from)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Domain {
    Numeric,
    Integral,
    Boolean,
}

impl Domain {
    #[must_use]
    pub fn holds(self, data_type: &DataType) -> bool {
        match self {
            Domain::Numeric => matches!(
                data_type,
                DataType::Byte
                    | DataType::Short
                    | DataType::Integer
                    | DataType::Long
                    | DataType::Float
                    | DataType::Double
                    | DataType::Decimal(_)
            ),
            Domain::Integral => matches!(
                data_type,
                DataType::Byte | DataType::Short | DataType::Integer | DataType::Long
            ),
            Domain::Boolean => matches!(data_type, DataType::Boolean),
        }
    }
}

pub struct Canonical {
    pub chained: &'static [&'static str],
    pub domains: &'static [(&'static str, Domain)],
    pub unordered: &'static [&'static str],
    pub mirrored: &'static [(&'static str, &'static str)],
    pub complements: &'static [(&'static str, &'static str)],
    pub negation: &'static str,
    pub listed: &'static str,
    pub unsure: &'static [&'static str],
    pub unsure_prefixes: &'static [&'static str],
    pub summed: &'static str,
}

impl Canonical {
    pub const LITERAL: Canonical = Canonical {
        chained: &[],
        domains: &[],
        unordered: &[],
        mirrored: &[],
        complements: &[],
        negation: "",
        listed: "",
        unsure: &[],
        unsure_prefixes: &[],
        summed: "",
    };
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JoinSide {
    Left,
    Right,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UsingKey {
    Left,
    Right,
    Merged,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CommonNames {
    Exact,
    Lookup,
}

pub trait JoinRules {
    fn not_boolean(&self, sql: &str, data_type: &DataType) -> Error;

    fn not_deterministic(&self, sql: &str) -> Error;

    fn using_missing(&self, name: &str, side: JoinSide, columns: &[String]) -> Error;

    fn using_key(&self, kind: crate::JoinKind) -> UsingKey;

    fn merge(&self) -> &'static str;

    fn natural(&self) -> CommonNames;

    fn natural_kinds(&self) -> &[crate::JoinKind];

    fn qualified_star_hidden(&self) -> bool;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WindowPlace {
    Where,
    Grouping,
    Having,
    Join,
    Order,
    Aggregate,
    Window,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Edge {
    UnboundedPreceding,
    CurrentRow,
    UnboundedFollowing,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FixedFrame {
    Edges(FrameUnit, Edge, Edge),
    Offset(i64),
}

#[derive(Clone, Debug, PartialEq)]
pub enum WindowRefusal {
    Misplaced(WindowPlace, String),
    NotWindowFunction(String),
    NotOrdered(String, Vec<WindowArgument>),
    FrameMismatch(FixedFrame, FrameUnit, [BoundText; 2]),
    OffsetFrame(String),
    Distinct(String),
    Filter,
    DistinctClause(String),
    FilterClause(String),
    NullsClause(String),
    Frame(Box<FrameFault>),
    Unorderable(String, DataType),
    LateralAlias,
    Missing(String),
    Qualify,
}

#[derive(Clone, Debug, PartialEq)]
pub enum WindowArgument {
    Column(String),
    Literal(Scalar),
    Other(String),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FrameCheck {
    InvalidBound,
    WrongComparison,
    UnacceptedType(usize),
    RangeWithoutOrder,
    RangeMultiOrder,
    RangeInvalidType,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FrameFault {
    pub check: FrameCheck,
    pub partition: Vec<String>,
    pub order: Vec<(String, bool, bool)>,
    pub unit: FrameUnit,
    pub bounds: [BoundText; 2],
    pub types: [Option<DataType>; 2],
    pub key: Option<DataType>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BoundText {
    Edge(Edge),
    Preceding(String),
    Following(String),
}

pub struct WindowName<'n> {
    pub function: String,
    pub partition: &'n [String],
    pub order: &'n [(String, bool, bool)],
    pub unit: FrameUnit,
    pub bounds: [BoundText; 2],
}

pub trait WindowRules {
    fn default_frame(&self, ordered: bool) -> (FrameUnit, Edge, Edge);

    fn fixed(&self, function: &str) -> Option<FixedFrame>;

    fn takes_order(&self, function: &str) -> bool;

    fn padded(&self, function: &str, count: usize) -> Vec<Scalar>;

    fn null_flag(&self, function: &str) -> Option<usize>;

    fn flag_suffix(&self, function: &str) -> Option<&'static str>;

    fn refuse(&self, refusal: &WindowRefusal) -> Error;

    fn range_cast(&self, key: &DataType) -> bool;

    fn range_pair(&self, key: &DataType, bound: &DataType) -> bool;

    fn accepts(&self, unit: FrameUnit, bound: &DataType) -> bool;

    fn name(&self, name: &WindowName<'_>) -> String;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SubqueryForm {
    Scalar,
    In,
    Exists,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SubqueryPlace {
    Select,
    Where,
    Having,
    Join,
    Grouping,
    Aggregate,
    Order,
    Window,
    Values,
}

pub enum SubqueryRefusal<'r> {
    Columns {
        count: usize,
    },
    Arity {
        expr: &'r str,
        values: &'r [String],
        columns: &'r [String],
    },
    Types {
        expr: &'r str,
        causes: &'r [Error],
        values: &'r [(String, DataType)],
        columns: &'r [(String, DataType)],
    },
    Placed {
        form: SubqueryForm,
        place: SubqueryPlace,
    },
    Correlated {
        form: SubqueryForm,
        place: SubqueryPlace,
    },
}

pub trait SubqueryRules {
    fn allowed(&self, form: SubqueryForm, place: SubqueryPlace) -> bool;

    fn correlated(&self, form: SubqueryForm, place: SubqueryPlace) -> bool;

    fn refuse(&self, refusal: &SubqueryRefusal<'_>) -> Error;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GeneratorPlace {
    Nested,
    Where,
    Grouping,
    Having,
    Order,
    Aggregate,
    Window,
    Join,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TableFunction {
    Range,
    Generator,
}

pub enum GeneratorRefusal<'r> {
    Placed {
        place: GeneratorPlace,
        sql: &'r str,
    },
    Aliases {
        expected: usize,
        names: &'r [String],
    },
    NotGenerator {
        name: &'r str,
    },
    NotTableFunction {
        name: &'r str,
    },
    TableAliases {
        name: &'r str,
        expected: usize,
        found: usize,
    },
    RangeArity {
        found: usize,
    },
}

pub trait GeneratorRules {
    fn table_function(&self, name: &str) -> Option<TableFunction>;

    fn range_column(&self) -> &'static str;

    fn refuse(&self, refusal: &GeneratorRefusal<'_>) -> Error;
}

pub enum AssignmentFault<'r> {
    Multiple {
        column: &'r [String],
        values: Vec<String>,
    },
    Conflicting {
        column: &'r [String],
        assignments: Vec<String>,
    },
    Missing {
        column: &'r str,
    },
    Nested {
        assignments: Vec<String>,
    },
}

pub enum ChangeRefusal<'r> {
    Unsafe {
        column: &'r [String],
        from: &'r DataType,
        to: &'r DataType,
    },
    Assignments {
        written: &'r [String],
        faults: &'r [AssignmentFault<'r>],
    },
    Unresolved {
        name: &'r str,
        candidates: &'r [String],
    },
}

pub trait ChangeRules {
    fn store(&self, from: &DataType, to: &DataType, mode: &Mode) -> Option<Mode>;

    fn refuse(&self, refusal: &ChangeRefusal<'_>) -> Error;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Seat {
    Items,
    Grouping,
    Having,
    HavingAggregate,
    Order,
    Other,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Standing {
    Column(Seat),
    Call(Seat),
}

pub trait Precedence {
    fn calls_first(&self) -> bool {
        false
    }

    fn registered(&self, _name: &str) -> bool {
        false
    }

    fn yields(&self, _condition: Condition, _at: Seat, _before: Standing) -> bool {
        false
    }

    fn deferred(&self, _condition: Condition) -> bool {
        false
    }

    fn eager(&self, _condition: Condition) -> bool {
        false
    }

    fn direct_time_call(&self, _name: &str) -> bool {
        false
    }

    fn late(&self, _condition: Condition) -> bool {
        false
    }

    fn references(&self, names: Vec<String>) -> Vec<String> {
        names
    }

    fn star_columns(&self, names: Vec<String>) -> Vec<String> {
        names
    }

    fn proposal(&self, _written: &[String], candidates: &[Vec<String>]) -> Vec<String> {
        candidates
            .iter()
            .map(|parts| repark_connector_api::quoted(parts))
            .collect()
    }
}

pub struct Unranked;

impl Precedence for Unranked {}

pub trait Dialect {
    fn joins(&self) -> &dyn JoinRules;

    fn names(&self) -> &dyn NameRules;

    fn identifiers(&self) -> &dyn Identifiers;

    fn output(&self) -> &dyn OutputNames;

    fn operators(&self) -> &dyn Operators;

    fn relations(&self) -> &dyn RelationRules;

    fn sorts(&self) -> &dyn SortRules;

    fn aggregates(&self) -> &dyn AggregateRules;

    fn windows(&self) -> &dyn WindowRules;

    fn subqueries(&self) -> &dyn SubqueryRules;

    fn generators(&self) -> &dyn GeneratorRules;

    fn changes(&self) -> &dyn ChangeRules;

    fn precedence(&self) -> &dyn Precedence {
        &Unranked
    }

    fn rules(&self, settings: &Snapshot) -> Result<Rules<'_>, crate::Unsupported>;
}
