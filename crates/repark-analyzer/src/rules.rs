use repark_conf::Snapshot;
use repark_error::Error;
use repark_function_api::{Argument, Coercion, FunctionId, Mode};
use repark_plan_spec::{BinaryOp, LikeKind, UnaryOp};
use repark_types::DataType;

use crate::output::Shape;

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
pub enum OnFailure {
    Refuse,
    FallThrough,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RelationKind {
    Table,
    TemporaryView,
    View,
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

pub trait OutputNames {
    fn name(&self, shape: &Shape) -> Option<String>;

    fn sql(&self, shape: &Shape) -> Option<String>;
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

pub trait Dialect {
    fn names(&self) -> &dyn NameRules;

    fn identifiers(&self) -> &dyn Identifiers;

    fn output(&self) -> &dyn OutputNames;

    fn operators(&self) -> &dyn Operators;

    fn rules(&self, settings: &Snapshot) -> Result<Rules<'_>, crate::Unsupported>;
}
