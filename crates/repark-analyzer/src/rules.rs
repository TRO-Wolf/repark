use repark_plan_spec::{BinaryOp, UnaryOp};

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
}

pub trait Operators {
    fn unary(&self, op: &UnaryOp) -> Option<&'static str>;

    fn binary(&self, op: &BinaryOp) -> Option<&'static str>;

    fn in_list(&self) -> Option<&'static str>;
}

pub trait Dialect {
    fn names(&self) -> &dyn NameRules;

    fn identifiers(&self) -> &dyn Identifiers;

    fn output(&self) -> &dyn OutputNames;

    fn operators(&self) -> &dyn Operators;
}
