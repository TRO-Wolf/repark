mod data;

use repark_error::{Condition, Error};
use repark_types::{DataType, Scalar};

use crate::expect::Expect;
use crate::failure::{quoted_id, refuse};
use crate::mode::Mode;

pub use data::{Arguments, CommonKind, DataRule, Linear, ListStyle, Nullable, ResultType};

#[derive(Clone, Debug, PartialEq)]
pub struct Argument {
    pub data_type: DataType,
    pub nullable: bool,
    pub foldable: bool,
    pub value: Option<Scalar>,
    pub lambda: Option<usize>,
}

impl Argument {
    #[must_use]
    pub fn column(data_type: DataType, nullable: bool) -> Self {
        Self {
            data_type,
            nullable,
            foldable: false,
            value: None,
            lambda: None,
        }
    }

    #[must_use]
    pub fn constant(value: Scalar) -> Self {
        let data_type = value.data_type().clone();
        let nullable = matches!(value, Scalar::Null(_));
        Self {
            data_type,
            nullable,
            foldable: true,
            value: Some(value),
            lambda: None,
        }
    }

    #[must_use]
    pub fn lambda(arity: usize, data_type: DataType, nullable: bool) -> Self {
        Self {
            data_type,
            nullable,
            foldable: false,
            value: None,
            lambda: Some(arity),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Converted {
    pub data_type: DataType,
    pub may_be_null: bool,
    pub null_literal: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Site {
    Implicit,
    Rule(&'static str),
}

pub trait Coercion {
    fn implicit(&self, from: &DataType, to: &Expect, site: Site, mode: &Mode) -> Option<Converted>;

    fn common(&self, types: &[DataType], kind: CommonKind, mode: &Mode) -> Option<DataType>;

    fn may_be_null(&self, from: &DataType, to: &DataType, mode: &Mode) -> bool;
}

pub struct RuleInput<'a> {
    pub arguments: &'a [Argument],
    pub mode: &'a Mode,
    pub coercion: &'a dyn Coercion,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Conversion {
    Keep,
    Cast(Converted),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Column {
    pub name: String,
    pub data_type: DataType,
    pub nullable: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Output {
    Value { data_type: DataType, nullable: bool },
    Columns(Vec<Column>),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Bound {
    pub conversions: Vec<Conversion>,
    pub output: Output,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Fill {
    Text(String),
    Call,
    Argument(usize),
    Function,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Refusal {
    pub condition: Condition,
    pub parameters: Vec<(&'static str, Fill)>,
    pub conversions: Vec<Conversion>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CallStyle {
    Function,
    Prefix,
    Infix,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CallText {
    pub function: String,
    pub style: CallStyle,
    pub arguments: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Variable {
    pub data_type: DataType,
    pub nullable: bool,
}

pub type ResolveFn = fn(&RuleInput<'_>) -> Result<Bound, Refusal>;
pub type VariablesFn = fn(&RuleInput<'_>, usize) -> Result<Vec<Variable>, Refusal>;

#[derive(Clone, Copy, Debug)]
pub struct NamedRule {
    pub name: &'static str,
    pub resolve: ResolveFn,
    pub variables: Option<VariablesFn>,
}

#[derive(Clone, Debug)]
pub enum TypeRule {
    Data(DataRule),
    Function(NamedRule),
}

impl Converted {
    #[must_use]
    pub fn new(data_type: DataType, may_be_null: bool) -> Self {
        Self {
            data_type,
            may_be_null,
            null_literal: false,
        }
    }

    #[must_use]
    pub fn null_literal(data_type: DataType) -> Self {
        Self {
            data_type,
            may_be_null: true,
            null_literal: true,
        }
    }
}

impl Refusal {
    #[must_use]
    pub fn new(condition: Condition, parameters: Vec<(&'static str, Fill)>) -> Self {
        Self {
            condition,
            parameters,
            conversions: Vec::new(),
        }
    }

    #[must_use]
    pub fn with_conversions(mut self, conversions: Vec<Conversion>) -> Self {
        self.conversions = conversions;
        self
    }

    #[must_use]
    pub fn argument_text(&self, call: &CallText, index: usize) -> String {
        let written = call.arguments.get(index).cloned().unwrap_or_default();
        match self.conversions.get(index) {
            Some(Conversion::Cast(converted)) if converted.null_literal => "NULL".to_string(),
            Some(Conversion::Cast(_) | Conversion::Keep) | None => written,
        }
    }

    #[must_use]
    pub fn call_text(&self, call: &CallText) -> String {
        let arguments: Vec<String> = (0..call.arguments.len())
            .map(|index| self.argument_text(call, index))
            .collect();
        match (call.style, arguments.as_slice()) {
            (CallStyle::Prefix, [only]) => format!("({} {only})", call.function),
            (CallStyle::Infix, [left, right]) => format!("({left} {} {right})", call.function),
            (CallStyle::Function | CallStyle::Prefix | CallStyle::Infix, _) => {
                format!("{}({})", call.function, arguments.join(", "))
            }
        }
    }

    #[must_use]
    pub fn to_error(&self, call: &CallText) -> Error {
        let values: Vec<(&str, String)> = self
            .parameters
            .iter()
            .map(|(name, fill)| {
                let value = match fill {
                    Fill::Text(text) => text.clone(),
                    Fill::Call => format!("\"{}\"", self.call_text(call)),
                    Fill::Argument(index) => format!("\"{}\"", self.argument_text(call, *index)),
                    Fill::Function => quoted_id(&call.function),
                };
                (*name, value)
            })
            .collect();
        refuse(self.condition, &values)
    }
}

impl TypeRule {
    pub fn resolve(&self, input: &RuleInput<'_>) -> Result<Bound, Refusal> {
        match self {
            TypeRule::Data(rule) => rule.resolve(input),
            TypeRule::Function(rule) => (rule.resolve)(input),
        }
    }

    pub fn variables(&self, input: &RuleInput<'_>, index: usize) -> Result<Vec<Variable>, Refusal> {
        match self {
            TypeRule::Function(NamedRule {
                variables: Some(variables),
                ..
            }) => variables(input, index),
            TypeRule::Function(NamedRule {
                variables: None, ..
            })
            | TypeRule::Data(_) => Err(Refusal::new(
                Condition::InternalError,
                vec![(
                    "message",
                    Fill::Text(format!("argument {index} of this function is not a lambda")),
                )],
            )),
        }
    }

    #[must_use]
    pub fn name(&self) -> Option<&'static str> {
        match self {
            TypeRule::Data(_) => None,
            TypeRule::Function(rule) => Some(rule.name),
        }
    }
}

#[must_use]
pub fn wrong_count(expected: &str, actual: usize) -> Refusal {
    Refusal::new(
        Condition::WrongNumArgsWithoutSuggestion,
        vec![
            ("functionName", Fill::Function),
            ("expectedNum", Fill::Text(expected.to_string())),
            ("actualNum", Fill::Text(actual.to_string())),
            ("docroot", Fill::Text(crate::DOC_ROOT.to_string())),
        ],
    )
}

#[must_use]
pub fn unexpected_input(
    index: usize,
    expect: &Expect,
    found: &DataType,
    conversions: Vec<Conversion>,
) -> Refusal {
    Refusal::new(
        Condition::DatatypeMismatchUnexpectedInputType,
        vec![
            ("sqlExpr", Fill::Call),
            ("paramIndex", Fill::Text(crate::failure::ordinal(index))),
            ("requiredType", Fill::Text(expect.required_text())),
            ("inputSql", Fill::Argument(index)),
            (
                "inputType",
                Fill::Text(crate::failure::quoted_type(&found.sql())),
            ),
        ],
    )
    .with_conversions(conversions)
}

#[cfg(test)]
mod tests;
