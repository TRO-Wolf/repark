mod datetime;
mod failing;
mod lists;
mod literals;
mod rules;
mod steps;
mod table;
mod units;

pub(crate) use steps::{atomic, numeric};

use repark_analyzer::{Between, Operators, Replaced};
use repark_error::Error;
use repark_function_api::{
    Argument, Arguments, CallStyle, Coercion, DataRule, Declaration, Determinism, Expect, Facet,
    Failure, FunctionId, Kind, Mode, NamedRule, Nullable, Origin, Properties, ResultType,
    RuleInput, Signature, Site, TypeRule,
};
use repark_plan_spec::{BinaryOp, LikeKind, UnaryOp};
use repark_types::DataType;

pub use failing::{FAILING, FailingRow, failing_row};
pub use literals::{BOOLEAN_EQUALITY, Beyond, BooleanRow, LITERAL_REWRITES, RewriteRow, Round};
pub use table::{Accepts, OPERATORS, OperatorRow};
pub use units::UNIT_FORMS;

pub struct SparkOperators;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Style {
    Infix(&'static str),
    Prefix(&'static str),
    Bare(&'static str),
    Postfix(&'static str),
    Like(&'static str),
    In,
    Function,
}

pub static STYLES: &[(&str, Style)] = &[
    ("+", Style::Infix("+")),
    ("-", Style::Infix("-")),
    ("*", Style::Infix("*")),
    ("/", Style::Infix("/")),
    ("%", Style::Infix("%")),
    ("div", Style::Infix("div")),
    ("&", Style::Infix("&")),
    ("|", Style::Infix("|")),
    ("^", Style::Infix("^")),
    ("<<", Style::Infix("<<")),
    (">>", Style::Infix(">>")),
    (">>>", Style::Infix(">>>")),
    ("=", Style::Infix("=")),
    ("<=>", Style::Infix("<=>")),
    ("<", Style::Infix("<")),
    ("<=", Style::Infix("<=")),
    (">", Style::Infix(">")),
    (">=", Style::Infix(">=")),
    ("and", Style::Infix("AND")),
    ("or", Style::Infix("OR")),
    ("negative", Style::Prefix("-")),
    ("positive", Style::Prefix("+")),
    ("not", Style::Prefix("NOT")),
    ("~", Style::Bare("~")),
    ("isnull", Style::Postfix("IS NULL")),
    ("isnotnull", Style::Postfix("IS NOT NULL")),
    ("like", Style::Like("LIKE")),
    ("in", Style::In),
];

#[must_use]
pub fn style_of(name: &str) -> Style {
    STYLES
        .iter()
        .find(|(found, _)| *found == name)
        .map_or(Style::Function, |(_, style)| *style)
}

impl Operators for SparkOperators {
    fn grammar_only(&self, name: &str) -> bool {
        UNIT_FORMS
            .iter()
            .any(|form| form.eq_ignore_ascii_case(name))
    }

    fn unary(&self, op: &UnaryOp) -> Option<&'static str> {
        match op {
            UnaryOp::Negate => Some("negative"),
            UnaryOp::Plus => Some("positive"),
            UnaryOp::Not => Some("not"),
            UnaryOp::BitwiseNot => Some("~"),
            UnaryOp::IsNull | UnaryOp::IsUnknown => Some("isnull"),
            UnaryOp::IsNotNull | UnaryOp::IsNotUnknown => Some("isnotnull"),
            UnaryOp::IsTrue | UnaryOp::IsNotTrue | UnaryOp::IsFalse | UnaryOp::IsNotFalse => None,
        }
    }

    fn binary(&self, op: &BinaryOp) -> Option<&'static str> {
        Some(match op {
            BinaryOp::Add => "+",
            BinaryOp::Subtract => "-",
            BinaryOp::Multiply => "*",
            BinaryOp::Divide => "/",
            BinaryOp::IntegralDivide => "div",
            BinaryOp::Remainder => "%",
            BinaryOp::BitwiseAnd => "&",
            BinaryOp::BitwiseOr => "|",
            BinaryOp::BitwiseXor => "^",
            BinaryOp::ShiftLeft => "<<",
            BinaryOp::ShiftRight => ">>",
            BinaryOp::ShiftRightUnsigned => ">>>",
            BinaryOp::Eq => "=",
            BinaryOp::NullSafeEq => "<=>",
            BinaryOp::Lt => "<",
            BinaryOp::LtEq => "<=",
            BinaryOp::Gt => ">",
            BinaryOp::GtEq => ">=",
            BinaryOp::And => "and",
            BinaryOp::Or => "or",
        })
    }

    fn in_list(&self) -> Option<&'static str> {
        Some("in")
    }

    fn between(&self) -> Option<Between> {
        Some(Between {
            name: "between",
            lower: ">=",
            upper: "<=",
            both: "and",
            shared: "commonexpressionref",
        })
    }

    fn like(&self, kind: &LikeKind) -> Option<&'static str> {
        Some(match kind {
            LikeKind::Like => "like",
            LikeKind::ILike => "ilike",
            LikeKind::RLike => "rlike",
        })
    }

    fn replaced(
        &self,
        function: &FunctionId,
        arguments: &[Argument],
        mode: &Mode,
    ) -> Option<Replaced> {
        if !matches!(function.origin(), Origin::Builtin) {
            return None;
        }
        if !mode.ansi().unwrap_or(true)
            && let Some(found) = literals::boolean_equality(function.name(), arguments)
        {
            return Some(found);
        }
        literals::replaced(function.name(), arguments)
    }

    fn case_nullable(
        &self,
        conditions: &[Option<bool>],
        values: &[bool],
        otherwise: Option<bool>,
    ) -> bool {
        match conditions.iter().position(|found| *found == Some(true)) {
            Some(first) => values.iter().take(first + 1).any(|found| *found),
            None => otherwise.is_none_or(|found| found) || values.iter().any(|found| *found),
        }
    }
}

macro_rules! named_binary {
    ($($function:ident => $name:literal),* $(,)?) => {
        $(fn $function(input: &RuleInput<'_>) -> Result<repark_function_api::Bound, repark_function_api::Refusal> {
            rules::binary($name, input)
        })*
    };
}

named_binary! {
    add => "+", subtract => "-", multiply => "*", divide => "/", remainder => "%",
    integral_divide => "div", equal => "=", null_safe_equal => "<=>", less => "<",
    less_equal => "<=", greater => ">", greater_equal => ">=", bit_and => "&",
    bit_or => "|", bit_xor => "^", and => "and", or => "or",
}

fn binary_rule(name: &str) -> Option<NamedRule> {
    let resolve: repark_function_api::ResolveFn = match name {
        "+" => add,
        "-" => subtract,
        "*" => multiply,
        "/" => divide,
        "%" => remainder,
        "div" => integral_divide,
        "=" => equal,
        "<=>" => null_safe_equal,
        "<" => less,
        "<=" => less_equal,
        ">" => greater,
        ">=" => greater_equal,
        "&" => bit_and,
        "|" => bit_or,
        "^" => bit_xor,
        "and" => and,
        "or" => or,
        _ => return None,
    };
    Some(NamedRule {
        name: "spark.operator",
        resolve,
        variables: None,
    })
}

fn properties(failure: Failure) -> Properties {
    Properties {
        determinism: Determinism::Deterministic,
        failure,
        null_intolerant: true,
        foldable: true,
        named_arguments: false,
        reads: vec![Facet::Ansi],
    }
}

fn declare(
    name: &str,
    arity: usize,
    rule: TypeRule,
    failure: Failure,
    display: (&str, CallStyle),
) -> Result<Declaration, Error> {
    let names: Vec<String> = (0..arity).map(|at| format!("arg{at}")).collect();
    let names: Vec<&str> = names.iter().map(String::as_str).collect();
    Ok(Declaration::new(
        FunctionId::builtin(name)?,
        &[],
        Kind::Scalar,
        vec![Signature::of(&names)],
        rule,
        properties(failure),
    )?
    .with_display(display.0, display.1))
}

fn each(expected: Vec<Expect>, result: ResultType, nullable: Nullable) -> TypeRule {
    TypeRule::Data(DataRule {
        arguments: Arguments::Each {
            expected,
            repeated: None,
            site: Some(Site::Implicit),
        },
        result,
        nullable,
    })
}

fn try_operator(name: &str) -> Option<&'static str> {
    match name {
        "try_add" => Some("+"),
        "try_subtract" => Some("-"),
        "try_multiply" => Some("*"),
        "try_divide" => Some("/"),
        _ => None,
    }
}

fn is_temporal(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Date
            | DataType::Timestamp
            | DataType::TimestampNtz
            | DataType::Time(_)
            | DataType::CalendarInterval
            | DataType::YearMonthInterval(_)
            | DataType::DayTimeInterval(_)
    )
}

#[must_use]
pub fn try_temporal(
    name: &str,
    input: &RuleInput<'_>,
) -> Option<Result<repark_function_api::Bound, repark_function_api::Refusal>> {
    let op = try_operator(name)?;
    if input.arguments.len() != 2
        || !input
            .arguments
            .iter()
            .any(|argument| is_temporal(&argument.data_type))
    {
        return None;
    }
    Some(match rules::binary(op, input) {
        Ok(mut bound) => {
            if let repark_function_api::Output::Value { nullable, .. } = &mut bound.output {
                *nullable = true;
            }
            Ok(bound)
        }
        Err(mut refusal) => {
            for (_, fill) in &mut refusal.parameters {
                if matches!(fill, repark_function_api::Fill::Call) {
                    *fill = repark_function_api::Fill::Text(format!(
                        "\"(\u{1}0\u{1} {op} \u{1}1\u{1})\""
                    ));
                }
            }
            Err(refusal)
        }
    })
}

#[must_use]
pub fn chained(
    name: &str,
    arguments: &[Argument],
    ansi: bool,
    coercion: &dyn Coercion,
    mode: &Mode,
) -> Vec<Option<DataType>> {
    let name = match try_operator(name) {
        Some(op)
            if arguments.len() == 2
                && arguments
                    .iter()
                    .any(|argument| is_temporal(&argument.data_type)) =>
        {
            op
        }
        Some(_) | None => name,
    };
    let mut all: Vec<steps::Side> = arguments.iter().map(steps::Side::of).collect();
    let ctx = steps::Ctx {
        ansi,
        coercion,
        mode,
    };
    if let Some(found) = rules::replaced(name, &mut all, &ctx) {
        return found;
    }
    rules::chained(name, &mut all, &ctx)
}

#[must_use]
pub fn fails(name: &str, types: &[DataType], ansi: bool) -> Option<bool> {
    if let Some(found) = failing::fails(name, types, ansi) {
        return Some(found);
    }
    let row = table::row(name)?;
    let all: Vec<steps::Side> = types
        .iter()
        .map(|data_type| steps::Side {
            original: data_type.clone(),
            data_type: data_type.clone(),
            null_literal: false,
            nullable: true,
            forced: false,
            steps: Vec::new(),
            literal: None,
        })
        .collect();
    datetime::always_fails(row, &all).then_some(true)
}

#[must_use]
pub(crate) fn is_time_arithmetic(name: &str, arguments: &[Argument], ansi: bool) -> bool {
    let Some(row) = table::row(name) else {
        return false;
    };
    let mut all: Vec<steps::Side> = arguments.iter().map(steps::Side::of).collect();
    datetime::is_time_arithmetic(row, &mut all, ansi)
}

#[must_use]
pub fn spelled(name: &str, types: &[DataType], ansi: bool) -> Option<String> {
    let row = table::row(name)?;
    let mut all: Vec<steps::Side> = types
        .iter()
        .map(|data_type| steps::Side {
            original: data_type.clone(),
            data_type: data_type.clone(),
            null_literal: false,
            nullable: true,
            forced: false,
            steps: Vec::new(),
            literal: None,
        })
        .collect();
    datetime::spelled(row, &mut all, ansi)
}

pub fn declarations() -> Result<Vec<Declaration>, Error> {
    let mut all = Vec::new();
    for row in OPERATORS {
        let Some(rule) = binary_rule(row.name) else {
            continue;
        };
        all.push(declare(
            row.name,
            2,
            TypeRule::Function(rule),
            row.failure,
            (row.symbol, CallStyle::Infix),
        )?);
    }
    let shift = || {
        each(
            vec![
                Expect::OneOf(vec![
                    Expect::Exact(DataType::Integer),
                    Expect::Exact(DataType::Long),
                ]),
                Expect::Exact(DataType::Integer),
            ],
            ResultType::Argument(0),
            Nullable::Arguments,
        )
    };
    for name in ["<<", ">>", ">>>"] {
        all.push(declare(
            name,
            2,
            shift(),
            Failure::NEVER,
            (name, CallStyle::Infix),
        )?);
    }
    all.extend(unary_declarations()?);
    all.extend(units::declarations()?);
    all.push(lists::like_declaration(
        "like",
        "LIKE",
        CallStyle::Infix,
        Failure::NEVER,
    )?);
    all.push(lists::like_declaration(
        "ilike",
        "ilike",
        CallStyle::Function,
        Failure::NEVER,
    )?);
    all.push(lists::like_declaration(
        "rlike",
        "RLIKE",
        CallStyle::Function,
        Failure::ALWAYS,
    )?);
    all.push(lists::in_declaration()?);
    all.push(lists::concat_declaration()?);
    for row in LITERAL_FUNCTIONS {
        all.push(literal_declaration(row)?);
    }
    Ok(all)
}

fn unary_declarations() -> Result<Vec<Declaration>, Error> {
    let signed = || {
        each(
            vec![Accepts::NumericOrInterval.expect()],
            ResultType::Argument(0),
            Nullable::Arguments,
        )
    };
    let mut all = vec![
        declare(
            "negative",
            1,
            signed(),
            Failure::WITH_ANSI,
            ("-", CallStyle::Prefix),
        )?,
        declare(
            "positive",
            1,
            signed(),
            Failure::NEVER,
            ("+", CallStyle::Prefix),
        )?,
        declare(
            "not",
            1,
            each(
                vec![Expect::Exact(DataType::Boolean)],
                ResultType::Fixed(DataType::Boolean),
                Nullable::Arguments,
            ),
            Failure::NEVER,
            ("NOT", CallStyle::Prefix),
        )?,
        declare(
            "~",
            1,
            TypeRule::Data(DataRule {
                arguments: Arguments::Each {
                    expected: vec![Expect::Integral],
                    repeated: None,
                    site: Some(crate::coercion::EXPECTS),
                },
                result: ResultType::Argument(0),
                nullable: Nullable::Arguments,
            }),
            Failure::NEVER,
            ("~", CallStyle::Prefix),
        )?,
    ];
    let test = || {
        TypeRule::Data(DataRule {
            arguments: Arguments::Unchecked,
            result: ResultType::Fixed(DataType::Boolean),
            nullable: Nullable::Never,
        })
    };
    all.push(declare(
        "isnull",
        1,
        test(),
        Failure::NEVER,
        ("isnull", CallStyle::Function),
    )?);
    all.push(declare(
        "isnotnull",
        1,
        test(),
        Failure::NEVER,
        ("isnotnull", CallStyle::Function),
    )?);
    Ok(all)
}

pub struct LiteralRow {
    pub name: &'static str,
    pub result: fn() -> DataType,
    pub time_zone: bool,
    pub cells: &'static [&'static str],
}

fn date() -> DataType {
    DataType::Date
}

fn timestamp() -> DataType {
    DataType::Timestamp
}

fn string() -> DataType {
    DataType::string()
}

pub const LITERAL_FUNCTIONS: &[LiteralRow] = &[
    LiteralRow {
        name: "current_date",
        result: date,
        time_zone: true,
        cells: &["name.014", "name.016"],
    },
    LiteralRow {
        name: "current_timestamp",
        result: timestamp,
        time_zone: false,
        cells: &["name.015", "name.017"],
    },
    LiteralRow {
        name: "now",
        result: timestamp,
        time_zone: false,
        cells: &["name.018"],
    },
    LiteralRow {
        name: "current_user",
        result: string,
        time_zone: false,
        cells: &["name.019"],
    },
];

fn literal_declaration(row: &LiteralRow) -> Result<Declaration, Error> {
    let reads = if row.time_zone {
        vec![Facet::TimeZone]
    } else {
        Vec::new()
    };
    Ok(Declaration::new(
        FunctionId::builtin(row.name)?,
        &[],
        Kind::Scalar,
        vec![Signature::of(&[])],
        TypeRule::Data(DataRule {
            arguments: Arguments::Each {
                expected: Vec::new(),
                repeated: None,
                site: None,
            },
            result: ResultType::Fixed((row.result)()),
            nullable: Nullable::Never,
        }),
        Properties {
            determinism: Determinism::FixedPerQuery,
            failure: Failure::NEVER,
            null_intolerant: false,
            foldable: false,
            named_arguments: false,
            reads,
        },
    )?
    .with_display(row.name, CallStyle::Function))
}

#[cfg(test)]
mod tests;
