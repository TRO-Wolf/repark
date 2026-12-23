use std::sync::Arc;

use datafusion::arrow::datatypes::DataType;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{Column, DFSchema, Result, ScalarValue};
use datafusion::logical_expr::expr::{Case, InList, InSubquery, ScalarFunction};
use datafusion::logical_expr::{
    Between, BinaryExpr, Cast, Expr, ExprSchemable, Join, Like, LogicalPlan, LogicalPlanBuilder,
    Operator, Projection, Subquery, Values,
};
use repark_functions::ansi::{guard_nonzero_divisor, spark_ansi_enabled_from_options};
use repark_functions::decimal_legacy::spark_decimal_rule_enabled;

use super::decimal_common_type::{literal_digits, subquery_type};
use super::decimal_float_widen::{compare, function_groups, is_comparison, widen_pair};

const FORMATS: &[&str] = &["format_string", "printf"];
const LOOKUPS: &[&str] = &["array_element", "get_field"];
const NOT_PROMOTED: &[&str] = &["greatest", "ifnull", "least", "nvl"];
const POWERS: &[&str] = &["pow", "power"];
const REMAINDERS: &[&str] = &["mod", "pmod"];
const TRY_ARITHMETIC: &[&str] = &[
    "try_add",
    "try_divide",
    "try_mod",
    "try_multiply",
    "try_subtract",
];

#[derive(Clone, Copy)]
pub(super) struct Typing {
    ansi: bool,
    pub(super) decimals: bool,
}

impl Typing {
    pub(super) fn of(config: &ConfigOptions) -> Self {
        Self {
            ansi: spark_ansi_enabled_from_options(config),
            decimals: spark_decimal_rule_enabled(config),
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Decimal,
    Narrow,
    Double,
    Integer,
    Text,
    Null,
    Other,
}

fn kind_of(data_type: &DataType) -> Kind {
    match data_type {
        DataType::Decimal128(_, _) | DataType::Decimal256(_, _) => Kind::Decimal,
        DataType::Float16 | DataType::Float32 => Kind::Narrow,
        DataType::Float64 => Kind::Double,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => Kind::Text,
        DataType::Null => Kind::Null,
        found if found.is_integer() => Kind::Integer,
        _ => Kind::Other,
    }
}

fn kind(expr: &Expr, schema: &DFSchema) -> Kind {
    expr.get_type(schema)
        .map_or(Kind::Other, |found| kind_of(&found))
}

fn is_arithmetic(op: Operator) -> bool {
    matches!(
        op,
        Operator::Plus | Operator::Minus | Operator::Multiply | Operator::Divide | Operator::Modulo
    )
}

fn pairs(left: Kind, right: Kind, other: Kind) -> bool {
    (left == Kind::Decimal && right == other) || (left == other && right == Kind::Decimal)
}

fn operands_pair(binary: &BinaryExpr, schema: &DFSchema, other: Kind) -> bool {
    let right = kind(&binary.right, schema);
    (right == Kind::Decimal || right == other) && pairs(kind(&binary.left, schema), right, other)
}

fn mixes_text(kinds: &[Kind]) -> bool {
    kinds.contains(&Kind::Decimal) && kinds.contains(&Kind::Text) && !kinds.contains(&Kind::Other)
}

fn promoted_groups(name: &str, arity: usize) -> Option<Vec<Vec<usize>>> {
    if NOT_PROMOTED.contains(&name) {
        return None;
    }
    function_groups(name, arity)
}

fn holds_decimal(data_type: &DataType) -> bool {
    match data_type {
        DataType::Decimal32(_, _)
        | DataType::Decimal64(_, _)
        | DataType::Decimal128(_, _)
        | DataType::Decimal256(_, _) => true,
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::ListView(field)
        | DataType::LargeListView(field)
        | DataType::FixedSizeList(field, _)
        | DataType::Map(field, _) => holds_decimal(field.data_type()),
        DataType::Struct(fields) => fields.iter().any(|field| holds_decimal(field.data_type())),
        DataType::Union(fields, _) => fields
            .iter()
            .any(|(_, field)| holds_decimal(field.data_type())),
        DataType::Dictionary(_, value) => holds_decimal(value),
        DataType::RunEndEncoded(_, value) => holds_decimal(value.data_type()),
        _ => false,
    }
}

fn reaches_decimal(expr: &Expr, schema: &DFSchema) -> bool {
    match expr {
        Expr::Column(column) => schema
            .qualified_field_from_column(column)
            .ok()
            .is_none_or(|(_, field)| holds_decimal(field.data_type())),
        Expr::Literal(value, _) => holds_decimal(&value.data_type()),
        Expr::Cast(cast) => holds_decimal(cast.field.data_type()),
        Expr::TryCast(cast) => holds_decimal(cast.field.data_type()),
        Expr::Alias(_)
        | Expr::BinaryExpr(_)
        | Expr::Like(_)
        | Expr::SimilarTo(_)
        | Expr::Not(_)
        | Expr::IsNotNull(_)
        | Expr::IsNull(_)
        | Expr::IsTrue(_)
        | Expr::IsFalse(_)
        | Expr::IsUnknown(_)
        | Expr::IsNotTrue(_)
        | Expr::IsNotFalse(_)
        | Expr::IsNotUnknown(_)
        | Expr::Negative(_)
        | Expr::Between(_)
        | Expr::Case(_)
        | Expr::InList(_) => false,
        _ => true,
    }
}

pub(super) fn may_hold_decimal(plan: &LogicalPlan, schema: &DFSchema) -> Result<bool> {
    let mut found = false;
    plan.apply_expressions(|expr| {
        found = expr.exists(|node| Ok(reaches_decimal(node, schema)))?;
        Ok(if found {
            TreeNodeRecursion::Stop
        } else {
            TreeNodeRecursion::Continue
        })
    })?;
    Ok(found)
}

pub(super) fn is_candidate(expr: &Expr) -> bool {
    match expr {
        Expr::BinaryExpr(binary) => is_comparison(binary.op) || is_arithmetic(binary.op),
        Expr::InList(_)
        | Expr::Between(_)
        | Expr::Case(_)
        | Expr::InSubquery(_)
        | Expr::Like(_) => true,
        Expr::Cast(cast) => *cast.field.data_type() == DataType::Boolean,
        Expr::TryCast(cast) => *cast.field.data_type() == DataType::Boolean,
        Expr::ScalarFunction(function) => {
            let name = function.func.name();
            name == "nullif"
                || FORMATS.contains(&name)
                || LOOKUPS.contains(&name)
                || POWERS.contains(&name)
                || REMAINDERS.contains(&name)
                || TRY_ARITHMETIC.contains(&name)
                || promoted_groups(name, function.args.len()).is_some()
        }
        _ => false,
    }
}

fn case_results(case: &Case) -> impl Iterator<Item = &Expr> {
    case.when_then_expr
        .iter()
        .map(|(_, then)| then.as_ref())
        .chain(case.else_expr.as_deref())
}

fn lookup_key_type(args: &[Expr], schema: &DFSchema) -> Option<DataType> {
    let [map, lookup] = args else {
        return None;
    };
    let DataType::Map(entries, _) = map.get_type(schema).ok()? else {
        return None;
    };
    let DataType::Struct(fields) = entries.data_type() else {
        return None;
    };
    let key = fields.first()?.data_type();
    let found = lookup.get_type(schema).ok()?;
    let kinds = [kind_of(key), kind_of(&found)];
    (*key != found
        && kinds.contains(&Kind::Decimal)
        && !kinds.contains(&Kind::Other)
        && !kinds.contains(&Kind::Null))
    .then(|| key.clone())
}

fn function_retypes(function: &ScalarFunction, schema: &DFSchema) -> bool {
    let name = function.func.name();
    let kinds = function
        .args
        .iter()
        .map(|arg| kind(arg, schema))
        .collect::<Vec<_>>();
    if POWERS.contains(&name) || FORMATS.contains(&name) {
        return kinds.contains(&Kind::Decimal);
    }
    if LOOKUPS.contains(&name) {
        return lookup_key_type(&function.args, schema).is_some();
    }
    if let [left, right] = kinds.as_slice() {
        if name == "nullif" {
            return pairs(*left, *right, Kind::Text);
        }
        if REMAINDERS.contains(&name) {
            return pairs(*left, *right, Kind::Narrow) || pairs(*left, *right, Kind::Double);
        }
        if TRY_ARITHMETIC.contains(&name) {
            return pairs(*left, *right, Kind::Integer);
        }
    }
    promoted_groups(name, kinds.len()).is_some_and(|groups| {
        groups.iter().any(|group| {
            mixes_text(
                &group
                    .iter()
                    .filter_map(|&position| kinds.get(position).copied())
                    .collect::<Vec<_>>(),
            )
        })
    })
}

pub(super) fn retypes(expr: &Expr, schema: &DFSchema) -> bool {
    match expr {
        Expr::BinaryExpr(binary) if is_comparison(binary.op) => {
            operands_pair(binary, schema, Kind::Text)
        }
        Expr::BinaryExpr(binary) if is_arithmetic(binary.op) => {
            operands_pair(binary, schema, Kind::Narrow)
        }
        Expr::InList(in_list) => mixes_text(
            &std::iter::once(in_list.expr.as_ref())
                .chain(&in_list.list)
                .map(|item| kind(item, schema))
                .collect::<Vec<_>>(),
        ),
        Expr::Between(between) => {
            let operand = kind(&between.expr, schema);
            pairs(operand, kind(&between.low, schema), Kind::Text)
                || pairs(operand, kind(&between.high, schema), Kind::Text)
        }
        Expr::Case(case) => {
            mixes_text(
                &case_results(case)
                    .map(|result| kind(result, schema))
                    .collect::<Vec<_>>(),
            ) || case.expr.as_ref().is_some_and(|operand| {
                let operand = kind(operand, schema);
                case.when_then_expr
                    .iter()
                    .any(|(when, _)| pairs(operand, kind(when, schema), Kind::Text))
            })
        }
        Expr::InSubquery(in_subquery) => {
            subquery_type(&in_subquery.subquery).is_some_and(|column| {
                pairs(
                    kind(&in_subquery.expr, schema),
                    kind_of(&column),
                    Kind::Text,
                )
            })
        }
        Expr::Like(like) => {
            kind(&like.expr, schema) == Kind::Decimal
                || kind(&like.pattern, schema) == Kind::Decimal
        }
        Expr::Cast(cast) => {
            *cast.field.data_type() == DataType::Boolean
                && kind(&cast.expr, schema) == Kind::Decimal
        }
        Expr::TryCast(cast) => {
            *cast.field.data_type() == DataType::Boolean
                && kind(&cast.expr, schema) == Kind::Decimal
        }
        Expr::ScalarFunction(function) => function_retypes(function, schema),
        _ => false,
    }
}

fn text_keys(join: &Join) -> Vec<bool> {
    join.on
        .iter()
        .map(|(left, right)| {
            pairs(
                kind(left, join.left.schema()),
                kind(right, join.right.schema()),
                Kind::Text,
            )
        })
        .collect()
}

pub(super) fn keys_retype(join: &Join) -> bool {
    text_keys(join).contains(&true)
}

pub(super) fn rewrite_keys(mut join: Join) -> Join {
    let chosen = text_keys(&join);
    for ((left, right), chosen) in join.on.iter_mut().zip(chosen) {
        if chosen {
            *left = cast_to(left.clone(), join.left.schema(), &DataType::Float64);
            *right = cast_to(right.clone(), join.right.schema(), &DataType::Float64);
        }
    }
    join
}

fn cast_to(expr: Expr, schema: &DFSchema, target: &DataType) -> Expr {
    match expr.get_type(schema) {
        Ok(found) if found != *target && kind_of(&found) != Kind::Null => {
            Expr::Cast(Cast::new(Box::new(expr), target.clone()))
        }
        _ => expr,
    }
}

fn cast_decimal(expr: Expr, schema: &DFSchema, target: &DataType) -> Expr {
    if kind(&expr, schema) == Kind::Decimal {
        return cast_to(expr, schema, target);
    }
    expr
}

fn cast_decimals(args: Vec<Expr>, schema: &DFSchema, target: &DataType) -> Vec<Expr> {
    args.into_iter()
        .map(|arg| cast_decimal(arg, schema, target))
        .collect()
}

fn compared(left: Expr, right: Expr, schema: &DFSchema, typing: Typing) -> (Expr, Expr) {
    if pairs(kind(&left, schema), kind(&right, schema), Kind::Text) {
        return (
            cast_to(left, schema, &DataType::Float64),
            cast_to(right, schema, &DataType::Float64),
        );
    }
    widen_pair(left, right, schema, typing.decimals)
}

fn promoted_type(typing: Typing) -> DataType {
    if typing.ansi {
        DataType::Float64
    } else {
        DataType::Utf8
    }
}

fn promote(exprs: Vec<Expr>, schema: &DFSchema, typing: Typing) -> Vec<Expr> {
    let kinds = exprs
        .iter()
        .map(|expr| kind(expr, schema))
        .collect::<Vec<_>>();
    if !mixes_text(&kinds) {
        return exprs;
    }
    let target = promoted_type(typing);
    exprs
        .into_iter()
        .map(|expr| cast_to(expr, schema, &target))
        .collect()
}

fn rewrite_between(between: Between, schema: &DFSchema, typing: Typing) -> Expr {
    let Between {
        expr,
        negated,
        low,
        high,
    } = between;
    let (lower, low) = compared(*expr.clone(), *low, schema, typing);
    let (upper, high) = compared(*expr, *high, schema, typing);
    if lower == upper {
        return Expr::Between(Between::new(
            Box::new(lower),
            negated,
            Box::new(low),
            Box::new(high),
        ));
    }
    let both = compare(
        compare(lower, Operator::GtEq, low),
        Operator::And,
        compare(upper, Operator::LtEq, high),
    );
    if negated {
        Expr::Not(Box::new(both))
    } else {
        both
    }
}

fn rewrite_case(case: Case, schema: &DFSchema, typing: Typing) -> Expr {
    let Case {
        expr,
        when_then_expr,
        else_expr,
    } = case;
    let (whens, mut results): (Vec<Expr>, Vec<Expr>) = when_then_expr
        .into_iter()
        .map(|(when, then)| (*when, *then))
        .unzip();
    let has_else = else_expr.is_some();
    results.extend(else_expr.map(|other| *other));
    let mut results = promote(results, schema, typing);
    let else_expr = if has_else {
        results.pop().map(Box::new)
    } else {
        None
    };
    let searched = expr.as_ref().is_some_and(|operand| {
        let operand = kind(operand, schema);
        whens
            .iter()
            .any(|when| pairs(operand, kind(when, schema), Kind::Text))
    });
    let (expr, whens) = match expr {
        Some(operand) if searched => (
            None,
            whens
                .into_iter()
                .map(|when| {
                    let (left, right) = compared(*operand.clone(), when, schema, typing);
                    compare(left, Operator::Eq, right)
                })
                .collect(),
        ),
        other => (other, whens),
    };
    Expr::Case(Case::new(
        expr,
        whens
            .into_iter()
            .zip(results)
            .map(|(when, then)| (Box::new(when), Box::new(then)))
            .collect(),
        else_expr,
    ))
}

fn rewrite_in_subquery(in_subquery: InSubquery, schema: &DFSchema, typing: Typing) -> Result<Expr> {
    let InSubquery {
        expr,
        subquery,
        negated,
    } = in_subquery;
    let target = promoted_type(typing);
    let input = Arc::clone(&subquery.subquery);
    let columns = input
        .schema()
        .iter()
        .map(|(qualifier, field)| {
            let column = Expr::Column(Column::new(qualifier.cloned(), field.name()));
            cast_to(column, input.schema(), &target)
                .alias_qualified(qualifier.cloned(), field.name())
        })
        .collect::<Vec<_>>();
    let projected = LogicalPlan::Projection(Projection::try_new(columns, input)?);
    Ok(Expr::InSubquery(InSubquery::new(
        Box::new(cast_to(*expr, schema, &target)),
        Subquery {
            subquery: Arc::new(projected),
            ..subquery
        },
        negated,
    )))
}

fn rewrite_try_operand(operand: Expr, schema: &DFSchema) -> Expr {
    let precision = match operand.get_type(schema) {
        Ok(DataType::Int8 | DataType::UInt8) => 3,
        Ok(DataType::Int16 | DataType::UInt16) => 5,
        Ok(DataType::Int32 | DataType::UInt32) => 10,
        Ok(DataType::Int64 | DataType::UInt64) => 20,
        _ => return operand,
    };
    let precision = literal_digits(&operand)
        .and_then(|digits| u8::try_from(digits).ok())
        .unwrap_or(precision);
    cast_to(operand, schema, &DataType::Decimal128(precision, 0))
}

fn rewrite_function(function: ScalarFunction, schema: &DFSchema, typing: Typing) -> Expr {
    let ScalarFunction { func, mut args } = function;
    let name = func.name();
    if name == "nullif" && args.len() == 2 {
        let second = args.remove(1);
        let value = args.remove(0);
        let (left, right) = compared(value.clone(), second, schema, typing);
        return Expr::Case(Case::new(
            None,
            vec![(
                Box::new(compare(left, Operator::Eq, right)),
                Box::new(Expr::Literal(ScalarValue::Null, None)),
            )],
            Some(Box::new(value)),
        ));
    }
    if FORMATS.contains(&name) {
        args = cast_decimals(args, schema, &DataType::Utf8);
    } else if LOOKUPS.contains(&name) {
        if let Some(key) = lookup_key_type(&args, schema)
            && let Some(lookup) = args.pop()
        {
            args.push(cast_to(lookup, schema, &key));
            return repark_functions::collection::element_at_udf().call(args);
        }
    } else if POWERS.contains(&name) || REMAINDERS.contains(&name) {
        args = cast_decimals(args, schema, &DataType::Float64);
        if REMAINDERS.contains(&name)
            && typing.ansi
            && let Some(divisor) = args.pop()
        {
            args.push(guard_nonzero_divisor(divisor));
        }
    } else if TRY_ARITHMETIC.contains(&name) {
        args = args
            .into_iter()
            .map(|arg| rewrite_try_operand(arg, schema))
            .collect();
    } else if let Some(groups) = promoted_groups(name, args.len()) {
        for group in groups {
            let chosen = group
                .iter()
                .filter_map(|&position| args.get(position).cloned())
                .collect::<Vec<_>>();
            for (position, promoted) in group.into_iter().zip(promote(chosen, schema, typing)) {
                if let Some(slot) = args.get_mut(position) {
                    *slot = promoted;
                }
            }
        }
    }
    Expr::ScalarFunction(ScalarFunction::new_udf(func, args))
}

fn is_not_zero(expr: Expr, schema: &DFSchema) -> Expr {
    let zero = match expr.get_type(schema) {
        Ok(DataType::Decimal128(precision, scale)) => {
            ScalarValue::Decimal128(Some(0), precision, scale)
        }
        _ => ScalarValue::Decimal128(Some(0), 1, 0),
    };
    compare(expr, Operator::NotEq, Expr::Literal(zero, None))
}

pub(super) fn rewrite_expr(
    expr: Expr,
    schema: &DFSchema,
    typing: Typing,
) -> Result<Transformed<Expr>> {
    if !is_candidate(&expr) || !retypes(&expr, schema) {
        return Ok(Transformed::no(expr));
    }
    let rewritten = match expr {
        Expr::BinaryExpr(BinaryExpr { left, op, right }) => {
            let (left, right) = if is_comparison(op) {
                compared(*left, *right, schema, typing)
            } else {
                (
                    cast_decimal(*left, schema, &DataType::Float64),
                    cast_decimal(*right, schema, &DataType::Float64),
                )
            };
            compare(left, op, right)
        }
        Expr::InList(InList {
            expr,
            list,
            negated,
        }) => {
            let mut promoted =
                promote(std::iter::once(*expr).chain(list).collect(), schema, typing);
            let expr = promoted.remove(0);
            Expr::InList(InList::new(Box::new(expr), promoted, negated))
        }
        Expr::Between(between) => rewrite_between(between, schema, typing),
        Expr::Case(case) => rewrite_case(case, schema, typing),
        Expr::InSubquery(in_subquery) => rewrite_in_subquery(in_subquery, schema, typing)?,
        Expr::Like(like) => Expr::Like(Like::new(
            like.negated,
            Box::new(cast_decimal(*like.expr, schema, &DataType::Utf8)),
            Box::new(cast_decimal(*like.pattern, schema, &DataType::Utf8)),
            like.escape_char,
            like.case_insensitive,
        )),
        Expr::Cast(cast) => is_not_zero(*cast.expr, schema),
        Expr::TryCast(cast) => is_not_zero(*cast.expr, schema),
        Expr::ScalarFunction(function) => rewrite_function(function, schema, typing),
        other => return Ok(Transformed::no(other)),
    };
    Ok(Transformed::yes(rewritten))
}

pub(super) fn typed_values(values: Values) -> Result<LogicalPlan> {
    let empty = DFSchema::empty();
    let typed = values.values.iter().all(|row| {
        row.iter()
            .zip(values.schema.fields())
            .all(|(cell, field)| match cell.get_type(&empty) {
                Ok(found) => found == *field.data_type() || found == DataType::Null,
                Err(_) => true,
            })
    });
    if typed {
        return Ok(LogicalPlan::Values(values));
    }
    LogicalPlanBuilder::values(values.values)?.build()
}

#[cfg(test)]
mod tests;
