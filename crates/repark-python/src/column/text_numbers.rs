use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::sync::{Arc, OnceLock};

use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::metadata::FieldMetadata;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion::common::{DFSchema, Result, TableReference};
use datafusion::error::DataFusionError;
use datafusion::logical_expr::{Cast, Expr, LogicalPlan, LogicalPlanBuilder, Subquery};
use datafusion::prelude::SessionContext;
use datafusion::scalar::ScalarValue;
use repark_spark::spark_literal_typing::{LiteralRewrite, retype_literals};
use repark_spark::values_marker::values_cell_argument;

use super::expr_build::{missing_column, sql_context, strip_outer_alias};

const TEXT: &str = "repark.text";
const TEXT_NUMBER: &str = "repark.text_number";
const PLAIN: &str = "plain";
const NEGATIVE_ZERO: &str = "negative_zero";
const MAX_DISCOVERED_COLUMNS: usize = 64;

static DOUBLE_CONTEXT: OnceLock<SessionContext> = OnceLock::new();

fn double_context(context: &SessionContext) -> &'static SessionContext {
    DOUBLE_CONTEXT.get_or_init(|| {
        let mut state = context.state();
        state
            .config_mut()
            .options_mut()
            .sql_parser
            .parse_float_as_decimal = false;
        SessionContext::new_with_state(state)
    })
}

fn is_decimal(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Decimal128(_, _) | DataType::Decimal256(_, _)
    )
}

fn is_decimal_node(expr: &Expr) -> bool {
    match expr {
        Expr::Literal(value, _) => is_decimal(&value.data_type()),
        Expr::Cast(cast) => is_decimal(cast.field.data_type()),
        Expr::TryCast(cast) => is_decimal(cast.field.data_type()),
        _ => false,
    }
}

fn plan_has(plan: &LogicalPlan, wanted: &dyn Fn(&Expr) -> bool) -> Result<bool> {
    let mut found = false;
    plan.apply_with_subqueries(|node| {
        node.apply_expressions(|expr| {
            found = expr.exists(|inner| Ok(wanted(inner)))?;
            Ok(if found {
                TreeNodeRecursion::Stop
            } else {
                TreeNodeRecursion::Continue
            })
        })
    })?;
    Ok(found)
}

pub(super) fn holds_decimal(plan: &LogicalPlan) -> Result<bool> {
    plan_has(plan, &is_decimal_node)
}

fn subquery_of(expr: &Expr) -> Option<&Subquery> {
    match expr {
        Expr::ScalarSubquery(subquery) => Some(subquery),
        Expr::Exists(exists) => Some(&exists.subquery),
        Expr::InSubquery(in_subquery) => Some(&in_subquery.subquery),
        Expr::SetComparison(comparison) => Some(&comparison.subquery),
        _ => None,
    }
}

fn any_node(expr: &Expr, wanted: &dyn Fn(&Expr) -> bool) -> Result<bool> {
    expr.exists(|node| {
        if wanted(node) {
            return Ok(true);
        }
        subquery_of(node).map_or(Ok(false), |subquery| plan_has(&subquery.subquery, wanted))
    })
}

fn has_tag(metadata: &FieldMetadata) -> bool {
    let tags = metadata.inner();
    tags.contains_key(TEXT_NUMBER) || tags.contains_key(TEXT)
}

fn is_tagged(expr: &Expr) -> bool {
    matches!(expr, Expr::Literal(_, Some(metadata)) if has_tag(metadata))
}

fn is_decimal_number(expr: &Expr) -> bool {
    matches!(expr, Expr::Literal(value, _) if is_decimal(&value.data_type()))
}

fn is_decimal_zero(expr: &Expr) -> bool {
    matches!(expr, Expr::Literal(value, _) if double_of(value) == Some(0.0))
}

#[allow(clippy::missing_errors_doc)]
pub(crate) fn has_double_reading(expr: &Expr) -> Result<bool> {
    any_node(expr, &is_tagged)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Types {
    Kept,
    Changed,
}

fn rewrite_subquery(
    subquery: Subquery,
    literal: &LiteralRewrite<'_>,
    types: Types,
) -> Result<Subquery> {
    let plan = Arc::unwrap_or_clone(subquery.subquery);
    let plan = match types {
        Types::Changed => retype_literals(plan, literal)?,
        Types::Kept => plan
            .transform_up_with_subqueries(|node| {
                node.map_expressions(|expr| expr.transform_up(literal))
            })
            .data()?,
    };
    Ok(Subquery {
        subquery: Arc::new(plan),
        ..subquery
    })
}

fn rewrite_literals(expr: Expr, literal: &LiteralRewrite<'_>, types: Types) -> Result<Expr> {
    expr.transform_up(|node| {
        Ok(match node {
            Expr::Literal(_, _) => literal(node)?,
            Expr::ScalarSubquery(subquery) => Transformed::yes(Expr::ScalarSubquery(
                rewrite_subquery(subquery, literal, types)?,
            )),
            Expr::Exists(mut exists) => {
                exists.subquery = rewrite_subquery(exists.subquery, literal, types)?;
                Transformed::yes(Expr::Exists(exists))
            }
            Expr::InSubquery(mut in_subquery) => {
                in_subquery.subquery = rewrite_subquery(in_subquery.subquery, literal, types)?;
                Transformed::yes(Expr::InSubquery(in_subquery))
            }
            Expr::SetComparison(mut comparison) => {
                comparison.subquery = rewrite_subquery(comparison.subquery, literal, types)?;
                Transformed::yes(Expr::SetComparison(comparison))
            }
            other => Transformed::no(other),
        })
    })
    .data()
}

fn double_of(value: &ScalarValue) -> Option<f64> {
    match value {
        ScalarValue::Decimal128(Some(unscaled), _, scale) => {
            format!("{unscaled}e{}", -i32::from(*scale)).parse().ok()
        }
        ScalarValue::Decimal256(Some(unscaled), _, scale) => {
            format!("{unscaled}e{}", -i32::from(*scale)).parse().ok()
        }
        _ => None,
    }
}

fn zero_signs(double: Expr) -> Result<VecDeque<bool>> {
    let signs = RefCell::new(VecDeque::new());
    rewrite_literals(
        double,
        &|node| {
            if let Expr::Literal(ScalarValue::Float64(Some(value)), _) = &node {
                signs
                    .borrow_mut()
                    .push_back(*value == 0.0 && value.is_sign_negative());
            }
            Ok(Transformed::no(node))
        },
        Types::Kept,
    )?;
    Ok(signs.into_inner())
}

fn tagged(expr: Expr, negative_zeros: VecDeque<bool>, text: Option<&str>) -> Result<Expr> {
    let negative_zeros = RefCell::new(negative_zeros);
    rewrite_literals(
        expr,
        &|node| {
            let Expr::Literal(value, _) = &node else {
                return Ok(Transformed::no(node));
            };
            let mut tags = BTreeMap::new();
            if let Some(double) = double_of(value) {
                let negative = negative_zeros.borrow_mut().pop_front().unwrap_or(false);
                let reading = if negative && double == 0.0 {
                    NEGATIVE_ZERO
                } else {
                    PLAIN
                };
                tags.insert(TEXT_NUMBER.to_string(), reading.to_string());
            }
            if let Some(text) = text {
                tags.insert(TEXT.to_string(), text.to_string());
            }
            if tags.is_empty() {
                return Ok(Transformed::no(node));
            }
            Ok(Transformed::yes(Expr::Literal(
                value.clone(),
                Some(FieldMetadata::new(tags)),
            )))
        },
        Types::Kept,
    )
}

#[allow(clippy::missing_errors_doc)]
pub(crate) fn read_for_door(expr: Expr, spark_door: bool) -> Result<Expr> {
    if !has_double_reading(&expr)? {
        return Ok(expr);
    }
    if spark_door {
        return rewrite_literals(expr, &|node| Ok(untagged(node)), Types::Kept);
    }
    rewrite_literals(with_eager_texts(expr)?, &as_double, Types::Changed)
}

fn texts_of(expr: Expr) -> Result<(Expr, BTreeSet<String>)> {
    let texts = RefCell::new(BTreeSet::new());
    let expr = rewrite_literals(
        expr,
        &|node| {
            if let Expr::Literal(_, Some(metadata)) = &node
                && let Some(text) = metadata.inner().get(TEXT)
            {
                texts.borrow_mut().insert(text.clone());
            }
            Ok(Transformed::no(node))
        },
        Types::Kept,
    )?;
    Ok((expr, texts.into_inner()))
}

fn with_eager_texts(expr: Expr) -> Result<Expr> {
    let (mut expr, texts) = texts_of(expr)?;
    if texts.is_empty() {
        return Ok(expr);
    }
    let context = sql_context("", true)?;
    for text in texts {
        let written = strip_outer_alias(parse_unresolved_expr(&context, &text)?);
        let Some(eager) = eager_double(double_context(&context), &text)? else {
            continue;
        };
        expr = expr
            .transform_down(|node| {
                Ok(if node == written {
                    Transformed::new(eager.clone(), true, TreeNodeRecursion::Jump)
                } else {
                    Transformed::no(node)
                })
            })
            .data()?;
    }
    Ok(expr)
}

fn eager_double(context: &SessionContext, text: &str) -> Result<Option<Expr>> {
    let parsed = strip_outer_alias(fragment_logical_expr(context, text, &DFSchema::empty())?);
    let grouped = parsed.exists(|node| {
        Ok(matches!(
            node,
            Expr::AggregateFunction(_) | Expr::WindowFunction(_)
        ))
    })?;
    if grouped {
        return Ok(None);
    }
    let plan = LogicalPlanBuilder::empty(true).project([parsed])?.build()?;
    let plan = repark_functions::analyze_eagerly(&context.state(), plan)?;
    let LogicalPlan::Projection(projection) = &plan else {
        return Ok(None);
    };
    let viewed = plan.schema().field(0).data_type() == &DataType::Utf8View;
    Ok(projection.expr.first().cloned().map(|expr| {
        let expr = strip_outer_alias(expr);
        if viewed {
            Expr::Cast(Cast::new(Box::new(expr), DataType::Utf8))
        } else {
            expr
        }
    }))
}

fn untagged(node: Expr) -> Transformed<Expr> {
    match node {
        Expr::Literal(value, Some(metadata)) if has_tag(&metadata) => {
            Transformed::yes(Expr::Literal(value, None))
        }
        other => Transformed::no(other),
    }
}

fn as_double(node: Expr) -> Result<Transformed<Expr>> {
    if let Expr::Cast(cast) = &node
        && let Some(cell) = values_cell_argument(&cast.expr)
    {
        return Ok(Transformed::yes(cell.clone()));
    }
    let Expr::Literal(value, Some(metadata)) = &node else {
        return Ok(Transformed::no(node));
    };
    let Some(reading) = metadata.inner().get(TEXT_NUMBER) else {
        return Ok(untagged(node));
    };
    let double = double_of(value).ok_or_else(|| {
        DataFusionError::Internal(format!("a text number has no double reading: {value}"))
    })?;
    let double = if reading == NEGATIVE_ZERO {
        -double
    } else {
        double
    };
    Ok(Transformed::yes(Expr::Literal(
        ScalarValue::Float64(Some(double)),
        None,
    )))
}

fn fragment_logical_expr(context: &SessionContext, sql: &str, schema: &DFSchema) -> Result<Expr> {
    let state = context.state();
    let dialect = state.config().options().sql_parser.dialect;
    let mut parsed = state.sql_to_expr_with_alias(sql, &dialect)?;
    repark_core::PreExecute::regroup_expr(&mut parsed.expr, &state).map_or(Ok(()), Err)?;
    repark_spark::values_marker::mark_fragment_cells(&mut parsed.expr);
    repark_spark::values_marker::lower_fragment_timestamp_ntz_casts(&mut parsed.expr);
    state.create_logical_expr_from_sql_expr(parsed, schema)
}

pub(super) fn parse_unresolved_expr(context: &SessionContext, canonical: &str) -> Result<Expr> {
    let mut qualified: Vec<(Option<TableReference>, Arc<Field>)> = Vec::new();
    loop {
        let schema =
            DFSchema::new_with_metadata(qualified.clone(), HashMap::new()).map_err(|error| {
                DataFusionError::Plan(format!("F.expr discovered-column schema failed: {error}"))
            })?;
        match fragment_logical_expr(context, canonical, &schema) {
            Ok(expr)
                if any_node(&expr, &is_decimal_number)?
                    || (qualified.is_empty() && any_node(&expr, &is_decimal_node)?) =>
            {
                let signs = if any_node(&expr, &is_decimal_zero)? {
                    zero_signs(fragment_logical_expr(
                        double_context(context),
                        canonical,
                        &schema,
                    )?)?
                } else {
                    VecDeque::new()
                };
                let text = qualified.is_empty().then_some(canonical);
                return tagged(expr, signs, text);
            }
            Ok(expr) => return Ok(expr),
            Err(error) => {
                let Some((relation, name)) = missing_column(&error) else {
                    return Err(error);
                };
                let next = (relation, Arc::new(Field::new(name, DataType::Utf8, true)));
                if qualified.len() >= MAX_DISCOVERED_COLUMNS || qualified.contains(&next) {
                    return Err(error);
                }
                qualified.push(next);
            }
        }
    }
}

#[cfg(test)]
mod tests;
