use repark_error::Condition;
use repark_function_api::{Bound, Expect, Fill, Refusal, RuleInput, quoted_type};
use repark_types::DataType;

use super::steps::{
    Ctx, Side, ansi, ansi_strings, bound, decimal_precision, implicit_casts, is_interval,
    is_numeric, is_string, nullable_after, sides,
};
use super::table::{Arith, Family, OperatorRow, Result as Out, row};
use crate::common::adjusted;

fn diff_types(left: &DataType, right: &DataType) -> Refusal {
    Refusal::new(
        Condition::DatatypeMismatchBinaryOpDiffTypes,
        vec![
            ("left", Fill::Text(quoted_type(&left.sql()))),
            ("right", Fill::Text(quoted_type(&right.sql()))),
            ("sqlExpr", Fill::Call),
        ],
    )
}

fn wrong_type(accepts: &Expect, found: &DataType) -> Refusal {
    Refusal::new(
        Condition::DatatypeMismatchBinaryOpWrongType,
        vec![
            ("inputType", Fill::Text(accepts.required_text())),
            ("actualDataType", Fill::Text(quoted_type(&found.sql()))),
            ("sqlExpr", Fill::Call),
        ],
    )
}

fn ordering(function: &str, found: &DataType) -> Refusal {
    Refusal::new(
        Condition::DatatypeMismatchInvalidOrderingType,
        vec![
            ("functionName", Fill::Text(format!("`{function}`"))),
            ("dataType", Fill::Text(quoted_type(&found.sql()))),
            ("sqlExpr", Fill::Call),
        ],
    )
}

fn legacy_strings(all: &mut [Side], comparison: bool) -> bool {
    let [left, right] = all else {
        return false;
    };
    let (l, r) = (left.data_type.clone(), right.data_type.clone());
    if !comparison {
        let mut changed = false;
        if is_string(&l) && !is_interval(&r) {
            left.cast(&DataType::Double);
            changed = true;
        }
        if is_string(&r) && !is_interval(&l) {
            right.cast(&DataType::Double);
            changed = true;
        }
        return changed;
    }
    let Some(target) = comparison_type(&l, &r) else {
        return false;
    };
    if l == target && r == target {
        return false;
    }
    for side in all.iter_mut() {
        if matches!(side.data_type, DataType::Null) {
            side.data_type = target.clone();
            side.null_literal = true;
        } else {
            side.cast(&target);
        }
    }
    true
}

pub(crate) fn orderable(data_type: &DataType) -> bool {
    let mut pending = vec![data_type];
    while let Some(current) = pending.pop() {
        match current {
            DataType::Map { .. }
            | DataType::Variant
            | DataType::CalendarInterval
            | DataType::Geometry(_)
            | DataType::Geography(_) => return false,
            DataType::Array { element, .. } => pending.push(element),
            DataType::Struct(fields) => {
                pending.extend(fields.iter().map(repark_types::Field::data_type));
            }
            DataType::Null
            | DataType::Boolean
            | DataType::Byte
            | DataType::Short
            | DataType::Integer
            | DataType::Long
            | DataType::Float
            | DataType::Double
            | DataType::Decimal(_)
            | DataType::String(_)
            | DataType::Char(_)
            | DataType::Varchar(_)
            | DataType::Binary
            | DataType::Date
            | DataType::Timestamp
            | DataType::TimestampNtz
            | DataType::TimestampNs
            | DataType::TimestampTzNs
            | DataType::Time(_)
            | DataType::YearMonthInterval(_)
            | DataType::DayTimeInterval(_) => {}
        }
    }
    true
}

fn comparison_type(left: &DataType, right: &DataType) -> Option<DataType> {
    let promotes = |t: &DataType| {
        super::steps::atomic(t)
            && !matches!(
                t,
                DataType::YearMonthInterval(_) | DataType::DayTimeInterval(_) | DataType::String(_)
            )
    };
    match (left, right) {
        (DataType::String(_), DataType::Date) | (DataType::Date, DataType::String(_)) => {
            Some(DataType::Date)
        }
        (DataType::String(_) | DataType::Date, DataType::Timestamp)
        | (DataType::Timestamp, DataType::String(_) | DataType::Date) => Some(DataType::Timestamp),
        (DataType::String(_), DataType::Null) => Some(left.clone()),
        (DataType::Null, DataType::String(_)) => Some(right.clone()),
        (DataType::Decimal(d), DataType::String(_))
        | (DataType::String(_), DataType::Decimal(d))
            if d.scale() > 0 =>
        {
            Some(DataType::Double)
        }
        (DataType::String(a), DataType::String(b)) => (a == b).then(|| left.clone()),
        (DataType::String(_), other) | (other, DataType::String(_)) if promotes(other) => {
            Some(other.clone())
        }
        _ => None,
    }
}

fn decimal_comparison(all: &mut [Side]) -> bool {
    let [left, right] = all else {
        return false;
    };
    match (&left.data_type, &right.data_type) {
        (DataType::Decimal(a), DataType::Decimal(b)) if a != b => {
            let target = crate::common::wider_decimal(*a, *b);
            left.cast(&target);
            right.cast(&target);
            true
        }
        _ => false,
    }
}

fn boolean_equality(all: &mut [Side]) -> bool {
    let [left, right] = all else {
        return false;
    };
    match (&left.data_type, &right.data_type) {
        (DataType::Boolean, other) if is_numeric(other) => {
            let target = other.clone();
            left.cast(&target);
            true
        }
        (other, DataType::Boolean) if is_numeric(other) => {
            let target = other.clone();
            right.cast(&target);
            true
        }
        _ => false,
    }
}

fn division(all: &mut [Side], integral: bool) -> bool {
    let numeric_or_null = |t: &DataType| is_numeric(t) || matches!(t, DataType::Null);
    if integral {
        let mut changed = false;
        for side in all.iter_mut() {
            if matches!(
                side.data_type,
                DataType::Byte | DataType::Short | DataType::Integer
            ) {
                side.cast(&DataType::Long);
                changed = true;
            }
        }
        return changed;
    }
    let [left, right] = all else {
        return false;
    };
    let result = &left.data_type;
    if matches!(result, DataType::Double | DataType::Decimal(_)) {
        return false;
    }
    if numeric_or_null(&left.data_type) && numeric_or_null(&right.data_type) {
        for side in [left, right] {
            side.force(&DataType::Double);
        }
        return true;
    }
    false
}

fn coerce(row: &OperatorRow, all: &mut [Side], ctx: &Ctx<'_>) {
    let ansi = ctx.ansi;
    let accepts = row.accepts.expect();
    for _ in 0..8 {
        let mut changed = false;
        changed |= if ansi {
            ansi_strings(all)
        } else if row.family == Family::Logic {
            false
        } else {
            legacy_strings(all, row.family == Family::Comparison)
        };
        if row.family == Family::Comparison {
            changed |= decimal_comparison(all);
        }
        changed |= decimal_precision(all);
        if row.family == Family::Comparison && !ansi && row.equality {
            changed |= boolean_equality(all);
        }
        if row.family == Family::Arithmetic(Arith::Divide) {
            changed |= division(all, false);
        }
        if row.family == Family::Arithmetic(Arith::IntegralDivide) {
            changed |= division(all, true);
        }
        changed |= implicit_casts(all, &accepts, ctx);
        if !changed {
            break;
        }
    }
    let same = match all {
        [left, right] => left.data_type == right.data_type,
        _ => false,
    };
    if same
        && !accepts.accepts(&DataType::Null)
        && let Some(target) = crate::coercion::default_concrete(&accepts)
    {
        for side in all.iter_mut() {
            if matches!(side.data_type, DataType::Null) {
                side.data_type = target.clone();
                side.null_literal = true;
            }
        }
    }
}

fn arithmetic_type(arith: Arith, left: &DataType, right: &DataType) -> DataType {
    let (DataType::Decimal(a), DataType::Decimal(b)) = (left, right) else {
        return match arith {
            Arith::Divide => DataType::Double,
            Arith::IntegralDivide => DataType::Long,
            Arith::Add | Arith::Subtract | Arith::Multiply | Arith::Remainder => left.clone(),
        };
    };
    let (p1, s1) = (i32::from(a.precision()), i32::from(a.scale()));
    let (p2, s2) = (i32::from(b.precision()), i32::from(b.scale()));
    match arith {
        Arith::Add | Arith::Subtract => {
            let scale = s1.max(s2);
            adjusted((p1 - s1).max(p2 - s2) + scale + 1, scale)
        }
        Arith::Multiply => adjusted(p1 + p2 + 1, s1 + s2),
        Arith::Divide => {
            let scale = 6.max(s1 + p2 + 1);
            adjusted(p1 - s1 + s2 + scale, scale)
        }
        Arith::Remainder => {
            let scale = s1.max(s2);
            adjusted((p1 - s1).min(p2 - s2) + scale, scale)
        }
        Arith::IntegralDivide => DataType::Long,
    }
}

pub fn chained(name: &str, all: &mut [Side], ctx: &Ctx<'_>) -> Vec<Option<DataType>> {
    let Some(row) = row(name) else {
        return vec![None; all.len()];
    };
    if super::datetime::rewrite(row, all, ctx.ansi).is_none() {
        coerce(row, all, ctx);
    }
    all.iter()
        .map(|side| match side.steps.as_slice() {
            [first, _, ..] => Some(first.clone()),
            [] | [_] => None,
        })
        .collect()
}

fn first_steps(all: &[Side]) -> Vec<Option<DataType>> {
    all.iter()
        .map(|side| match side.steps.first() {
            Some(first) if !side.null_literal => Some(first.clone()),
            Some(_) | None => None,
        })
        .collect()
}

fn nanvl_steps(all: &[Side]) -> Vec<Option<DataType>> {
    match all {
        [left, right] if right.data_type == DataType::Null => {
            vec![None, Some(left.data_type.clone())]
        }
        _ => vec![None; all.len()],
    }
}

pub fn replaced(name: &str, all: &mut [Side], ctx: &Ctx<'_>) -> Option<Vec<Option<DataType>>> {
    match name {
        "equal_null" if all.len() == 2 => {
            coerce(row("<=>")?, all, ctx);
            Some(first_steps(all))
        }
        "nanvl" => Some(nanvl_steps(all)),
        _ => None,
    }
}

pub fn binary(name: &str, input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let Some(row) = row(name) else {
        return Err(Refusal::new(
            Condition::InternalError,
            vec![("message", Fill::Text(format!("no operator row for {name}")))],
        ));
    };
    let ansi = ansi(input);
    let mut all = sides(input);
    if let Some(found) = super::datetime::rewrite(row, &mut all, ansi) {
        return found;
    }
    let ctx = Ctx {
        ansi,
        coercion: input.coercion,
        mode: input.mode,
    };
    coerce(row, &mut all, &ctx);
    let [left, right] = all.as_slice() else {
        return Err(Refusal::new(
            Condition::InternalError,
            vec![(
                "message",
                Fill::Text("a binary operator takes two arguments".to_string()),
            )],
        ));
    };
    let (l, r) = (&left.data_type, &right.data_type);
    let converted = super::steps::conversions(&all);
    if row.family == Family::Comparison && crate::collation::conflict(l, r) {
        return Err(Refusal::new(
            Condition::IndeterminateCollationInExpression,
            vec![("expr", Fill::Call)],
        )
        .with_conversions(converted));
    }
    let decimals = matches!((l, r), (DataType::Decimal(_), DataType::Decimal(_)))
        && matches!(row.family, Family::Arithmetic(_));
    let same = if row.family == Family::Comparison {
        l.equals_structurally(r, true)
    } else {
        l.equals_ignore_case_and_nullability(r)
    };
    if !same && !decimals {
        return Err(diff_types(l, r).with_conversions(converted));
    }
    let accepts = row.accepts.expect();
    if !accepts.accepts(l) {
        return Err(wrong_type(&accepts, l).with_conversions(converted));
    }
    let any_null = nullable_after(left) || nullable_after(right);
    let (data_type, nullable) = match row.result {
        Out::Boolean => {
            if row.ordered && !orderable(l) {
                return Err(ordering(row.symbol, l).with_conversions(converted));
            }
            (DataType::Boolean, !row.null_safe && any_null)
        }
        Out::Same => (l.clone(), any_null),
        Out::Arith(arith) => {
            let data_type = arithmetic_type(arith, l, r);
            let nullable = match arith {
                Arith::Divide | Arith::Remainder | Arith::IntegralDivide => true,
                Arith::Add | Arith::Subtract | Arith::Multiply => {
                    any_null || (matches!(data_type, DataType::Decimal(_)) && !ansi)
                }
            };
            (data_type, nullable)
        }
    };
    Ok(bound(&all, data_type, nullable))
}
