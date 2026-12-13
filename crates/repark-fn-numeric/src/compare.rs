use repark_error::Condition;
use repark_function_api::{
    Argument, Arguments, Bound, CommonKind, Conversion, Converted, DataRule, Expect, Fill,
    Nullable, Refusal, ResultType, RuleInput, quoted_type,
};
use repark_types::DataType;

use crate::common::{SLOT, nullable_after, orderable};
use crate::rules::{internal, value};

fn not_yet(construct: &str) -> Refusal {
    Refusal::new(
        Condition::ReparkNotSupportedYet,
        vec![
            ("construct", Fill::Text(construct.to_string())),
            ("unit", Fill::Text("FL1".to_string())),
        ],
    )
}

fn numeric(data_type: &DataType) -> bool {
    Expect::Numeric.accepts(data_type)
}

fn same_shape(left: &DataType, right: &DataType) -> bool {
    if let (DataType::Struct(one), DataType::Struct(other)) = (left, right) {
        return one.len() == other.len()
            && one.iter().zip(other.iter()).all(|(a, b)| {
                a.data_type()
                    .equals_ignore_case_and_nullability(b.data_type())
            });
    }
    left.equals_ignore_case_and_nullability(right)
}

fn nested(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Array { .. } | DataType::Map { .. } | DataType::Struct(_)
    )
}

fn comparable(left: &DataType, right: &DataType) -> bool {
    let typed = *left != DataType::Null && *right != DataType::Null;
    let guarded = typed && (nested(left) || nested(right));
    !guarded || same_shape(left, right)
}

fn uncompared() -> Refusal {
    not_yet("equal_null over two types the lookup cannot compare")
}

fn compared(input: &RuleInput<'_>, left: &DataType, right: &DataType) -> Result<DataType, Refusal> {
    if !comparable(left, right) {
        return Err(uncompared());
    }
    let common = if same_shape(left, right) {
        Some(left.clone())
    } else {
        let pair = [left.clone(), right.clone()];
        input.coercion.common(&pair, CommonKind::Wider, input.mode)
    };
    let date_against_number =
        (numeric(left) && *right == DataType::Date) || (*left == DataType::Date && numeric(right));
    match common {
        Some(found) if orderable(&found) => Ok(found),
        Some(_) => Err(not_yet(
            "an equality over a map or a variant inside equal_null",
        )),
        None if date_against_number => Err(Refusal::new(
            Condition::DatatypeMismatchBinaryOpDiffTypes,
            vec![
                ("left", Fill::Text(quoted_type(&left.sql()))),
                ("right", Fill::Text(quoted_type(&right.sql()))),
                (
                    "sqlExpr",
                    Fill::Text(format!("\"({SLOT}0{SLOT} <=> {SLOT}1{SLOT})\"")),
                ),
            ],
        )
        .with_conversions(vec![Conversion::Keep; 2])),
        None => Err(uncompared()),
    }
}

fn toward(input: &RuleInput<'_>, argument: &Argument, common: &DataType) -> Conversion {
    let from = &argument.data_type;
    if same_shape(from, common) {
        return Conversion::Keep;
    }
    if *from == DataType::Null {
        return Conversion::Cast(Converted::null_literal(common.clone()));
    }
    if !matches!((from, common), (DataType::Decimal(_), DataType::Decimal(_))) {
        return Conversion::Keep;
    }
    let may_be_null = input.coercion.may_be_null(from, common, input.mode);
    Conversion::Cast(Converted::new(common.clone(), may_be_null))
}

pub(crate) fn equal_null_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let [left, right] = input.arguments else {
        return Err(internal("two arguments"));
    };
    let common = compared(input, &left.data_type, &right.data_type)?;
    Ok(Bound {
        conversions: vec![toward(input, left, &common), toward(input, right, &common)],
        output: value(DataType::Boolean, false),
    })
}

fn retargeted(input: &RuleInput<'_>, at: usize, current: &Conversion, to: &DataType) -> Conversion {
    let from = input
        .arguments
        .get(at)
        .map_or(DataType::Null, |a| a.data_type.clone());
    match current {
        Conversion::Cast(converted) if converted.data_type != *to => Conversion::Cast(Converted {
            data_type: to.clone(),
            ..converted.clone()
        }),
        Conversion::Keep if from != *to => Conversion::Cast(Converted::new(
            to.clone(),
            input.coercion.may_be_null(&from, to, input.mode),
        )),
        Conversion::Cast(_) | Conversion::Keep => current.clone(),
    }
}

pub(crate) fn nanvl_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let [left, right] = input.arguments else {
        return Err(internal("two arguments"));
    };
    let float = left.data_type == DataType::Float
        && matches!(right.data_type, DataType::Float | DataType::Null);
    let target = if float {
        DataType::Float
    } else {
        DataType::Double
    };
    let either = Expect::OneOf(vec![
        Expect::Exact(DataType::Double),
        Expect::Exact(DataType::Float),
    ]);
    let checked = DataRule {
        arguments: Arguments::Each {
            expected: vec![either.clone(), either],
            repeated: None,
            site: Some(repark_function_api::Site::Implicit),
        },
        result: ResultType::Fixed(target.clone()),
        nullable: Nullable::Arguments,
    }
    .resolve(input)?;
    let conversions: Vec<Conversion> = checked
        .conversions
        .iter()
        .enumerate()
        .map(|(at, current)| retargeted(input, at, current, &target))
        .collect();
    let nullable = nullable_after(input, &conversions, 0) || nullable_after(input, &conversions, 1);
    Ok(Bound {
        conversions,
        output: value(target, nullable),
    })
}
