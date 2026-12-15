use repark_error::Condition;
use repark_function_api::{
    Bound, Conversion, DataRule, Expect, Fill, Nullable, Output, Refusal, ResultType, RuleInput,
    Site, wrong_count,
};
use repark_types::{DataType, Field, Scalar};

use crate::build::{at, each};
use crate::rules::not_yet;

const EXPECTS: Site = Site::Rule("spark.expects_input_types");
const KLL_MIN_K: i32 = 8;
const KLL_MAX_K: i32 = 65_535;
const TOPK_MAX_ITEMS_LIMIT: i32 = 1_000_000;

fn kll_agg_rule(input: &RuleInput<'_>, first: Expect) -> Result<Bound, Refusal> {
    let expected = match input.arguments.len() {
        1 => vec![first],
        2 => vec![first, Expect::Exact(DataType::Integer)],
        actual => return Err(wrong_count("[1, 2]", actual)),
    };
    let bound = DataRule {
        arguments: at(EXPECTS, expected),
        result: ResultType::Fixed(DataType::Binary),
        nullable: Nullable::Never,
    }
    .resolve(input)?;
    let Some(k_arg) = input.arguments.get(1) else {
        return Ok(bound);
    };
    if matches!(k_arg.data_type, DataType::Null) || matches!(k_arg.value, Some(Scalar::Null(_))) {
        return Err(Refusal::new(
            Condition::DatatypeMismatchUnexpectedNull,
            vec![
                ("exprName", Fill::Text("k".to_string())),
                ("sqlExpr", Fill::Call),
            ],
        )
        .with_conversions(bound.conversions));
    }
    let Some(Scalar::Integer(value)) = k_arg.value else {
        return Err(not_yet(if k_arg.foldable {
            "a KLL sketch aggregate with a foldable non-literal k"
        } else {
            "a KLL sketch aggregate with a non-constant k, whose qualified inputExpr the lookup cannot print"
        }));
    };
    if !(KLL_MIN_K..=KLL_MAX_K).contains(&value) {
        return Err(not_yet(
            "a KLL sketch aggregate with k outside [8, 65535], whose TYPE_CHECK_FAILURE_WITH_HINT condition repark-error does not hold",
        ));
    }
    Ok(bound)
}

pub(crate) fn kll_sketch_agg_bigint_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    kll_agg_rule(
        input,
        Expect::OneOf(vec![
            Expect::Exact(DataType::Byte),
            Expect::Exact(DataType::Integer),
            Expect::Exact(DataType::Long),
            Expect::Exact(DataType::Short),
        ]),
    )
}

pub(crate) fn kll_sketch_agg_float_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    kll_agg_rule(input, Expect::Exact(DataType::Float))
}

pub(crate) fn kll_sketch_agg_double_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    kll_agg_rule(
        input,
        Expect::OneOf(vec![
            Expect::Exact(DataType::Float),
            Expect::Exact(DataType::Double),
        ]),
    )
}

pub(crate) fn kll_merge_agg_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    kll_agg_rule(input, Expect::Exact(DataType::Binary))
}

fn is_approx_top_k_item(data_type: &DataType) -> bool {
    match data_type {
        DataType::Boolean
        | DataType::Byte
        | DataType::Short
        | DataType::Integer
        | DataType::Long
        | DataType::Float
        | DataType::Double
        | DataType::Decimal(_)
        | DataType::String(_)
        | DataType::Date
        | DataType::Timestamp
        | DataType::TimestampNtz => true,
        DataType::Null
        | DataType::TimestampNs
        | DataType::TimestampTzNs
        | DataType::Char(_)
        | DataType::Varchar(_)
        | DataType::Binary
        | DataType::Time(_)
        | DataType::CalendarInterval
        | DataType::YearMonthInterval(_)
        | DataType::DayTimeInterval(_)
        | DataType::Array { .. }
        | DataType::Map { .. }
        | DataType::Struct(_)
        | DataType::Variant
        | DataType::Geometry(_)
        | DataType::Geography(_) => false,
    }
}

fn approx_top_k_result(item: DataType) -> DataType {
    DataType::array(
        DataType::Struct(vec![
            Field::new("item", item, true),
            Field::new("count", DataType::Long, false),
        ]),
        false,
    )
}

fn approx_top_k_state(item: DataType) -> DataType {
    DataType::Struct(vec![
        Field::new("sketch", DataType::Binary, false),
        Field::new("maxItemsTracked", DataType::Integer, false),
        Field::new("itemDataType", item, true),
        Field::new("itemDataTypeDDL", DataType::string(), false),
    ])
}

fn state_item_type(data_type: &DataType) -> Option<DataType> {
    let DataType::Struct(fields) = data_type else {
        return None;
    };
    let [first, second, third, fourth] = fields.as_slice() else {
        return None;
    };
    let valid = *first.data_type() == DataType::Binary
        && *second.data_type() == DataType::Integer
        && is_approx_top_k_item(third.data_type())
        && *fourth.data_type() == DataType::string();
    valid.then(|| third.data_type().clone())
}

fn converted_at(bound: &Bound, input: &RuleInput<'_>, index: usize) -> DataType {
    match bound.conversions.get(index) {
        Some(Conversion::Cast(converted)) => converted.data_type.clone(),
        Some(Conversion::Keep) | None => input
            .arguments
            .get(index)
            .map_or(DataType::Null, |arg| arg.data_type.clone()),
    }
}

fn shown_call(mut refusal: Refusal, text: &str) -> Refusal {
    for (_, fill) in &mut refusal.parameters {
        if matches!(fill, Fill::Call) {
            *fill = Fill::Text(text.to_string());
        }
    }
    refusal
}

pub(crate) fn approx_top_k_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let [item_arg, k_arg, max_arg] = input.arguments else {
        return Err(wrong_count("[1, 2, 3]", input.arguments.len()));
    };
    let bound = DataRule {
        arguments: each(vec![
            Expect::Any,
            Expect::Exact(DataType::Integer),
            Expect::Exact(DataType::Integer),
        ]),
        result: ResultType::Argument(0),
        nullable: Nullable::Never,
    }
    .resolve(input)?;
    if !is_approx_top_k_item(&item_arg.data_type) {
        return Err(not_yet("approx_top_k over an unsupported item type"));
    }
    if !k_arg.foldable {
        return Err(not_yet("approx_top_k with a non-literal k"));
    }
    if !max_arg.foldable {
        return Err(not_yet("approx_top_k with a non-literal maxItemsTracked"));
    }
    Ok(Bound {
        conversions: bound.conversions,
        output: Output::Value {
            data_type: approx_top_k_result(item_arg.data_type.clone()),
            nullable: false,
        },
    })
}

pub(crate) fn approx_top_k_accumulate_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let [item_arg, max_arg] = input.arguments else {
        return Err(wrong_count("[1, 2]", input.arguments.len()));
    };
    let bound = DataRule {
        arguments: each(vec![Expect::Any, Expect::Exact(DataType::Integer)]),
        result: ResultType::Argument(0),
        nullable: Nullable::Never,
    }
    .resolve(input)?;
    if !is_approx_top_k_item(&item_arg.data_type) {
        return Err(not_yet(
            "approx_top_k_accumulate over an unsupported item type",
        ));
    }
    if !max_arg.foldable {
        return Err(not_yet(
            "approx_top_k_accumulate with a non-literal maxItemsTracked",
        ));
    }
    Ok(Bound {
        conversions: bound.conversions,
        output: Output::Value {
            data_type: approx_top_k_state(item_arg.data_type.clone()),
            nullable: false,
        },
    })
}

pub(crate) fn approx_top_k_combine_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let expected = match input.arguments {
        [_] => vec![Expect::Struct],
        [_, max_arg] => {
            match max_arg.value.as_ref() {
                None => {
                    return Err(not_yet(
                        "approx_top_k_combine with a non-literal maxItemsTracked",
                    ));
                }
                Some(Scalar::Null(_)) => {
                    return Err(not_yet("approx_top_k_combine with a null maxItemsTracked"));
                }
                Some(Scalar::Integer(value)) if *value <= 0 => {
                    return Err(not_yet(
                        "approx_top_k_combine with a non-positive maxItemsTracked",
                    ));
                }
                Some(Scalar::Integer(value)) if *value > TOPK_MAX_ITEMS_LIMIT => {
                    return Err(not_yet(
                        "approx_top_k_combine with maxItemsTracked above 1000000",
                    ));
                }
                Some(Scalar::Integer(_)) => {}
                Some(
                    Scalar::Boolean(_)
                    | Scalar::Byte(_)
                    | Scalar::Short(_)
                    | Scalar::Long(_)
                    | Scalar::Float(_)
                    | Scalar::Double(_)
                    | Scalar::Decimal(_)
                    | Scalar::String(..)
                    | Scalar::Char(_)
                    | Scalar::Binary(_)
                    | Scalar::Date(_)
                    | Scalar::Timestamp(_)
                    | Scalar::TimestampNtz(_)
                    | Scalar::Time(_)
                    | Scalar::CalendarInterval(_)
                    | Scalar::YearMonthInterval(_)
                    | Scalar::DayTimeInterval(_)
                    | Scalar::Array(_)
                    | Scalar::Map(_)
                    | Scalar::Struct(_),
                ) => {
                    return Err(Refusal::new(
                        Condition::FailedFunctionCall,
                        vec![("funcName", Fill::Function)],
                    ));
                }
            }
            vec![Expect::Struct, Expect::Exact(DataType::Integer)]
        }
        other => return Err(wrong_count("[1, 2]", other.len())),
    };
    let single = input.arguments.len() == 1;
    let bound = DataRule {
        arguments: each(expected),
        result: ResultType::Argument(0),
        nullable: Nullable::Never,
    }
    .resolve(input)
    .map_err(|refusal| {
        if single {
            shown_call(refusal, "\"approx_top_k_combine(\u{1}0\u{1}, -1)\"")
        } else {
            refusal
        }
    })?;
    let state_type = converted_at(&bound, input, 0);
    let Some(item) = state_item_type(&state_type) else {
        return Err(not_yet("approx_top_k_combine over an invalid state struct"));
    };
    Ok(Bound {
        conversions: bound.conversions,
        output: Output::Value {
            data_type: approx_top_k_state(item),
            nullable: false,
        },
    })
}
