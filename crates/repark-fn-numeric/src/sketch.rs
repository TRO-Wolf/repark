use repark_error::Condition;
use repark_function_api::{
    Argument, Bound, Conversion, Converted, Expect, Fill, Output, Refusal, RuleInput, Site,
    quoted_type, unexpected_input, wrong_count,
};
use repark_types::DataType;

fn converted_type(original: &DataType, conversion: &Conversion) -> DataType {
    match conversion {
        Conversion::Keep => original.clone(),
        Conversion::Cast(converted) => converted.data_type.clone(),
    }
}

fn argument_nullable(argument: &Argument, conversion: &Conversion) -> bool {
    match conversion {
        Conversion::Keep => argument.nullable,
        Conversion::Cast(converted) => argument.nullable || converted.may_be_null,
    }
}

fn convert_right(
    input: &RuleInput<'_>,
    data_type: &DataType,
    scalar: &DataType,
    expect: &Expect,
) -> Conversion {
    if expect.accepts(data_type) {
        return Conversion::Keep;
    }
    if let DataType::Array {
        element,
        contains_null: false,
    } = data_type
        && !input.mode.ansi().unwrap_or(true)
    {
        let elem_expect = Expect::Exact(scalar.clone());
        if !input.coercion.may_be_null(element, scalar, input.mode)
            && let Some(converted) =
                input
                    .coercion
                    .implicit(element, &elem_expect, Site::Implicit, input.mode)
            && converted.data_type == *scalar
        {
            return Conversion::Cast(Converted::new(
                DataType::array(scalar.clone(), false),
                false,
            ));
        }
        return Conversion::Keep;
    }
    input
        .coercion
        .implicit(data_type, expect, Site::Implicit, input.mode)
        .map_or(Conversion::Keep, Conversion::Cast)
}

fn kll_lookup_rule(
    input: &RuleInput<'_>,
    right_scalar: &DataType,
    output_scalar: DataType,
    input_name: &'static str,
) -> Result<Bound, Refusal> {
    let [left, right] = input.arguments else {
        return Err(wrong_count("2", input.arguments.len()));
    };
    let expect_left = Expect::Exact(DataType::Binary);
    let expect_right = Expect::OneOf(vec![
        Expect::Exact(right_scalar.clone()),
        Expect::Exact(DataType::array(right_scalar.clone(), false)),
    ]);
    let left_conv = if expect_left.accepts(&left.data_type) {
        Conversion::Keep
    } else {
        input
            .coercion
            .implicit(&left.data_type, &expect_left, Site::Implicit, input.mode)
            .map_or(Conversion::Keep, Conversion::Cast)
    };
    let right_conv = convert_right(input, &right.data_type, right_scalar, &expect_right);
    let left_type = converted_type(&left.data_type, &left_conv);
    let right_type = converted_type(&right.data_type, &right_conv);
    let conversions = vec![left_conv, right_conv];
    if !right.foldable {
        return Err(Refusal::new(
            Condition::DatatypeMismatchNonFoldableInput,
            vec![
                ("inputName", Fill::Text(format!("`{input_name}`"))),
                ("inputType", Fill::Text(quoted_type(&right_type.sql()))),
                ("inputExpr", Fill::Argument(1)),
                ("sqlExpr", Fill::Call),
            ],
        )
        .with_conversions(conversions));
    }
    if !expect_left.accepts(&left_type) {
        return Err(unexpected_input(0, &expect_left, &left_type, conversions));
    }
    if !expect_right.accepts(&right_type) {
        return Err(unexpected_input(1, &expect_right, &right_type, conversions));
    }
    let data_type = if matches!(right_type, DataType::Array { .. }) {
        DataType::array(output_scalar, false)
    } else {
        output_scalar
    };
    let nullable =
        argument_nullable(left, &conversions[0]) || argument_nullable(right, &conversions[1]);
    Ok(Bound {
        conversions,
        output: Output::Value {
            data_type,
            nullable,
        },
    })
}

pub(crate) fn kll_get_quantile_bigint_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    kll_lookup_rule(input, &DataType::Double, DataType::Long, "rank")
}

pub(crate) fn kll_get_quantile_float_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    kll_lookup_rule(input, &DataType::Double, DataType::Float, "rank")
}

pub(crate) fn kll_get_quantile_double_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    kll_lookup_rule(input, &DataType::Double, DataType::Double, "rank")
}

pub(crate) fn kll_get_rank_bigint_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    kll_lookup_rule(input, &DataType::Long, DataType::Double, "quantile")
}

pub(crate) fn kll_get_rank_float_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    kll_lookup_rule(input, &DataType::Float, DataType::Double, "quantile")
}

pub(crate) fn kll_get_rank_double_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    kll_lookup_rule(input, &DataType::Double, DataType::Double, "quantile")
}
