use repark_error::Condition;
use repark_function_api::{
    Bound, CallStyle, Conversion, Converted, Declaration, Determinism, Failure, Fill, FunctionId,
    Kind, NamedRule, Output, Properties, Refusal, RuleInput, Signature, TypeRule, quoted_type,
};
use repark_semantics_spark::{Merge, Width, force_nullable, wider_common};
use repark_types::DataType;

fn ansi(input: &RuleInput<'_>) -> bool {
    input.mode.ansi().unwrap_or(true)
}

fn types(input: &RuleInput<'_>) -> Vec<DataType> {
    input
        .arguments
        .iter()
        .map(|argument| argument.data_type.clone())
        .collect()
}

fn fit(from: &DataType, to: &DataType) -> Conversion {
    if from.equals_ignore_case_and_nullability(to) {
        Conversion::Keep
    } else {
        Conversion::Cast(Converted::new(to.clone(), force_nullable(from, to)))
    }
}

fn diff(function: &str, types: &[DataType]) -> Refusal {
    let listed: Vec<String> = types.iter().map(|t| quoted_type(&t.sql())).collect();
    let data_type = if matches!(function, "coalesce" | "array") {
        format!("({})", listed.join(" or "))
    } else {
        format!("[{}]", listed.join(", "))
    };
    let call = if function == "if" {
        Fill::Text("\"(IF(\u{1}0\u{1}, \u{1}1\u{1}, \u{1}2\u{1}))\"".to_string())
    } else {
        Fill::Call
    };
    Refusal::new(
        Condition::DatatypeMismatchDataDiffTypes,
        vec![
            ("functionName", Fill::Text(format!("`{function}`"))),
            ("dataType", Fill::Text(data_type)),
            ("sqlExpr", call),
        ],
    )
}

fn nullable_after(input: &RuleInput<'_>, conversions: &[Conversion], at: usize) -> bool {
    let argument = &input.arguments[at];
    match &conversions[at] {
        Conversion::Keep => argument.nullable,
        Conversion::Cast(converted) => argument.nullable || converted.may_be_null,
    }
}

fn merged(
    input: &RuleInput<'_>,
    width: Width,
    function: &str,
) -> Result<(DataType, Vec<Conversion>), Refusal> {
    let all = types(input);
    let first = all.first().cloned().unwrap_or(DataType::Null);
    if all
        .iter()
        .all(|t| t.equals_ignore_case_and_nullability(&first))
    {
        let common = wider_common(&all, width, Merge::new(ansi(input), false)).unwrap_or(first);
        return Ok((common, vec![Conversion::Keep; all.len()]));
    }
    let Some(common) = wider_common(&all, width, Merge::new(ansi(input), false)) else {
        return Err(diff(function, &all));
    };
    let conversions = all.iter().map(|from| fit(from, &common)).collect();
    Ok((common, conversions))
}

fn coalesce(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let (common, conversions) = merged(input, Width::Wider, "coalesce")?;
    let nullable = (0..conversions.len()).all(|at| nullable_after(input, &conversions, at));
    Ok(Bound {
        conversions,
        output: Output::Value {
            data_type: common,
            nullable,
        },
    })
}

fn array(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let (common, conversions) = merged(input, Width::Wider, "array")?;
    let contains = (0..conversions.len()).any(|at| nullable_after(input, &conversions, at));
    Ok(Bound {
        conversions,
        output: Output::Value {
            data_type: DataType::array(common, contains),
            nullable: false,
        },
    })
}

fn greatest(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let (common, conversions) = merged(input, Width::WiderWithoutStrings, "greatest")?;
    if matches!(
        common,
        DataType::Map { .. } | DataType::Variant | DataType::CalendarInterval
    ) {
        return Err(Refusal::new(
            Condition::DatatypeMismatchInvalidOrderingType,
            vec![
                ("functionName", Fill::Text("`greatest`".to_string())),
                ("dataType", Fill::Text(quoted_type(&common.sql()))),
                ("sqlExpr", Fill::Call),
            ],
        ));
    }
    let nullable = (0..conversions.len()).all(|at| nullable_after(input, &conversions, at));
    Ok(Bound {
        conversions,
        output: Output::Value {
            data_type: common,
            nullable,
        },
    })
}

fn declared(
    name: &str,
    arity: usize,
    repeated: bool,
    resolve: repark_function_api::ResolveFn,
) -> Declaration {
    let names: Vec<String> = (0..arity).map(|at| format!("a{at}")).collect();
    let names: Vec<&str> = names.iter().map(String::as_str).collect();
    let signature = if repeated {
        Signature::repeated(&names, arity)
    } else {
        Signature::of(&names)
    };
    Declaration::new(
        FunctionId::builtin(name).unwrap(),
        &[],
        Kind::Scalar,
        vec![signature],
        TypeRule::Function(NamedRule {
            name: "test.common",
            resolve,
            variables: None,
        }),
        Properties {
            determinism: Determinism::Deterministic,
            failure: Failure::NEVER,
            null_intolerant: false,
            foldable: true,
            named_arguments: false,
            reads: vec![repark_function_api::Facet::Ansi],
        },
    )
    .unwrap()
    .with_display(name, CallStyle::Function)
}

fn choose(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let all = types(input);
    let [condition, left, right] = all.as_slice() else {
        return Err(diff("if", &all));
    };
    let mut conversions = vec![Conversion::Keep; 3];
    if matches!(condition, DataType::Null) {
        conversions[0] = Conversion::Cast(Converted::new(DataType::Boolean, false));
    }
    let common = if left.equals_ignore_case_and_nullability(right) {
        repark_semantics_spark::wider(left, right, Width::Wider, Merge::new(ansi(input), false))
            .unwrap_or_else(|| left.clone())
    } else {
        let Some(common) = repark_semantics_spark::wider(
            left,
            right,
            Width::Wider,
            Merge::new(ansi(input), false),
        ) else {
            return Err(diff("if", &[left.clone(), right.clone()]));
        };
        conversions[1] = fit(left, &common);
        conversions[2] = fit(right, &common);
        common
    };
    let nullable = nullable_after(input, &conversions, 1) || nullable_after(input, &conversions, 2);
    Ok(Bound {
        conversions,
        output: Output::Value {
            data_type: common,
            nullable,
        },
    })
}

fn map(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let all = types(input);
    let keys: Vec<DataType> = all.iter().step_by(2).cloned().collect();
    let values: Vec<DataType> = all.iter().skip(1).step_by(2).cloned().collect();
    let pick = |group: &[DataType]| -> Result<(DataType, Vec<Conversion>), Refusal> {
        let first = group.first().cloned().unwrap_or(DataType::Null);
        if group
            .iter()
            .all(|t| t.equals_ignore_case_and_nullability(&first))
        {
            let common =
                wider_common(group, Width::Wider, Merge::new(ansi(input), false)).unwrap_or(first);
            return Ok((common, vec![Conversion::Keep; group.len()]));
        }
        let Some(common) = wider_common(group, Width::Wider, Merge::new(ansi(input), false)) else {
            let listed: Vec<String> = group.iter().map(|t| quoted_type(&t.sql())).collect();
            return Err(Refusal::new(
                Condition::DatatypeMismatchCreateMapValueDiffTypes,
                vec![
                    ("functionName", Fill::Text("`map`".to_string())),
                    ("dataType", Fill::Text(format!("[{}]", listed.join(", ")))),
                    ("sqlExpr", Fill::Call),
                ],
            ));
        };
        let conversions = group.iter().map(|from| fit(from, &common)).collect();
        Ok((common, conversions))
    };
    let (key, key_conversions) = pick(&keys)?;
    let (value, value_conversions) = pick(&values)?;
    let mut conversions = Vec::with_capacity(all.len());
    for (k, v) in key_conversions.into_iter().zip(value_conversions) {
        conversions.push(k);
        conversions.push(v);
    }
    let contains = (0..conversions.len())
        .skip(1)
        .step_by(2)
        .any(|at| nullable_after(input, &conversions, at));
    Ok(Bound {
        conversions,
        output: Output::Value {
            data_type: DataType::map(key, value, contains),
            nullable: false,
        },
    })
}

fn typed(
    name: &str,
    display: &str,
    expected: Vec<repark_function_api::Expect>,
    result: DataType,
) -> Declaration {
    let site = if matches!(name, "unix_date" | "unix_micros") {
        repark_semantics_spark::EXPECTS
    } else {
        repark_function_api::Site::Implicit
    };
    let nullable = if name == "sqrt" {
        repark_function_api::Nullable::Always
    } else {
        repark_function_api::Nullable::Arguments
    };
    let names: Vec<String> = (0..expected.len()).map(|at| format!("a{at}")).collect();
    let names: Vec<&str> = names.iter().map(String::as_str).collect();
    Declaration::new(
        FunctionId::builtin(name).unwrap(),
        &[],
        Kind::Scalar,
        vec![Signature::of(&names)],
        TypeRule::Data(repark_function_api::DataRule {
            arguments: repark_function_api::Arguments::Each {
                expected,
                repeated: None,
                site: Some(site),
            },
            result: repark_function_api::ResultType::Fixed(result),
            nullable,
        }),
        Properties {
            determinism: Determinism::Deterministic,
            failure: Failure::NEVER,
            null_intolerant: true,
            foldable: true,
            named_arguments: false,
            reads: vec![repark_function_api::Facet::Ansi],
        },
    )
    .unwrap()
    .with_display(display, CallStyle::Function)
}

pub fn test_functions() -> Vec<Declaration> {
    use repark_function_api::Expect;
    let exact = Expect::Exact;
    let mut all = vec![
        typed(
            "sqrt",
            "SQRT",
            vec![exact(DataType::Double)],
            DataType::Double,
        ),
        typed(
            "bin",
            "bin",
            vec![exact(DataType::Long)],
            DataType::string(),
        ),
        typed(
            "repeat",
            "repeat",
            vec![Expect::String, exact(DataType::Integer)],
            DataType::string(),
        ),
        typed("ascii", "ascii", vec![Expect::String], DataType::Integer),
        typed(
            "base64",
            "base64",
            vec![exact(DataType::Binary)],
            DataType::string(),
        ),
        typed(
            "unix_micros",
            "unix_micros",
            vec![exact(DataType::Timestamp)],
            DataType::Long,
        ),
        typed(
            "unix_date",
            "unix_date",
            vec![exact(DataType::Date)],
            DataType::Integer,
        ),
    ];
    all.extend(common_functions());
    all
}

fn common_functions() -> Vec<Declaration> {
    vec![
        declared("coalesce", 1, true, coalesce),
        declared("array", 1, true, array),
        declared("greatest", 2, true, greatest),
        declared("if", 3, false, choose),
        declared("map", 2, true, map),
    ]
}
