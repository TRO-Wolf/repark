use repark_error::Condition;
use repark_function_api::{
    Arguments, Bound, Conversion, Converted, DataRule, Expect, Fill, Nullable, Output, Refusal,
    ResultType, RuleInput, Site, ordinal, quoted_type, unexpected_input,
};
use repark_types::{DataType, Scalar};

fn to_string(input: &RuleInput<'_>, from: &DataType) -> Option<Conversion> {
    if matches!(from, DataType::String(_)) {
        return Some(Conversion::Keep);
    }
    input
        .coercion
        .implicit(from, &Expect::String, Site::Implicit, input.mode)
        .map(Conversion::Cast)
}

fn nullable_after(input: &RuleInput<'_>, conversion: &Conversion, at: usize) -> bool {
    let nullable = input.arguments.get(at).is_some_and(|a| a.nullable);
    match conversion {
        Conversion::Cast(converted) => nullable || converted.may_be_null,
        Conversion::Keep => nullable,
    }
}

fn strings_array() -> DataType {
    DataType::array(DataType::string(), true)
}

fn string_of(data_type: &DataType) -> Option<repark_types::Collation> {
    let mut current = data_type;
    loop {
        match current {
            DataType::String(collation) => return Some(*collation),
            DataType::Array { element, .. } => current = element,
            DataType::Null
            | DataType::Boolean
            | DataType::Byte
            | DataType::Short
            | DataType::Integer
            | DataType::Long
            | DataType::Float
            | DataType::Double
            | DataType::Decimal(_)
            | DataType::Char(_)
            | DataType::Varchar(_)
            | DataType::Binary
            | DataType::Date
            | DataType::Timestamp
            | DataType::TimestampNtz
            | DataType::TimestampNs
            | DataType::TimestampTzNs
            | DataType::Time(_)
            | DataType::CalendarInterval
            | DataType::YearMonthInterval(_)
            | DataType::DayTimeInterval(_)
            | DataType::Map { .. }
            | DataType::Struct(_)
            | DataType::Variant
            | DataType::Geometry(_)
            | DataType::Geography(_) => return None,
        }
    }
}

fn context(input: &RuleInput<'_>, from: usize) -> DataType {
    let mut found = None;
    for argument in input.arguments.iter().skip(from) {
        if let Some(collation) = string_of(&argument.data_type) {
            if collation != repark_types::Collation::utf8_binary() {
                return DataType::String(collation);
            }
            found.get_or_insert(DataType::String(collation));
        }
    }
    found.unwrap_or_else(DataType::string)
}

fn joined_part(input: &RuleInput<'_>, at: usize, text: &DataType) -> Result<Conversion, Refusal> {
    let Some(argument) = input.arguments.get(at) else {
        return Ok(Conversion::Keep);
    };
    let refuse = || {
        unexpected_input(
            at,
            &Expect::OneOf(vec![Expect::Exact(strings_array()), Expect::String]),
            &argument.data_type,
            vec![Conversion::Keep; input.arguments.len()],
        )
    };
    match &argument.data_type {
        DataType::Null => Ok(Conversion::Cast(Converted::new(
            DataType::array(text.clone(), true),
            false,
        ))),
        DataType::Array { element, .. } => {
            if matches!(element.as_ref(), DataType::String(_)) {
                return Ok(Conversion::Keep);
            }
            to_string(input, element)
                .map(|_| Conversion::Cast(Converted::new(strings_array(), false)))
                .ok_or_else(refuse)
        }
        DataType::Boolean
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
        | DataType::CalendarInterval
        | DataType::YearMonthInterval(_)
        | DataType::DayTimeInterval(_)
        | DataType::Map { .. }
        | DataType::Struct(_)
        | DataType::Variant
        | DataType::Geometry(_)
        | DataType::Geography(_) => to_string(input, &argument.data_type).ok_or_else(refuse),
    }
}

pub(crate) fn concat_ws_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let Some(separator) = input.arguments.first() else {
        return Err(Refusal::new(
            Condition::InternalError,
            vec![("message", Fill::Text("a separator".to_string()))],
        ));
    };
    let result = context(input, 0);
    let first = if separator.data_type == DataType::Null {
        Some(Conversion::Cast(Converted::new(result.clone(), false)))
    } else {
        to_string(input, &separator.data_type)
    };
    let Some(first) = first else {
        return Err(unexpected_input(
            0,
            &Expect::String,
            &separator.data_type,
            vec![Conversion::Keep; input.arguments.len()],
        ));
    };
    let nullable = nullable_after(input, &first, 0);
    let mut conversions = vec![first];
    for at in 1..input.arguments.len() {
        conversions.push(joined_part(input, at, &result)?);
    }
    Ok(Bound {
        conversions,
        output: Output::Value {
            data_type: result,
            nullable,
        },
    })
}

fn elt_refusal(input: &RuleInput<'_>, converted: &[Option<DataType>]) -> Refusal {
    let slot = '\u{1}';
    let texts: Vec<String> = (1..input.arguments.len())
        .map(|at| format!("\"{slot}{at}{slot}\""))
        .collect();
    let types: Vec<String> = converted
        .iter()
        .zip(input.arguments.iter().skip(1))
        .map(|(after, argument)| quoted_type(&after.as_ref().unwrap_or(&argument.data_type).sql()))
        .collect();
    Refusal::new(
        Condition::DatatypeMismatchUnexpectedInputType,
        vec![
            ("paramIndex", Fill::Text(format!("{}...", ordinal(1)))),
            (
                "requiredType",
                Fill::Text("\"STRING\" or \"BINARY\"".to_string()),
            ),
            ("inputSql", Fill::Text(texts.join(","))),
            ("inputType", Fill::Text(types.join(","))),
            ("sqlExpr", Fill::Call),
        ],
    )
    .with_conversions(vec![Conversion::Keep; input.arguments.len()])
}

pub(crate) fn elt_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let Some(index) = input.arguments.first() else {
        return Err(Refusal::new(
            Condition::InternalError,
            vec![("message", Fill::Text("an index".to_string()))],
        ));
    };
    let index_conversion = if index.data_type == DataType::Integer {
        Conversion::Keep
    } else if let Some(converted) = input.coercion.implicit(
        &index.data_type,
        &Expect::Exact(DataType::Integer),
        Site::Implicit,
        input.mode,
    ) {
        Conversion::Cast(converted)
    } else {
        return Err(unexpected_input(
            0,
            &Expect::Exact(DataType::Integer),
            &index.data_type,
            vec![Conversion::Keep; input.arguments.len()],
        ));
    };
    let inputs = input.arguments.get(1..).unwrap_or_default();
    let binary = inputs.iter().all(|a| a.data_type == DataType::Binary);
    let mut conversions = vec![index_conversion];
    let mut converted = Vec::new();
    let mut refused = false;
    for argument in inputs {
        if binary {
            conversions.push(Conversion::Keep);
            converted.push(None);
            continue;
        }
        let conversion = if argument.data_type == DataType::Binary {
            Some(Conversion::Cast(Converted::new(DataType::string(), false)))
        } else if argument.data_type == DataType::Null {
            Some(Conversion::Cast(Converted::new(context(input, 1), false)))
        } else {
            to_string(input, &argument.data_type)
        };
        if let Some(conversion) = conversion {
            converted.push(Some(DataType::string()));
            conversions.push(conversion);
        } else {
            refused = true;
            converted.push(None);
            conversions.push(Conversion::Keep);
        }
    }
    if refused {
        return Err(elt_refusal(input, &converted));
    }
    let result = if binary {
        DataType::Binary
    } else {
        context(input, 1)
    };
    Ok(Bound {
        conversions,
        output: Output::Value {
            data_type: result,
            nullable: true,
        },
    })
}

pub(crate) fn raised_message(input: &RuleInput<'_>, at: usize) -> Result<(), Refusal> {
    let Some(message) = input.arguments.get(at) else {
        return Ok(());
    };
    let legacy = input.mode.ansi() == Some(false);
    let refused = match message.data_type {
        DataType::Array { .. } | DataType::Map { .. } | DataType::Struct(_) => true,
        DataType::CalendarInterval => legacy,
        DataType::Variant if legacy => {
            return Err(Refusal::new(
                Condition::ReparkNotSupportedYet,
                vec![
                    (
                        "construct",
                        Fill::Text("a VARIANT error message under legacy mode, which Spark refuses as a cast".to_string()),
                    ),
                    ("unit", Fill::Text("FN2".to_string())),
                ],
            ));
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
        | DataType::DayTimeInterval(_)
        | DataType::Variant
        | DataType::Geometry(_)
        | DataType::Geography(_) => false,
    };
    if !refused {
        return Ok(());
    }
    let slot = format!("\u{1}{at}\u{1}");
    let wrapped = DataType::map(DataType::string(), message.data_type.clone(), true);
    Err(Refusal::new(
        Condition::DatatypeMismatchUnexpectedInputType,
        vec![
            ("paramIndex", Fill::Text("second".to_string())),
            (
                "requiredType",
                Fill::Text("\"MAP<STRING, STRING>\"".to_string()),
            ),
            (
                "inputSql",
                Fill::Text(format!("\"map(errorMessage, {slot})\"")),
            ),
            ("inputType", Fill::Text(quoted_type(&wrapped.sql()))),
            (
                "sqlExpr",
                Fill::Text(format!(
                    "\"raise_error(USER_RAISED_EXCEPTION, map(errorMessage, {slot}))\""
                )),
            ),
        ],
    )
    .with_conversions(vec![Conversion::Keep; input.arguments.len()]))
}

pub(crate) fn raise_error_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    if input.arguments.len() != 1 {
        return Err(Refusal::new(
            Condition::ReparkNotSupportedYet,
            vec![
                (
                    "construct",
                    Fill::Text(
                        "raise_error with an error class, which has no cells yet".to_string(),
                    ),
                ),
                ("unit", Fill::Text("FN2".to_string())),
            ],
        ));
    }
    raised_message(input, 0)?;
    Ok(Bound {
        conversions: vec![Conversion::Keep],
        output: Output::Value {
            data_type: DataType::Null,
            nullable: true,
        },
    })
}

fn ciphered(input: &RuleInput<'_>, name: &str, defaults: &[&str]) -> Result<Bound, Refusal> {
    let mut expected = vec![
        Expect::Exact(DataType::Binary),
        Expect::Exact(DataType::Binary),
        Expect::String,
        Expect::String,
        Expect::Exact(DataType::Binary),
        Expect::Exact(DataType::Binary),
    ];
    expected.truncate(input.arguments.len());
    repark_function_api::DataRule {
        arguments: repark_function_api::Arguments::Each {
            expected,
            repeated: None,
            site: Some(Site::Implicit),
        },
        result: repark_function_api::ResultType::Fixed(DataType::Binary),
        nullable: repark_function_api::Nullable::Always,
    }
    .resolve(input)
    .map_err(|mut refusal| {
        let given = input.arguments.len();
        let mut parts: Vec<String> = (0..given).map(|at| format!("\u{1}{at}\u{1}")).collect();
        let skip = given.saturating_sub(2);
        parts.extend(defaults.iter().skip(skip).map(|text| (*text).to_string()));
        for (_, fill) in &mut refusal.parameters {
            if matches!(fill, Fill::Call) {
                *fill = Fill::Text(format!("\"{name}({})\"", parts.join(", ")));
            }
        }
        refusal
    })
}

pub(crate) fn aes_encrypt_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    if input.arguments.len() > 4 {
        return Err(Refusal::new(
            Condition::ReparkNotSupportedYet,
            vec![
                (
                    "construct",
                    Fill::Text("aes_encrypt with an iv or aad, which has no cells yet".to_string()),
                ),
                ("unit", Fill::Text("FN2".to_string())),
            ],
        ));
    }
    ciphered(input, "aes_encrypt", &["GCM", "DEFAULT", "", ""])
}

pub(crate) fn aes_decrypt_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    if input.arguments.len() > 4 {
        return Err(Refusal::new(
            Condition::ReparkNotSupportedYet,
            vec![
                (
                    "construct",
                    Fill::Text("aes_decrypt with an aad, which has no cells yet".to_string()),
                ),
                ("unit", Fill::Text("FN2".to_string())),
            ],
        ));
    }
    ciphered(input, "aes_decrypt", &["GCM", "DEFAULT", ""])
}

pub(crate) fn mask_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let bound = DataRule {
        arguments: Arguments::Each {
            expected: vec![Expect::String; 5],
            repeated: None,
            site: Some(Site::Rule("mask")),
        },
        result: ResultType::Argument(0),
        nullable: Nullable::Always,
    }
    .resolve(input)?;
    let names = ["upperChar", "lowerChar", "digitChar", "otherChar"];
    for (at, name) in (1..).zip(names) {
        let Some(argument) = input.arguments.get(at) else {
            continue;
        };
        let refusal = if argument.foldable {
            match &argument.value {
                None => Refusal::new(
                    Condition::ReparkNotSupportedYet,
                    vec![
                        (
                            "construct",
                            Fill::Text(
                                "a mask character that is foldable but not a literal".to_string(),
                            ),
                        ),
                        ("unit", Fill::Text("FN2".to_string())),
                    ],
                ),
                Some(Scalar::String(text, _)) if text.chars().count() != 1 => Refusal::new(
                    Condition::DatatypeMismatchInputSizeNotOne,
                    vec![
                        ("exprName", Fill::Text(name.to_string())),
                        ("sqlExpr", Fill::Call),
                    ],
                ),
                Some(_) => continue,
            }
        } else {
            Refusal::new(
                Condition::DatatypeMismatchNonFoldableInput,
                vec![
                    ("inputName", Fill::Text(format!("`{name}`"))),
                    (
                        "inputType",
                        Fill::Text(quoted_type(&argument.data_type.sql())),
                    ),
                    ("inputExpr", Fill::Argument(at)),
                    ("sqlExpr", Fill::Call),
                ],
            )
        };
        return Err(refusal.with_conversions(bound.conversions.clone()));
    }
    Ok(bound)
}
