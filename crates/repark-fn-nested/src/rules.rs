use repark_error::Condition;
use repark_function_api::{
    Arguments, Bound, Column, CommonKind, Conversion, Converted, DataRule, Expect, Facet, Fill,
    Nullable, Output, Refusal, ResultType, RuleInput, Setting, Site, Variable, quoted_type,
    unexpected_input,
};
use repark_types::DataType;

pub(crate) fn value(data_type: DataType, nullable: bool) -> Output {
    Output::Value {
        data_type,
        nullable,
    }
}

pub(crate) fn keep(input: &RuleInput<'_>) -> Vec<Conversion> {
    vec![Conversion::Keep; input.arguments.len()]
}

pub(crate) fn internal(message: &str) -> Refusal {
    Refusal::new(
        Condition::InternalError,
        vec![("message", Fill::Text(message.to_string()))],
    )
}

pub(crate) fn first_type<'a>(input: &'a RuleInput<'a>) -> Result<&'a DataType, Refusal> {
    input
        .arguments
        .first()
        .map(|argument| &argument.data_type)
        .ok_or_else(|| internal("no argument"))
}

fn any_nullable(input: &RuleInput<'_>) -> bool {
    input.arguments.iter().any(|argument| argument.nullable)
}

pub(crate) fn size_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let rule = DataRule {
        arguments: Arguments::Each {
            expected: vec![Expect::OneOf(vec![Expect::Array, Expect::Map])],
            repeated: None,
            site: Some(Site::Rule("spark.expects_input_types")),
        },
        result: ResultType::Fixed(DataType::Integer),
        nullable: Nullable::Arguments,
    };
    let bound = rule.resolve(input)?;
    let legacy = !matches!(
        input.mode.get(Facet::LegacySizeOfNull),
        Some(Setting::LegacySizeOfNull(false))
    ) && input.mode.ansi() == Some(false);
    let nullable = matches!(bound.output, Output::Value { nullable: true, .. });
    Ok(Bound {
        conversions: bound.conversions,
        output: value(DataType::Integer, !legacy && nullable),
    })
}

fn columns_of(collection: &DataType, position: bool) -> Option<Vec<Column>> {
    let mut columns = Vec::new();
    if position {
        columns.push(Column {
            name: "pos".to_string(),
            data_type: DataType::Integer,
            nullable: false,
        });
    }
    match collection {
        DataType::Array {
            element,
            contains_null,
        } => columns.push(Column {
            name: "col".to_string(),
            data_type: element.as_ref().clone(),
            nullable: *contains_null,
        }),
        DataType::Map {
            key,
            value,
            value_contains_null,
        } => {
            columns.push(Column {
                name: "key".to_string(),
                data_type: key.as_ref().clone(),
                nullable: false,
            });
            columns.push(Column {
                name: "value".to_string(),
                data_type: value.as_ref().clone(),
                nullable: *value_contains_null,
            });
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
        | DataType::CalendarInterval
        | DataType::YearMonthInterval(_)
        | DataType::DayTimeInterval(_)
        | DataType::Struct(_)
        | DataType::Variant
        | DataType::Geometry(_)
        | DataType::Geography(_) => return None,
    }
    Some(columns)
}

fn explode_with(input: &RuleInput<'_>, position: bool, outer: bool) -> Result<Bound, Refusal> {
    let expect = Expect::OneOf(vec![Expect::Array, Expect::Map]);
    let found = first_type(input)?;
    let mut columns = columns_of(found, position)
        .ok_or_else(|| unexpected_input(0, &expect, found, keep(input)))?;
    if outer {
        for column in &mut columns {
            column.nullable = true;
        }
    }
    Ok(Bound {
        conversions: keep(input),
        output: Output::Columns(columns),
    })
}

pub(crate) fn explode_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    explode_with(input, false, false)
}

pub(crate) fn explode_outer_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    explode_with(input, false, true)
}

pub(crate) fn posexplode_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    explode_with(input, true, false)
}

pub(crate) fn posexplode_outer_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    explode_with(input, true, true)
}

const SORTED: &str = "lambdafunction((IF(((left IS NULL) AND (right IS NULL)), 0, (IF((left IS NULL), 1, (IF((right IS NULL), -1, (IF((left < right), -1, (IF((left > right), 1, 0)))))))))), left, right)";

pub(crate) fn array_sort_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    if input.arguments.len() > 1 {
        return crate::higher::comparator_rule(input);
    }
    let Some(array) = input.arguments.first() else {
        return Err(internal("an array"));
    };
    if !matches!(array.data_type, DataType::Array { .. }) {
        let mut refusal = unexpected_input(0, &Expect::Array, &array.data_type, keep(input));
        for (_, fill) in &mut refusal.parameters {
            if matches!(fill, Fill::Call) {
                *fill = Fill::Text(format!("\"array_sort(\u{1}0\u{1}, {SORTED})\""));
            }
        }
        return Err(refusal);
    }
    if let DataType::Array { element, .. } = &array.data_type
        && !crate::order::orderable(element)
    {
        return Err(crate::order::unordered(
            Fill::Text("`<`".to_string()),
            element,
            Fill::Text("\"(namedlambdavariable() < namedlambdavariable())\"".to_string()),
        ));
    }
    Ok(Bound {
        conversions: keep(input),
        output: value(array.data_type.clone(), array.nullable),
    })
}

fn element_of(data_type: &DataType) -> Option<(&DataType, bool)> {
    match data_type {
        DataType::Array {
            element,
            contains_null,
        } => Some((element.as_ref(), *contains_null)),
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
        | DataType::CalendarInterval
        | DataType::YearMonthInterval(_)
        | DataType::DayTimeInterval(_)
        | DataType::Map { .. }
        | DataType::Struct(_)
        | DataType::Variant
        | DataType::Geometry(_)
        | DataType::Geography(_) => None,
    }
}

pub(crate) fn arrays_overlap_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let refused = || {
        crate::create::not_yet(
            "arrays_overlap over types Spark refuses with BINARY_ARRAY_DIFF_TYPES, a condition repark-error lacks",
        )
    };
    let [left, right] = input.arguments else {
        return Err(internal("two arrays"));
    };
    let (Some((a, a_null)), Some((b, b_null))) =
        (element_of(&left.data_type), element_of(&right.data_type))
    else {
        return Err(refused());
    };
    let common = if a.equals_ignore_case_and_nullability(b) {
        a.clone()
    } else {
        input
            .coercion
            .common(&[a.clone(), b.clone()], CommonKind::Tightest, input.mode)
            .ok_or_else(refused)?
    };
    let fit = |element: &DataType, contains_null: bool, whole: &DataType| {
        if element.equals_ignore_case_and_nullability(&common) {
            Conversion::Keep
        } else {
            let target = DataType::array(common.clone(), contains_null);
            let may_be_null = input.coercion.may_be_null(whole, &target, input.mode);
            Conversion::Cast(Converted::new(target, may_be_null))
        }
    };
    let conversions = vec![
        fit(a, a_null, &left.data_type),
        fit(b, b_null, &right.data_type),
    ];
    crate::order::ordered(&common)?;
    let nullable = left.nullable || right.nullable || a_null || b_null;
    Ok(Bound {
        conversions,
        output: value(DataType::Boolean, nullable),
    })
}

fn paired(
    input: &RuleInput<'_>,
    name: &str,
    contains: fn(bool, bool) -> bool,
) -> Result<Bound, Refusal> {
    let refused = || {
        crate::create::not_yet(&format!(
            "{name} over types Spark refuses with BINARY_ARRAY_DIFF_TYPES, a condition repark-error lacks"
        ))
    };
    let [left, right] = input.arguments else {
        return Err(internal("two arrays"));
    };
    let (Some((a, a_null)), Some((b, b_null))) =
        (element_of(&left.data_type), element_of(&right.data_type))
    else {
        return Err(refused());
    };
    let common = if a.equals_ignore_case_and_nullability(b) {
        a.clone()
    } else {
        input
            .coercion
            .common(&[a.clone(), b.clone()], CommonKind::Tightest, input.mode)
            .ok_or_else(refused)?
    };
    let fit = |element: &DataType, contains_null: bool, whole: &DataType| {
        if element.equals_ignore_case_and_nullability(&common) {
            Conversion::Keep
        } else {
            let target = DataType::array(common.clone(), contains_null);
            let may_be_null = input.coercion.may_be_null(whole, &target, input.mode);
            Conversion::Cast(Converted::new(target, may_be_null))
        }
    };
    let conversions = vec![
        fit(a, a_null, &left.data_type),
        fit(b, b_null, &right.data_type),
    ];
    crate::order::ordered(&common)?;
    Ok(Bound {
        conversions,
        output: value(
            DataType::array(common, contains(a_null, b_null)),
            left.nullable || right.nullable,
        ),
    })
}

pub(crate) fn array_intersect_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    paired(input, "array_intersect", |a, b| a && b)
}

pub(crate) fn array_except_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    paired(input, "array_except", |a, _| a)
}

pub(crate) fn map_entries_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let [map] = input.arguments else {
        return Err(internal("a map"));
    };
    let (conversion, key, entry_value, value_null) = match &map.data_type {
        DataType::Map {
            key,
            value: entry_value,
            value_contains_null,
        } => (
            Conversion::Keep,
            key.as_ref().clone(),
            entry_value.as_ref().clone(),
            *value_contains_null,
        ),
        DataType::Null => (
            Conversion::Cast(Converted::null_literal(DataType::map(
                DataType::Null,
                DataType::Null,
                true,
            ))),
            DataType::Null,
            DataType::Null,
            true,
        ),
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
        | DataType::Array { .. }
        | DataType::Struct(_)
        | DataType::Variant
        | DataType::Geometry(_)
        | DataType::Geography(_) => {
            return Err(unexpected_input(
                0,
                &Expect::Map,
                &map.data_type,
                keep(input),
            ));
        }
    };
    let entry = DataType::Struct(vec![
        repark_types::Field::new("key", key, false),
        repark_types::Field::new("value", entry_value, value_null),
    ]);
    Ok(Bound {
        conversions: vec![conversion],
        output: value(DataType::array(entry, false), map.nullable),
    })
}

pub(crate) fn array_union_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let refused = || {
        crate::create::not_yet(
            "array_union over types Spark refuses with BINARY_ARRAY_DIFF_TYPES, a condition repark-error lacks",
        )
    };
    let [left, right] = input.arguments else {
        return Err(internal("two arrays"));
    };
    let (Some((a, a_null)), Some((b, b_null))) =
        (element_of(&left.data_type), element_of(&right.data_type))
    else {
        return Err(refused());
    };
    let common = if a.equals_ignore_case_and_nullability(b) {
        a.clone()
    } else {
        input
            .coercion
            .common(&[a.clone(), b.clone()], CommonKind::Tightest, input.mode)
            .ok_or_else(refused)?
    };
    let fit = |element: &DataType, contains_null: bool, whole: &DataType| {
        if element.equals_ignore_case_and_nullability(&common) {
            Conversion::Keep
        } else {
            let target = DataType::array(common.clone(), contains_null);
            let may_be_null = input.coercion.may_be_null(whole, &target, input.mode);
            Conversion::Cast(Converted::new(target, may_be_null))
        }
    };
    let conversions = vec![
        fit(a, a_null, &left.data_type),
        fit(b, b_null, &right.data_type),
    ];
    crate::order::ordered(&common)?;
    Ok(Bound {
        conversions,
        output: value(
            DataType::array(common, a_null || b_null),
            left.nullable || right.nullable,
        ),
    })
}

pub(crate) fn map_contains_key_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let refused = || {
        crate::create::not_yet(
            "map_contains_key over types Spark refuses with MAP_FUNCTION_DIFF_TYPES, a condition repark-error lacks",
        )
    };
    let [map, key] = input.arguments else {
        return Err(internal("a map and a key"));
    };
    let DataType::Map { key: map_key, .. } = &map.data_type else {
        return Err(refused());
    };
    if key.data_type == DataType::Null {
        return Err(Refusal::new(
            repark_error::Condition::DatatypeMismatchNullType,
            vec![("functionName", Fill::Function), ("sqlExpr", Fill::Call)],
        )
        .with_conversions(keep(input)));
    }
    let common = if map_key.equals_ignore_case_and_nullability(&key.data_type) {
        map_key.as_ref().clone()
    } else {
        input
            .coercion
            .common(
                &[map_key.as_ref().clone(), key.data_type.clone()],
                CommonKind::Tightest,
                input.mode,
            )
            .ok_or_else(refused)?
    };
    if !common.equals_ignore_case_and_nullability(map_key) {
        return Err(crate::create::not_yet(
            "map_contains_key whose key widens the map's key type, which has no cells yet",
        ));
    }
    crate::order::ordered(&common)?;
    let key_conversion = if key.data_type.equals_ignore_case_and_nullability(&common) {
        Conversion::Keep
    } else {
        let may_be_null = input
            .coercion
            .may_be_null(&key.data_type, &common, input.mode);
        Conversion::Cast(Converted::new(common, may_be_null))
    };
    Ok(Bound {
        conversions: vec![Conversion::Keep, key_conversion],
        output: value(DataType::Boolean, true),
    })
}

fn element_variable(input: &RuleInput<'_>, index: usize) -> Result<(usize, Variable), Refusal> {
    let arity = input
        .arguments
        .get(index)
        .and_then(|argument| argument.lambda)
        .ok_or_else(|| internal("not a lambda"))?;
    require_array(input)?;
    let Some(DataType::Array {
        element,
        contains_null,
    }) = input.arguments.first().map(|argument| &argument.data_type)
    else {
        return Err(internal("an array"));
    };
    Ok((
        arity,
        Variable {
            data_type: element.as_ref().clone(),
            nullable: *contains_null,
        },
    ))
}

pub(crate) fn element_variables(
    input: &RuleInput<'_>,
    index: usize,
) -> Result<Vec<Variable>, Refusal> {
    let (arity, element) = element_variable(input, index)?;
    if arity == 2 {
        let index_variable = Variable {
            data_type: DataType::Integer,
            nullable: false,
        };
        return Ok(vec![element, index_variable]);
    }
    Ok(vec![element])
}

pub(crate) fn element_only_variables(
    input: &RuleInput<'_>,
    index: usize,
) -> Result<Vec<Variable>, Refusal> {
    element_variable(input, index).map(|(_, element)| vec![element])
}

fn require_predicate(input: &RuleInput<'_>) -> Result<(), Refusal> {
    let body = input
        .arguments
        .get(1)
        .ok_or_else(|| internal("no lambda"))?;
    if matches!(body.data_type, DataType::Boolean | DataType::Null) {
        return Ok(());
    }
    Err(unexpected_input(
        1,
        &Expect::Exact(DataType::Boolean),
        &body.data_type,
        keep(input),
    ))
}

fn require_array(input: &RuleInput<'_>) -> Result<(), Refusal> {
    let found = first_type(input)?;
    if Expect::Array.accepts(found) {
        Ok(())
    } else {
        Err(unexpected_input(0, &Expect::Array, found, keep(input)))
    }
}

pub(crate) fn transform_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    require_array(input)?;
    let body = input
        .arguments
        .get(1)
        .ok_or_else(|| internal("no lambda"))?;
    let nullable = input.arguments.first().is_some_and(|a| a.nullable);
    Ok(Bound {
        conversions: keep(input),
        output: value(
            DataType::array(body.data_type.clone(), body.nullable),
            nullable,
        ),
    })
}

pub(crate) fn filter_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    require_array(input)?;
    require_predicate(input)?;
    let found = first_type(input)?;
    let nullable = input.arguments.first().is_some_and(|a| a.nullable);
    Ok(Bound {
        conversions: keep(input),
        output: value(found.clone(), nullable),
    })
}

pub(crate) fn array_contains_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let [array, item] = input.arguments else {
        return Err(internal("two arguments"));
    };
    if matches!(array.data_type, DataType::Null) || matches!(item.data_type, DataType::Null) {
        return Err(Refusal::new(
            Condition::DatatypeMismatchNullType,
            vec![("functionName", Fill::Function), ("sqlExpr", Fill::Call)],
        ));
    }
    let DataType::Array {
        element,
        contains_null,
    } = &array.data_type
    else {
        return Err(unexpected_input(
            0,
            &Expect::Array,
            &array.data_type,
            keep(input),
        ));
    };
    let item_type = crate::order::literal_collated(item, &array.data_type);
    let common = input.coercion.common(
        &[element.as_ref().clone(), item_type.clone()],
        CommonKind::WiderWithoutStringPromotion,
        input.mode,
    );
    let Some(common) = common else {
        return Err(Refusal::new(
            Condition::DatatypeMismatchArrayFunctionDiffTypes,
            vec![
                ("functionName", Fill::Function),
                ("dataType", Fill::Text("\"ARRAY\"".to_string())),
                ("leftType", Fill::Text(quoted_type(&array.data_type.sql()))),
                ("rightType", Fill::Text(quoted_type(&item_type.sql()))),
                ("sqlExpr", Fill::Call),
            ],
        ));
    };
    let array_conversion = if **element == common {
        Conversion::Keep
    } else {
        let target = DataType::array(common.clone(), *contains_null);
        let may_be_null = input
            .coercion
            .may_be_null(&array.data_type, &target, input.mode);
        Conversion::Cast(Converted::new(target, may_be_null))
    };
    let item_conversion = if item_type == common {
        Conversion::Keep
    } else {
        let may_be_null = input.coercion.may_be_null(&item_type, &common, input.mode);
        Conversion::Cast(Converted::new(common.clone(), may_be_null))
    };
    crate::order::ordered(&common)?;
    Ok(Bound {
        conversions: vec![array_conversion, item_conversion],
        output: value(DataType::Boolean, any_nullable(input) || *contains_null),
    })
}

fn array_or(input: &RuleInput<'_>) -> Result<(DataType, bool, Vec<Conversion>), Refusal> {
    let bound = DataRule {
        arguments: Arguments::Each {
            expected: vec![Expect::Array],
            repeated: None,
            site: Some(Site::Implicit),
        },
        result: ResultType::Argument(0),
        nullable: Nullable::Arguments,
    }
    .resolve(&RuleInput {
        arguments: input.arguments.get(..1).unwrap_or_default(),
        mode: input.mode,
        coercion: input.coercion,
    })?;
    let Output::Value {
        data_type,
        nullable,
    } = bound.output
    else {
        return Err(internal("an array"));
    };
    Ok((data_type, nullable, bound.conversions))
}

pub(crate) fn array_size_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let (_, nullable, conversions) = array_or(input)?;
    Ok(Bound {
        conversions,
        output: value(DataType::Integer, nullable),
    })
}

pub(crate) fn array_extreme_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let (data_type, _, conversions) = array_or(input)?;
    let DataType::Array { ref element, .. } = data_type else {
        return Err(internal("an array"));
    };
    crate::order::ordered(element)?;
    Ok(Bound {
        conversions,
        output: value(element.as_ref().clone(), true),
    })
}

pub(crate) fn array_distinct_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let expect = Expect::Array;
    let found = first_type(input)?;
    if matches!(found, DataType::Null) {
        let null = DataType::array(DataType::Null, true);
        return Ok(Bound {
            conversions: vec![Conversion::Cast(Converted::null_literal(null.clone()))],
            output: value(null, true),
        });
    }
    if !expect.accepts(found) {
        return Err(unexpected_input(0, &expect, found, keep(input)));
    }
    if let DataType::Array { element, .. } = found {
        crate::order::ordered(element)?;
    }
    Ok(Bound {
        conversions: keep(input),
        output: value(found.clone(), any_nullable(input)),
    })
}

fn map_part(input: &RuleInput<'_>, keys: bool) -> Result<Bound, Refusal> {
    let expect = Expect::Map;
    let found = first_type(input)?;
    if matches!(found, DataType::Null) {
        return Ok(Bound {
            conversions: vec![Conversion::Cast(Converted::null_literal(DataType::map(
                DataType::Null,
                DataType::Null,
                true,
            )))],
            output: value(DataType::array(DataType::Null, true), true),
        });
    }
    let DataType::Map {
        key,
        value: item,
        value_contains_null,
    } = found
    else {
        return Err(unexpected_input(0, &expect, found, keep(input)));
    };
    let _ = value_contains_null;
    let result = if keys {
        DataType::array(key.as_ref().clone(), true)
    } else {
        DataType::array(item.as_ref().clone(), true)
    };
    Ok(Bound {
        conversions: keep(input),
        output: value(result, any_nullable(input)),
    })
}

pub(crate) fn map_keys_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    map_part(input, true)
}

pub(crate) fn map_values_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    map_part(input, false)
}

pub(crate) fn predicate_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    require_array(input)?;
    require_predicate(input)?;
    let nullable = input.arguments.iter().any(|a| a.nullable);
    Ok(Bound {
        conversions: keep(input),
        output: value(DataType::Boolean, nullable),
    })
}

pub(crate) fn array_repeat_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let [item, _] = input.arguments else {
        return Err(internal("two arguments"));
    };
    let bound = DataRule {
        arguments: Arguments::Each {
            expected: vec![Expect::Any, Expect::Exact(DataType::Integer)],
            repeated: None,
            site: Some(Site::Rule("spark.expects_input_types")),
        },
        result: ResultType::Fixed(DataType::Null),
        nullable: Nullable::Never,
    }
    .resolve(input)?;
    let count_nullable = input.arguments.get(1).is_some_and(|a| a.nullable)
        || matches!(bound.conversions.get(1), Some(Conversion::Cast(c)) if c.may_be_null);
    Ok(Bound {
        conversions: bound.conversions,
        output: value(
            DataType::array(item.data_type.clone(), item.nullable),
            count_nullable,
        ),
    })
}

pub(crate) fn array_compact_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let bound = DataRule {
        arguments: Arguments::Each {
            expected: vec![Expect::Array],
            repeated: None,
            site: Some(Site::Implicit),
        },
        result: ResultType::Argument(0),
        nullable: Nullable::Arguments,
    }
    .resolve(input)?;
    let Output::Value {
        data_type: DataType::Array { element, .. },
        nullable,
    } = &bound.output
    else {
        return Err(internal("an array"));
    };
    Ok(Bound {
        conversions: bound.conversions.clone(),
        output: value(DataType::array(element.as_ref().clone(), false), *nullable),
    })
}

pub(crate) fn shuffle_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    if input.arguments.len() > 1 {
        return Err(crate::create::not_yet(
            "shuffle with a seed, which has no cells yet",
        ));
    }
    if let Some(array) = input.arguments.first()
        && array.data_type == DataType::Null
    {
        return Ok(Bound {
            conversions: vec![Conversion::Cast(Converted::null_literal(DataType::array(
                DataType::Null,
                true,
            )))],
            output: value(DataType::array(DataType::Null, true), true),
        });
    }
    DataRule {
        arguments: Arguments::Each {
            expected: vec![Expect::Array],
            repeated: None,
            site: Some(Site::Implicit),
        },
        result: ResultType::Argument(0),
        nullable: Nullable::Arguments,
    }
    .resolve(input)
}

fn sort_call(count: usize) -> Fill {
    if count == 1 {
        Fill::Text("\"sort_array(\u{1}0\u{1}, true)\"".to_string())
    } else {
        Fill::Call
    }
}

pub(crate) fn sort_array_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let Some(array) = input.arguments.first() else {
        return Err(internal("an array"));
    };
    let first = match array.data_type {
        DataType::Array { .. } => Conversion::Keep,
        DataType::Null => Conversion::Cast(Converted::null_literal(DataType::array(
            DataType::Null,
            true,
        ))),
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
        | DataType::Geography(_) => {
            let mut refusal = unexpected_input(0, &Expect::Array, &array.data_type, keep(input));
            if input.arguments.len() == 1 {
                for (_, fill) in &mut refusal.parameters {
                    if matches!(fill, Fill::Call) {
                        *fill = Fill::Text("\"sort_array(\u{1}0\u{1}, true)\"".to_string());
                    }
                }
            }
            return Err(refusal);
        }
    };
    if let DataType::Array { element, .. } = &array.data_type
        && !crate::order::orderable(element)
    {
        return Err(crate::order::unordered(
            Fill::Function,
            &array.data_type,
            sort_call(input.arguments.len()),
        ));
    }
    let mut conversions = vec![first];
    if let Some(order) = input.arguments.get(1) {
        if order.data_type == DataType::Null {
            conversions.push(Conversion::Cast(Converted::null_literal(DataType::Boolean)));
        } else if !order.foldable {
            return Err(Refusal::new(
                Condition::DatatypeMismatchNonFoldableInput,
                vec![
                    ("inputName", Fill::Text("`ascendingOrder`".to_string())),
                    ("inputType", Fill::Text(quoted_type(&order.data_type.sql()))),
                    ("inputExpr", Fill::Argument(1)),
                    ("sqlExpr", Fill::Call),
                ],
            )
            .with_conversions(vec![conversions[0].clone(), Conversion::Keep]));
        } else if order.data_type == DataType::Boolean {
            conversions.push(Conversion::Keep);
        } else {
            return Err(crate::create::not_yet(
                "sort_array with a literal order that is not BOOLEAN, which has no cells yet",
            ));
        }
    }
    let order_nullable = input.arguments.get(1).is_some_and(|order| order.nullable);
    let output = if array.data_type == DataType::Null {
        value(DataType::array(DataType::Null, true), true)
    } else {
        value(array.data_type.clone(), array.nullable || order_nullable)
    };
    Ok(Bound {
        conversions,
        output,
    })
}

pub(crate) fn map_from_arrays_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let [keys, values] = input.arguments else {
        return Err(internal("two arrays"));
    };
    let part = |at: usize, data_type: &DataType| -> Result<(DataType, bool), Refusal> {
        if *data_type == DataType::Null {
            return Ok((DataType::Null, true));
        }
        element_of(data_type)
            .map(|(element, contains_null)| (element.clone(), contains_null))
            .ok_or_else(|| unexpected_input(at, &Expect::Array, data_type, keep(input)))
    };
    let (key, _) = part(0, &keys.data_type)?;
    crate::order::map_key(&key)?;
    let (entry_value, value_null) = part(1, &values.data_type)?;
    let replaced = |data_type: &DataType| {
        if *data_type == DataType::Null {
            Conversion::Cast(Converted::null_literal(DataType::array(
                DataType::Null,
                true,
            )))
        } else {
            Conversion::Keep
        }
    };
    Ok(Bound {
        conversions: vec![replaced(&keys.data_type), replaced(&values.data_type)],
        output: value(
            DataType::map(key, entry_value, value_null),
            keys.nullable || values.nullable,
        ),
    })
}
