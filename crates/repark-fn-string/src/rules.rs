use repark_error::Condition;
use repark_function_api::{
    Arguments, Bound, Conversion, DataRule, Expect, Fill, Nullable, Refusal, ResultType, RuleInput,
    Site, unexpected_input,
};
use repark_types::{Collation, DataType};

use crate::build::each;

fn searchable(collation: Collation) -> bool {
    collation == Collation::utf8_binary() || collation.name().eq_ignore_ascii_case("UTF8_LCASE")
}

fn trimmed(collation: Collation) -> bool {
    collation.name().to_ascii_uppercase().ends_with("_RTRIM")
}

pub(crate) fn mixed_collations(input: &RuleInput<'_>, strings: usize) -> Option<Refusal> {
    if strings < 2 {
        return None;
    }
    let mut found: Vec<Collation> = Vec::new();
    let mut plain = false;
    for argument in input.arguments.iter().take(strings) {
        match &argument.data_type {
            DataType::String(collation) => {
                if !found.contains(collation) {
                    found.push(*collation);
                }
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
            | DataType::Map { .. }
            | DataType::Struct(_)
            | DataType::Variant
            | DataType::Geometry(_)
            | DataType::Geography(_) => plain = true,
        }
    }
    let collated = found
        .iter()
        .any(|collation| *collation != Collation::utf8_binary());
    (collated && (found.len() > 1 || plain)).then(|| {
        Refusal::new(
            Condition::ReparkNotSupportedYet,
            vec![
                (
                    "construct",
                    Fill::Text(
                        "a call whose string arguments meet in another collation, which the dialect's collation table does not hold for this function"
                            .to_string(),
                    ),
                ),
                ("unit", Fill::Text("FN2".to_string())),
            ],
        )
    })
}

pub(crate) fn defaults_shown(
    refusal: Refusal,
    name: &str,
    given: usize,
    defaults: &[&str],
) -> Refusal {
    let total = given + defaults.len();
    let missing = total.saturating_sub(given);
    if missing == 0 || defaults.is_empty() {
        return refusal;
    }
    let mut parts: Vec<String> = (0..given).map(|at| format!("\u{1}{at}\u{1}")).collect();
    parts.extend(defaults.iter().map(|text| (*text).to_string()));
    let mut refusal = refusal;
    for (_, fill) in &mut refusal.parameters {
        if matches!(fill, Fill::Call) {
            *fill = Fill::Text(format!("\"{name}({})\"", parts.join(", ")));
        }
    }
    refusal
}

pub(crate) fn prefixed(
    input: &RuleInput<'_>,
    expected: &[Expect],
    result: ResultType,
    nullable: Nullable,
) -> Result<Bound, Refusal> {
    let count = input.arguments.len().min(expected.len());
    DataRule {
        arguments: each(expected.get(..count).unwrap_or_default().to_vec()),
        result,
        nullable,
    }
    .resolve(input)
}

fn patterned(
    input: &RuleInput<'_>,
    name: &str,
    expected: &[Expect],
    defaults: &[&str],
    result: ResultType,
    nullable: Nullable,
) -> Result<Bound, Refusal> {
    let given = input.arguments.len();
    for (index, argument) in input.arguments.iter().enumerate().take(2) {
        if let DataType::String(collation) = &argument.data_type {
            let refused = if index == 0 {
                !searchable(*collation)
            } else {
                trimmed(*collation)
            };
            if refused {
                let refusal = unexpected_input(
                    index,
                    &Expect::String,
                    &argument.data_type,
                    vec![Conversion::Keep; given],
                );
                let missing = expected.len().saturating_sub(given).min(defaults.len());
                let shown = defaults.get(defaults.len() - missing..).unwrap_or_default();
                return Err(defaults_shown(refusal, name, given, shown));
            }
        }
    }
    prefixed(input, expected, result, nullable).map_err(|refusal| {
        let missing = expected.len().saturating_sub(given).min(defaults.len());
        let shown = defaults.get(defaults.len() - missing..).unwrap_or_default();
        defaults_shown(refusal, name, given, shown)
    })
}

fn three() -> [Expect; 3] {
    [
        Expect::String,
        Expect::String,
        Expect::Exact(DataType::Integer),
    ]
}

pub(crate) fn split_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    patterned(
        input,
        "split",
        &three(),
        &["-1"],
        ResultType::ArrayOf {
            argument: 0,
            contains_null: false,
        },
        Nullable::Arguments,
    )
}

pub(crate) fn regexp_extract_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    patterned(
        input,
        "regexp_extract",
        &three(),
        &["1"],
        ResultType::Argument(0),
        Nullable::Arguments,
    )
}

pub(crate) fn regexp_extract_all_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    patterned(
        input,
        "regexp_extract_all",
        &three(),
        &["1"],
        ResultType::ArrayOf {
            argument: 0,
            contains_null: true,
        },
        Nullable::Arguments,
    )
}

pub(crate) fn regexp_substr_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    patterned(
        input,
        "regexp_substr",
        &three(),
        &[],
        ResultType::Argument(0),
        Nullable::Always,
    )
}

pub(crate) fn regexp_count_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    patterned(
        input,
        "regexp_count",
        &three(),
        &[],
        ResultType::Fixed(DataType::Integer),
        Nullable::Arguments,
    )
}

pub(crate) fn regexp_instr_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    patterned(
        input,
        "regexp_instr",
        &three(),
        &["0"],
        ResultType::Fixed(DataType::Integer),
        Nullable::Arguments,
    )
}

pub(crate) fn regexp_like_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    patterned(
        input,
        "REGEXP_LIKE",
        &three(),
        &[],
        ResultType::Fixed(DataType::Boolean),
        Nullable::Arguments,
    )
}

pub(crate) fn replace_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    if let Some(refusal) = mixed_collations(input, 3) {
        return Err(refusal);
    }
    prefixed(
        input,
        &[Expect::String, Expect::String, Expect::String],
        ResultType::Argument(0),
        Nullable::Arguments,
    )
    .map_err(|refusal| {
        let shown: &[&str] = if input.arguments.len() == 2 {
            &[""]
        } else {
            &[]
        };
        defaults_shown(refusal, "replace", input.arguments.len(), shown)
    })
}

fn two_strings(
    input: &RuleInput<'_>,
    result: DataType,
    nullable: Nullable,
) -> Result<Bound, Refusal> {
    if let Some(refusal) = mixed_collations(input, 2) {
        return Err(refusal);
    }
    prefixed(
        input,
        &[Expect::String, Expect::String],
        ResultType::Fixed(result),
        nullable,
    )
}

fn predicate(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let mut bound = two_strings(input, DataType::Boolean, Nullable::Arguments)?;
    let binary = input
        .arguments
        .iter()
        .all(|argument| matches!(argument.data_type, DataType::Binary));
    if binary && let repark_function_api::Output::Value { nullable, .. } = &mut bound.output {
        *nullable = true;
        bound.conversions = vec![Conversion::Keep; input.arguments.len()];
    }
    Ok(bound)
}

pub(crate) fn contains_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    predicate(input)
}

pub(crate) fn startswith_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    predicate(input)
}

pub(crate) fn endswith_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    predicate(input)
}

pub(crate) fn split_part_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    if let Some(refusal) = mixed_collations(input, 2) {
        return Err(refusal);
    }
    prefixed(
        input,
        &[
            Expect::String,
            Expect::String,
            Expect::Exact(DataType::Integer),
        ],
        ResultType::Argument(0),
        Nullable::Always,
    )
}

fn trimmed_by(
    input: &RuleInput<'_>,
    word: &str,
    single: &str,
    swapped_order: bool,
) -> Result<Bound, Refusal> {
    if let Some(refusal) = mixed_collations(input, 2) {
        return Err(refusal);
    }
    let expected = [Expect::String, Expect::String];
    if input.arguments.len() < 2 {
        return prefixed(
            input,
            &expected,
            ResultType::Argument(0),
            Nullable::Arguments,
        )
        .map_err(|mut refusal| {
            for (_, fill) in &mut refusal.parameters {
                if matches!(fill, Fill::Call) {
                    *fill = Fill::Text(format!("\"{single}(\u{1}0\u{1})\""));
                }
            }
            refusal
        });
    }
    if !swapped_order {
        return prefixed(
            input,
            &expected,
            ResultType::Argument(0),
            Nullable::Arguments,
        )
        .map_err(|mut refusal| {
            for (_, fill) in &mut refusal.parameters {
                if matches!(fill, Fill::Call) {
                    *fill = Fill::Text(format!("\"TRIM({word} \u{1}1\u{1} FROM \u{1}0\u{1})\""));
                }
            }
            refusal
        });
    }
    let swapped: Vec<repark_function_api::Argument> =
        input.arguments.iter().rev().cloned().collect();
    let inner = RuleInput {
        arguments: &swapped,
        mode: input.mode,
        coercion: input.coercion,
    };
    let swap = |conversions: Vec<Conversion>| -> Vec<Conversion> {
        conversions.into_iter().rev().collect()
    };
    match prefixed(
        &inner,
        &expected,
        ResultType::Argument(0),
        Nullable::Arguments,
    ) {
        Ok(mut bound) => {
            bound.conversions = swap(bound.conversions);
            Ok(bound)
        }
        Err(mut refusal) => {
            for (_, fill) in &mut refusal.parameters {
                match fill {
                    Fill::Call => {
                        *fill =
                            Fill::Text(format!("\"TRIM({word} \u{1}0\u{1} FROM \u{1}1\u{1})\""));
                    }
                    Fill::Argument(at) => *at = 1 - (*at).min(1),
                    Fill::Text(_) | Fill::Function => {}
                }
            }
            refusal.conversions = swap(refusal.conversions);
            Err(refusal)
        }
    }
}

pub(crate) fn trim_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    trimmed_by(input, "BOTH", "trim", true)
}

pub(crate) fn btrim_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    trimmed_by(input, "BOTH", "trim", false)
}

pub(crate) fn ltrim_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    trimmed_by(input, "LEADING", "ltrim", true)
}

pub(crate) fn rtrim_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    trimmed_by(input, "TRAILING", "rtrim", true)
}

pub(crate) fn locate_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    if let Some(refusal) = mixed_collations(input, 3) {
        return Err(refusal);
    }
    let mut bound = prefixed(
        input,
        &[
            Expect::String,
            Expect::String,
            Expect::Exact(DataType::Integer),
        ],
        ResultType::Fixed(DataType::Integer),
        Nullable::Arguments,
    )?;
    let nullable =
        input
            .arguments
            .iter()
            .zip(&bound.conversions)
            .take(2)
            .any(|(argument, conversion)| {
                argument.nullable
                    || matches!(conversion, Conversion::Cast(converted) if converted.may_be_null)
            });
    if let repark_function_api::Output::Value {
        nullable: found, ..
    } = &mut bound.output
    {
        *found = nullable;
    }
    Ok(bound)
}

pub(crate) fn instr_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    two_strings(input, DataType::Integer, Nullable::Arguments)
}

fn padded(input: &RuleInput<'_>, name: &str) -> Result<Bound, Refusal> {
    let binary = input
        .arguments
        .first()
        .is_some_and(|a| a.data_type == DataType::Binary)
        && input
            .arguments
            .get(2)
            .is_none_or(|a| a.data_type == DataType::Binary);
    if binary {
        return prefixed(
            input,
            &[
                Expect::Exact(DataType::Binary),
                Expect::Exact(DataType::Integer),
                Expect::Exact(DataType::Binary),
            ],
            ResultType::Fixed(DataType::Binary),
            Nullable::Arguments,
        );
    }
    let strings = [0, 2]
        .iter()
        .filter_map(|at| input.arguments.get(*at))
        .collect::<Vec<_>>();
    let collated: Vec<Collation> = strings
        .iter()
        .filter_map(|a| match &a.data_type {
            DataType::String(collation) => Some(*collation),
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
            | DataType::Array { .. }
            | DataType::Map { .. }
            | DataType::Struct(_)
            | DataType::Variant
            | DataType::Geometry(_)
            | DataType::Geography(_) => None,
        })
        .collect();
    let first = collated.first().copied();
    let mixed = collated.iter().any(|c| *c != Collation::utf8_binary())
        && (collated.len() != strings.len() || collated.iter().any(|c| Some(*c) != first));
    if mixed {
        return Err(not_yet());
    }
    prefixed(
        input,
        &[
            Expect::String,
            Expect::Exact(DataType::Integer),
            Expect::String,
        ],
        ResultType::Argument(0),
        Nullable::Arguments,
    )
    .map_err(|refusal| {
        let shown: &[&str] = if input.arguments.len() == 2 {
            &[" "]
        } else {
            &[]
        };
        defaults_shown(refusal, name, input.arguments.len(), shown)
    })
}

fn not_yet() -> Refusal {
    Refusal::new(
        Condition::ReparkNotSupportedYet,
        vec![
            (
                "construct",
                Fill::Text(
                    "a call whose string arguments meet in another collation, which the dialect's collation table does not hold for this function"
                        .to_string(),
                ),
            ),
            ("unit", Fill::Text("FN2".to_string())),
        ],
    )
}

pub(crate) fn regexp_replace_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    if let Some(refusal) = mixed_collations(input, 4) {
        return Err(refusal);
    }
    let bound = patterned(
        input,
        "regexp_replace",
        &[
            Expect::String,
            Expect::String,
            Expect::String,
            Expect::Exact(DataType::Integer),
        ],
        &["1"],
        ResultType::Argument(0),
        Nullable::Arguments,
    )?;
    if let Some(position) = input.arguments.get(3)
        && !position.foldable
    {
        return Err(Refusal::new(
            Condition::DatatypeMismatchNonFoldableInput,
            vec![
                ("inputName", Fill::Text("`position`".to_string())),
                ("inputType", Fill::Text("\"INT\"".to_string())),
                ("inputExpr", Fill::Argument(3)),
                ("sqlExpr", Fill::Call),
            ],
        )
        .with_conversions(bound.conversions));
    }
    Ok(bound)
}

pub(crate) fn substring_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    prefixed(
        input,
        &[
            Expect::OneOf(vec![Expect::String, Expect::Exact(DataType::Binary)]),
            Expect::Exact(DataType::Integer),
            Expect::Exact(DataType::Integer),
        ],
        ResultType::Argument(0),
        Nullable::Arguments,
    )
    .map_err(|refusal| {
        let shown: &[&str] = if input.arguments.len() == 2 {
            &["2147483647"]
        } else {
            &[]
        };
        defaults_shown(refusal, "substring", input.arguments.len(), shown)
    })
}

pub(crate) fn lpad_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    padded(input, "lpad")
}

pub(crate) fn rpad_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    padded(input, "rpad")
}

pub(crate) fn translate_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    if let Some(refusal) = mixed_collations(input, 3) {
        return Err(refusal);
    }
    prefixed(
        input,
        &[Expect::String, Expect::String, Expect::String],
        ResultType::Argument(0),
        Nullable::Arguments,
    )
}

pub(crate) fn substring_index_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    if let Some(refusal) = mixed_collations(input, 3) {
        return Err(refusal);
    }
    prefixed(
        input,
        &[
            Expect::String,
            Expect::String,
            Expect::Exact(DataType::Integer),
        ],
        ResultType::Argument(0),
        Nullable::Arguments,
    )
}

pub(crate) fn find_in_set_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    two_strings(input, DataType::Integer, Nullable::Arguments)
}

pub(crate) fn levenshtein_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    if input.arguments.len() > 2 {
        return Err(unmeasured("levenshtein with a threshold"));
    }
    two_strings(input, DataType::Integer, Nullable::Arguments)
}

pub(crate) fn uuid_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    if !input.arguments.is_empty() {
        return Err(unmeasured("uuid with a seed"));
    }
    prefixed(
        input,
        &[],
        ResultType::Fixed(DataType::string()),
        Nullable::Never,
    )
}

fn unmeasured(what: &str) -> Refusal {
    Refusal::new(
        Condition::ReparkNotSupportedYet,
        vec![
            (
                "construct",
                Fill::Text(format!("{what}, which has no cells yet")),
            ),
            ("unit", Fill::Text("FN2".to_string())),
        ],
    )
}

pub(crate) fn format_string_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let mut expected = vec![Expect::String];
    expected.extend(std::iter::repeat_n(
        Expect::Any,
        input.arguments.len().saturating_sub(1),
    ));
    let mut bound = DataRule {
        arguments: each(expected),
        result: ResultType::Argument(0),
        nullable: Nullable::Arguments,
    }
    .resolve(input)?;
    let nullable = input.arguments.first().is_some_and(|a| a.nullable)
        || matches!(bound.conversions.first(), Some(Conversion::Cast(c)) if c.may_be_null);
    if let repark_function_api::Output::Value {
        nullable: found, ..
    } = &mut bound.output
    {
        *found = nullable;
    }
    Ok(bound)
}

pub(crate) fn decode_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    if input.arguments.len() != 2 {
        return Err(Refusal::new(
            Condition::ReparkNotSupportedYet,
            vec![
                (
                    "construct",
                    Fill::Text(
                        "decode with a search and result list, which has no cells yet".to_string(),
                    ),
                ),
                ("unit", Fill::Text("FN2".to_string())),
            ],
        ));
    }
    DataRule {
        arguments: Arguments::Each {
            expected: vec![Expect::Exact(DataType::Binary), Expect::String],
            repeated: None,
            site: Some(Site::Implicit),
        },
        result: ResultType::Fixed(DataType::string()),
        nullable: Nullable::Always,
    }
    .resolve(input)
}

fn non_foldable(index: usize, name: &str) -> Refusal {
    Refusal::new(
        Condition::DatatypeMismatchNonFoldableInput,
        vec![
            ("inputName", Fill::Text(format!("`{name}`"))),
            ("inputType", Fill::Text("integer".to_string())),
            ("inputExpr", Fill::Argument(index)),
            ("sqlExpr", Fill::Call),
        ],
    )
}

fn random_seed(input: &RuleInput<'_>) -> Result<Conversion, Refusal> {
    let Some(seed) = input.arguments.get(1) else {
        return Ok(Conversion::Keep);
    };
    match seed.data_type {
        DataType::Null => Ok(Conversion::Cast(
            repark_function_api::Converted::null_literal(DataType::Integer),
        )),
        DataType::Integer | DataType::Long if seed.foldable => Ok(Conversion::Keep),
        DataType::Integer | DataType::Long => Err(non_foldable(1, "seed")),
        DataType::Boolean
        | DataType::Byte
        | DataType::Short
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
        | DataType::Map { .. }
        | DataType::Struct(_)
        | DataType::Variant
        | DataType::Geometry(_)
        | DataType::Geography(_) => Err(unexpected_input(
            1,
            &Expect::OneOf(vec![
                Expect::Exact(DataType::Integer),
                Expect::Exact(DataType::Long),
            ]),
            &seed.data_type,
            vec![Conversion::Keep; input.arguments.len()],
        )),
    }
}

pub(crate) fn randstr_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let Some(length) = input.arguments.first() else {
        return Err(Refusal::new(
            Condition::InternalError,
            vec![("message", Fill::Text("a length".to_string()))],
        ));
    };
    let conversion = if matches!(
        length.data_type,
        DataType::Byte | DataType::Short | DataType::Integer
    ) {
        Conversion::Keep
    } else if let Some(converted) = input.coercion.implicit(
        &length.data_type,
        &Expect::Exact(DataType::Integer),
        Site::Implicit,
        input.mode,
    ) {
        Conversion::Cast(converted)
    } else {
        return Err(unexpected_input(
            0,
            &Expect::Exact(DataType::Integer),
            &length.data_type,
            vec![Conversion::Keep; input.arguments.len()],
        ));
    };
    if !length.foldable {
        return Err(non_foldable(0, "length"));
    }
    let mut conversions = vec![conversion];
    if input.arguments.len() > 1 {
        conversions.push(random_seed(input)?);
    }
    Ok(Bound {
        conversions,
        output: repark_function_api::Output::Value {
            data_type: DataType::string(),
            nullable: false,
        },
    })
}

pub(crate) fn overlay_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    let text = Expect::OneOf(vec![Expect::String, Expect::Exact(DataType::Binary)]);
    let mut expected = vec![
        text.clone(),
        text,
        Expect::Exact(DataType::Integer),
        Expect::Exact(DataType::Integer),
    ];
    expected.truncate(input.arguments.len());
    DataRule {
        arguments: Arguments::Each {
            expected,
            repeated: None,
            site: Some(Site::Implicit),
        },
        result: ResultType::Argument(0),
        nullable: Nullable::Arguments,
    }
    .resolve(input)
    .and_then(|bound| overlaid(input, bound))
    .map_err(|mut refusal| {
        if input.arguments.len() == 3 {
            for (_, fill) in &mut refusal.parameters {
                if matches!(fill, Fill::Call) {
                    *fill = Fill::Text(
                        "\"overlay(\u{1}0\u{1}, \u{1}1\u{1}, \u{1}2\u{1}, -1)\"".to_string(),
                    );
                }
            }
        }
        refusal
    })
}

fn overlaid(input: &RuleInput<'_>, bound: Bound) -> Result<Bound, Refusal> {
    let after = |at: usize| -> DataType {
        match bound.conversions.get(at) {
            Some(Conversion::Cast(converted)) => converted.data_type.clone(),
            Some(Conversion::Keep) | None => input
                .arguments
                .get(at)
                .map_or(DataType::Null, |a| a.data_type.clone()),
        }
    };
    let (text, replace) = (after(0), after(1));
    if (text == DataType::Binary) != (replace == DataType::Binary) {
        return Err(Refusal::new(
            Condition::DatatypeMismatchDataDiffTypes,
            vec![
                ("functionName", Fill::Function),
                (
                    "dataType",
                    Fill::Text(format!(
                        "({} or {})",
                        repark_function_api::quoted_type(&text.sql()),
                        repark_function_api::quoted_type(&replace.sql())
                    )),
                ),
                ("sqlExpr", Fill::Call),
            ],
        )
        .with_conversions(bound.conversions));
    }
    let collated = [&text, &replace].into_iter().find_map(|t| {
        if let DataType::String(collation) = t
            && !collation.is_utf8_binary()
        {
            Some(*collation)
        } else {
            None
        }
    });
    let Some(collation) = collated else {
        return Ok(bound);
    };
    let repark_function_api::Output::Value { nullable, .. } = bound.output else {
        return Ok(bound);
    };
    let mut conversions = bound.conversions;
    for (at, conversion) in conversions.iter_mut().enumerate().take(2) {
        if input
            .arguments
            .get(at)
            .is_some_and(|a| a.data_type == DataType::Null)
            && let Conversion::Cast(converted) = conversion
        {
            converted.data_type = DataType::String(collation);
        }
    }
    Ok(Bound {
        conversions,
        output: repark_function_api::Output::Value {
            data_type: DataType::String(collation),
            nullable,
        },
    })
}
