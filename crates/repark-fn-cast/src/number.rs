use repark_error::Condition;
use repark_function_api::{
    Arguments, Bound, Conversion, DataRule, Expect, Fill, Nullable, Output, Refusal, ResultType,
    RuleInput, Site, unexpected_input,
};
use repark_types::{DataType, DecimalType, MAX_DECIMAL_PRECISION, Scalar};

fn not_yet(construct: &str) -> Refusal {
    Refusal::new(
        Condition::ReparkNotSupportedYet,
        vec![
            ("construct", Fill::Text(construct.to_string())),
            ("unit", Fill::Text("FN2".to_string())),
        ],
    )
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum RawToken {
    Digits(usize),
    Point,
    Group,
    Dollar,
    SignS,
    SignMi,
    OpenAngle,
    CloseAngle,
    Invalid,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum GroupPart {
    Digits,
    Sep,
}

#[derive(PartialEq, Eq)]
enum FormatToken {
    DigitGroups {
        parts: Vec<GroupPart>,
        digits: usize,
    },
    Point,
    Dollar,
    SignS,
    SignMi,
    OpenAngle,
    CloseAngle,
    Invalid,
}

#[derive(Clone, Copy)]
enum Slot {
    OpenAngle,
    LeadingSign,
    Dollar,
    Digits,
    Point,
    TrailingSign,
}

const ORDER: [Slot; 8] = [
    Slot::OpenAngle,
    Slot::LeadingSign,
    Slot::Dollar,
    Slot::Digits,
    Slot::Point,
    Slot::Digits,
    Slot::Dollar,
    Slot::TrailingSign,
];

fn raw_tokens(upper: &str) -> Vec<RawToken> {
    let mut open_angles = 0usize;
    let mut body = Vec::new();
    let mut rest = upper;
    while let Some(first) = rest.chars().next() {
        match first {
            '0' | '9' => {
                let after = rest.trim_start_matches(['0', '9']);
                body.push(RawToken::Digits(rest.len() - after.len()));
                rest = after;
            }
            '.' | 'D' => {
                body.push(RawToken::Point);
                rest = rest.strip_prefix(first).unwrap_or_default();
            }
            ',' | 'G' => {
                body.push(RawToken::Group);
                rest = rest.strip_prefix(first).unwrap_or_default();
            }
            '$' => {
                body.push(RawToken::Dollar);
                rest = rest.strip_prefix('$').unwrap_or_default();
            }
            'S' => {
                body.push(RawToken::SignS);
                rest = rest.strip_prefix('S').unwrap_or_default();
            }
            'M' if rest.starts_with("MI") => {
                body.push(RawToken::SignMi);
                rest = rest.strip_prefix("MI").unwrap_or_default();
            }
            'P' if rest.starts_with("PR") => {
                open_angles += 1;
                body.push(RawToken::CloseAngle);
                rest = rest.strip_prefix("PR").unwrap_or_default();
            }
            other => {
                body.push(RawToken::Invalid);
                rest = rest.strip_prefix(other).unwrap_or_default();
            }
        }
    }
    if open_angles == 0 {
        return body;
    }
    let mut out = Vec::with_capacity(open_angles + body.len());
    out.resize(open_angles, RawToken::OpenAngle);
    out.extend(body);
    out
}

fn flush_group(grouped: &mut Vec<FormatToken>, parts: &mut Vec<GroupPart>, digits: &mut usize) {
    if !parts.is_empty() {
        grouped.push(FormatToken::DigitGroups {
            parts: std::mem::take(parts),
            digits: std::mem::take(digits),
        });
    }
}

fn format_tokens(upper: &str) -> Vec<FormatToken> {
    let mut grouped = Vec::new();
    let mut parts = Vec::new();
    let mut digits = 0usize;
    for token in raw_tokens(upper) {
        match token {
            RawToken::Digits(count) => {
                parts.push(GroupPart::Digits);
                digits += count;
            }
            RawToken::Group => parts.push(GroupPart::Sep),
            RawToken::Point => {
                flush_group(&mut grouped, &mut parts, &mut digits);
                grouped.push(FormatToken::Point);
            }
            RawToken::Dollar => {
                flush_group(&mut grouped, &mut parts, &mut digits);
                grouped.push(FormatToken::Dollar);
            }
            RawToken::SignS => {
                flush_group(&mut grouped, &mut parts, &mut digits);
                grouped.push(FormatToken::SignS);
            }
            RawToken::SignMi => {
                flush_group(&mut grouped, &mut parts, &mut digits);
                grouped.push(FormatToken::SignMi);
            }
            RawToken::OpenAngle => {
                flush_group(&mut grouped, &mut parts, &mut digits);
                grouped.push(FormatToken::OpenAngle);
            }
            RawToken::CloseAngle => {
                flush_group(&mut grouped, &mut parts, &mut digits);
                grouped.push(FormatToken::CloseAngle);
            }
            RawToken::Invalid => {
                flush_group(&mut grouped, &mut parts, &mut digits);
                grouped.push(FormatToken::Invalid);
            }
        }
    }
    flush_group(&mut grouped, &mut parts, &mut digits);
    grouped
}

fn has_bad_separators(parts: &[GroupPart]) -> bool {
    let last = parts.len().saturating_sub(1);
    for (at, part) in parts.iter().enumerate() {
        if *part != GroupPart::Sep {
            continue;
        }
        let prev_sep = at
            .checked_sub(1)
            .and_then(|before| parts.get(before))
            .is_some_and(|p| *p == GroupPart::Sep);
        let next_sep = parts.get(at + 1).is_some_and(|p| *p == GroupPart::Sep);
        if at == 0 || at == last || prev_sep || next_sep {
            return true;
        }
    }
    false
}

fn matches_slot(slot: Slot, token: &FormatToken) -> bool {
    match slot {
        Slot::OpenAngle => matches!(token, FormatToken::OpenAngle),
        Slot::LeadingSign => matches!(token, FormatToken::SignMi | FormatToken::SignS),
        Slot::Dollar => matches!(token, FormatToken::Dollar),
        Slot::Digits => matches!(token, FormatToken::DigitGroups { .. }),
        Slot::Point => matches!(token, FormatToken::Point),
        Slot::TrailingSign => matches!(
            token,
            FormatToken::SignMi | FormatToken::SignS | FormatToken::CloseAngle
        ),
    }
}

fn digit_count(token: &FormatToken) -> usize {
    match token {
        FormatToken::DigitGroups { digits, .. } => *digits,
        FormatToken::Point
        | FormatToken::Dollar
        | FormatToken::SignS
        | FormatToken::SignMi
        | FormatToken::OpenAngle
        | FormatToken::CloseAngle
        | FormatToken::Invalid => 0,
    }
}

fn shape(format: &str) -> Option<(usize, usize)> {
    let upper = format.to_uppercase();
    if upper.is_empty() {
        return None;
    }
    let tokens = format_tokens(&upper);
    let first_digit = tokens
        .iter()
        .position(|t| matches!(t, FormatToken::DigitGroups { .. }))?;
    let first_dollar = tokens.iter().position(|t| *t == FormatToken::Dollar);
    let first_point = tokens.iter().position(|t| *t == FormatToken::Point);
    if first_dollar.is_some_and(|at| first_digit < at) {
        return None;
    }
    if let (Some(point), Some(dollar)) = (first_point, first_dollar)
        && point < dollar
    {
        return None;
    }
    for (at, token) in tokens.iter().enumerate() {
        let FormatToken::DigitGroups { parts, .. } = token else {
            continue;
        };
        if first_point.is_none_or(|point| at < point) {
            if has_bad_separators(parts) {
                return None;
            }
        } else if parts.contains(&GroupPart::Sep) {
            return None;
        }
    }
    for unique in [
        FormatToken::Point,
        FormatToken::SignS,
        FormatToken::SignMi,
        FormatToken::Dollar,
        FormatToken::CloseAngle,
    ] {
        if tokens.iter().filter(|token| **token == unique).count() > 1 {
            return None;
        }
    }
    let mut index = 0usize;
    for slot in ORDER {
        if tokens.get(index).is_some_and(|t| matches_slot(slot, t)) {
            index += 1;
        }
    }
    if index < tokens.len() {
        return None;
    }
    let precision = tokens.iter().map(digit_count).sum();
    let scale = first_point.map_or(0, |point| {
        tokens.iter().skip(point + 1).map(digit_count).sum()
    });
    Some((precision, scale))
}

fn result_type(format: &str) -> Result<DataType, Refusal> {
    let Some((precision, scale)) = shape(format) else {
        return Err(not_yet(
            "a number format Spark refuses with INVALID_FORMAT, a condition repark-error lacks",
        ));
    };
    if precision > usize::from(MAX_DECIMAL_PRECISION) {
        return Err(Refusal::new(
            Condition::DecimalPrecisionExceedsMaxPrecision,
            vec![
                ("precision", Fill::Text(precision.to_string())),
                (
                    "maxPrecision",
                    Fill::Text(MAX_DECIMAL_PRECISION.to_string()),
                ),
            ],
        ));
    }
    let decimal = u32::try_from(precision)
        .ok()
        .zip(u32::try_from(scale).ok())
        .and_then(|(p, s)| DecimalType::new(p, s).ok())
        .ok_or_else(|| not_yet("a number format whose decimal type the types crate refuses"))?;
    Ok(DataType::Decimal(decimal))
}

fn is_collated_string(data_type: &DataType) -> bool {
    matches!(data_type, DataType::String(collation) if !collation.is_utf8_binary())
}

fn number_of(input: &RuleInput<'_>, nullable: Nullable) -> Result<Bound, Refusal> {
    let Some(format) = input.arguments.get(1) else {
        return Err(not_yet("a number conversion without a format"));
    };
    let is_string = matches!(format.data_type, DataType::String(_));
    if !is_string
        && input
            .coercion
            .implicit(
                &format.data_type,
                &Expect::String,
                Site::Implicit,
                input.mode,
            )
            .is_none()
    {
        return Err(unexpected_input(
            1,
            &Expect::String,
            &format.data_type,
            vec![Conversion::Keep; input.arguments.len()],
        ));
    }
    let arg0_collated = input
        .arguments
        .first()
        .is_some_and(|arg| is_collated_string(&arg.data_type));
    if !format.foldable {
        if is_collated_string(&format.data_type) || arg0_collated {
            return Err(not_yet("a non-foldable collated number format"));
        }
        let named = if is_string {
            "`attributereference`"
        } else {
            "`cast`"
        };
        return Err(Refusal::new(
            Condition::DatatypeMismatchNonFoldableInput,
            vec![
                ("inputName", Fill::Text(named.to_string())),
                ("inputType", Fill::Text("\"STRING\"".to_string())),
                ("inputExpr", Fill::Argument(1)),
                ("sqlExpr", Fill::Call),
            ],
        ));
    }
    if arg0_collated {
        return Err(not_yet("a number format over a collated string"));
    }
    let Some(Scalar::String(text, _)) = format.value.as_ref() else {
        return Err(not_yet("a number format that is not a string literal"));
    };
    let bound = DataRule {
        arguments: Arguments::Each {
            expected: vec![Expect::String, Expect::Any],
            repeated: None,
            site: Some(Site::Implicit),
        },
        result: ResultType::Fixed(DataType::Null),
        nullable,
    }
    .resolve(input)?;
    let result = result_type(text)?;
    let Output::Value { nullable, .. } = bound.output else {
        return Ok(bound);
    };
    Ok(Bound {
        conversions: bound.conversions,
        output: Output::Value {
            data_type: result,
            nullable,
        },
    })
}

pub(crate) fn to_number_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    number_of(input, Nullable::Arguments)
}

pub(crate) fn try_to_number_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    number_of(input, Nullable::Always)
}
