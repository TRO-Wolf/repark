use repark_error::Condition;
use repark_function_api::{
    Arguments, Bound, Conversion, DataRule, Expect, Fill, Nullable, Refusal, ResultType, RuleInput,
    Site, unexpected_input,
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
enum Token {
    Digit,
    Point,
    Group,
    Dollar,
    Sign,
    Bracket,
}

fn tokens(format: &str) -> Option<Vec<Token>> {
    let upper = format.to_ascii_uppercase();
    let mut rest = upper.as_str();
    let mut out = Vec::new();
    while let Some(first) = rest.chars().next() {
        let (token, width) = match first {
            '0' | '9' => (Token::Digit, 1),
            '.' | 'D' => (Token::Point, 1),
            ',' | 'G' => (Token::Group, 1),
            '$' => (Token::Dollar, 1),
            'S' => (Token::Sign, 1),
            'M' if rest.starts_with("MI") => (Token::Sign, 2),
            'P' if rest.starts_with("PR") => (Token::Bracket, 2),
            _ => return None,
        };
        out.push(token);
        rest = rest.get(width..)?;
    }
    Some(out)
}

fn shape(format: &str) -> Option<(usize, usize)> {
    let all = tokens(format)?;
    let count = |wanted: Token| all.iter().filter(|t| **t == wanted).count();
    if count(Token::Point) > 1 || count(Token::Dollar) > 1 {
        return None;
    }
    if count(Token::Sign) + count(Token::Bracket) > 1 {
        return None;
    }
    let last = all.len().checked_sub(1)?;
    for (at, token) in all.iter().enumerate() {
        match token {
            Token::Sign if at != 0 && at != last => return None,
            Token::Bracket if at != last => return None,
            Token::Group => {
                let before = at.checked_sub(1).and_then(|b| all.get(b));
                let after = all.get(at + 1);
                if before != Some(&Token::Digit) || after != Some(&Token::Digit) {
                    return None;
                }
                if all.iter().take(at).any(|t| *t == Token::Point) {
                    return None;
                }
            }
            Token::Digit | Token::Point | Token::Dollar | Token::Sign | Token::Bracket => {}
        }
    }
    let digits = count(Token::Digit);
    if digits == 0 {
        return None;
    }
    let scale = all
        .iter()
        .skip_while(|t| **t != Token::Point)
        .filter(|t| **t == Token::Digit)
        .count();
    Some((digits, scale))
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

fn number_of(input: &RuleInput<'_>, nullable: Nullable) -> Result<Bound, Refusal> {
    let Some(format) = input.arguments.get(1) else {
        return Err(not_yet("a number conversion without a format"));
    };
    let named = if matches!(format.data_type, DataType::String(collation) if collation.is_utf8_binary())
    {
        "`attributereference`"
    } else if matches!(format.data_type, DataType::String(_))
        || input
            .coercion
            .implicit(
                &format.data_type,
                &Expect::String,
                Site::Implicit,
                input.mode,
            )
            .is_some()
    {
        "`cast`"
    } else {
        return Err(unexpected_input(
            1,
            &Expect::String,
            &format.data_type,
            vec![Conversion::Keep; input.arguments.len()],
        ));
    };
    if !format.foldable {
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
    let Some(Scalar::String(text, _)) = format.value.as_ref() else {
        return Err(not_yet("a number format that is not a string literal"));
    };
    let result = result_type(text)?;
    DataRule {
        arguments: Arguments::Each {
            expected: vec![Expect::String, Expect::Any],
            repeated: None,
            site: Some(Site::Implicit),
        },
        result: ResultType::Fixed(result),
        nullable,
    }
    .resolve(input)
}

pub(crate) fn to_number_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    number_of(input, Nullable::Arguments)
}

pub(crate) fn try_to_number_rule(input: &RuleInput<'_>) -> Result<Bound, Refusal> {
    number_of(input, Nullable::Always)
}
