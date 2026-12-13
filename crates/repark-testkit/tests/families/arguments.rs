use repark_error::Error;
use repark_error::text::read_value;
use repark_function_api::{
    Argument, Coercion, Conversion, Declaration, FunctionLookup, Kind, Mode, Output, Refusal,
    RuleInput, Slot, WithinGroup, Written,
};
use repark_types::{
    DataType, DayTimeField, DayTimeRange, DayTimeValue, DecimalType, DecimalValue, Field, Scalar,
    TimePrecision, TimeValue, YearMonthField, YearMonthRange, YearMonthValue,
};

use crate::assembled::Assembled;
use crate::cells::{Written_, written};
use crate::printing::java_double;

pub fn resolve_call<'a>(
    lookup: &'a Assembled,
    name: &str,
    count: usize,
) -> Result<(&'a Declaration, Vec<Slot>), Error> {
    if count == 2
        && let Some(first) = lookup.candidates(&name.to_lowercase()).first()
        && matches!(
            first.kind(),
            Kind::Aggregate(shape) if shape.within_group == WithinGroup::Required
        )
    {
        let resolved = lookup.resolve(name, &[Written::Positional])?;
        return Ok((resolved.declaration, vec![Slot::Given(0), Slot::Given(1)]));
    }
    let positional = vec![Written::Positional; count];
    let resolved = lookup.resolve(name, &positional)?;
    Ok((resolved.declaration, resolved.slots))
}

pub fn bind_declaration(
    declaration: &Declaration,
    arguments: &[Argument],
    mode: &Mode,
    restricted: &Mode,
    coercion: &dyn Coercion,
) -> Result<(Output, Vec<Conversion>), Refusal> {
    let input = RuleInput {
        arguments,
        mode: restricted,
        coercion,
    };
    if declaration.signature_for(arguments.len()).is_some() {
        let signature = declaration.bind(arguments, mode, coercion)?;
        let conversions = declaration
            .rule()
            .resolve(&input)
            .map(|bound| bound.conversions)
            .unwrap_or_default();
        return Ok((signature.output().clone(), conversions));
    }
    let bound = declaration.rule().resolve(&input)?;
    Ok((bound.output, bound.conversions))
}

const MICROS: [i64; 4] = [86_400_000_000, 3_600_000_000, 60_000_000, 1_000_000];
const UNITS: [&str; 4] = ["DAY", "HOUR", "MINUTE", "SECOND"];

pub fn split_call(question: &str) -> Option<(String, Vec<String>)> {
    let body = question.strip_prefix("SELECT ")?.strip_suffix(" FROM p")?;
    let body = body.split(" OVER (").next()?;
    let (body, order_key) = match body.split_once(" WITHIN GROUP (ORDER BY ") {
        Some((head, rest)) => (head, Some(rest.strip_suffix(')')?.trim().to_string())),
        None => (body, None),
    };
    let open = body.find('(')?;
    let name = body[..open].trim().to_string();
    let inner = body[open + 1..].strip_suffix(')')?;
    let mut parts = Vec::new();
    let mut depth = 0;
    let mut quoted = false;
    let mut current = String::new();
    for character in inner.chars() {
        match character {
            '\'' => {
                quoted = !quoted;
                current.push(character);
            }
            '(' if !quoted => {
                depth += 1;
                current.push(character);
            }
            ')' if !quoted => {
                depth -= 1;
                current.push(character);
            }
            ',' if !quoted && depth == 0 => {
                parts.push(current.trim().to_string());
                current.clear();
            }
            _ => current.push(character),
        }
    }
    if !current.trim().is_empty() {
        parts.push(current.trim().to_string());
    }
    if let Some(key) = order_key {
        parts.insert(0, key);
    }
    Some((name, parts))
}

pub fn split_arguments(inner: &str) -> Vec<String> {
    let mut parts = Vec::new();
    let mut depth = 0_i32;
    let mut quoted = false;
    let mut current = String::new();
    for character in inner.chars() {
        match character {
            '\'' => quoted = !quoted,
            '(' | '<' if !quoted => depth += 1,
            ')' | '>' if !quoted => depth -= 1,
            ',' if !quoted && depth == 0 => {
                parts.push(current.trim().to_string());
                current.clear();
                continue;
            }
            _ => {}
        }
        current.push(character);
    }
    if !current.trim().is_empty() {
        parts.push(current.trim().to_string());
    }
    parts
}

pub fn read(part: &str) -> Option<Written_> {
    if let Some(inner) = part
        .strip_prefix("coalesce(")
        .and_then(|rest| rest.strip_suffix(')'))
    {
        let (data_type, nullable) = typed(inner)?;
        return Some(Written_::Foldable(data_type, nullable, pretty(part)));
    }
    let Some(value) = constant(part) else {
        return written(part);
    };
    let text = match &value {
        Scalar::String(text, _) => Some(text.clone()),
        _ => None,
    };
    let shown = printed(&value, part);
    Some(text.map_or_else(|| Written_::Value(value, shown), Written_::Text))
}

fn pretty(text: &str) -> String {
    match constant(text) {
        Some(Scalar::String(ref value, _)) => return value.clone(),
        Some(value) if !text.starts_with("CAST(") => return printed(&value, text),
        Some(_) | None => {}
    }
    let Some((name, inner)) = text
        .split_once('(')
        .and_then(|(name, rest)| Some((name, rest.strip_suffix(')')?)))
    else {
        return text.to_string();
    };
    let parts: Vec<String> = split_arguments(inner)
        .iter()
        .map(|part| pretty(part))
        .collect();
    format!("{name}({})", parts.join(", "))
}

fn printed(value: &Scalar, written: &str) -> String {
    match value {
        Scalar::Byte(v) => v.to_string(),
        Scalar::Short(v) => v.to_string(),
        Scalar::Integer(v) => v.to_string(),
        Scalar::Long(v) => v.to_string(),
        Scalar::Float(v) => java_double(f64::from(*v)),
        Scalar::Double(v) => java_double(*v),
        Scalar::Decimal(_) => written.trim_end_matches("BD").to_string(),
        Scalar::DayTimeInterval(_)
            if !written.starts_with("INTERVAL '") || written.contains(" DAY") =>
        {
            written.to_string()
        }
        Scalar::DayTimeInterval(_) => {
            let body = &written["INTERVAL '".len()..];
            let lead = body
                .find(|c: char| !c.is_ascii_digit())
                .unwrap_or(body.len());
            if lead == 1 {
                format!("INTERVAL '0{body}")
            } else {
                written.to_string()
            }
        }
        _ => written.to_string(),
    }
}

fn typed(text: &str) -> Option<(DataType, bool)> {
    if text == "NULL" {
        return Some((DataType::Null, true));
    }
    if text == "true" || text == "false" {
        return Some((DataType::Boolean, false));
    }
    if let Some(value) = constant(text) {
        return Some((value.data_type(), matches!(value, Scalar::Null(_))));
    }
    let open = text.find('(')?;
    let inner = text[open + 1..].strip_suffix(')')?;
    let parts = split_arguments(inner);
    match &text[..open] {
        "array" => {
            let members = parts
                .iter()
                .map(|part| typed(part))
                .collect::<Option<Vec<_>>>()?;
            let element = members.first().map_or(DataType::Null, |m| m.0.clone());
            let nullable = members.iter().any(|m| m.1);
            Some((DataType::array(element, nullable), false))
        }
        "map" => {
            let [key, value] = parts.as_slice() else {
                return None;
            };
            let (key, (value, nullable)) = (typed(key)?.0, typed(value)?);
            Some((DataType::map(key, value, nullable), false))
        }
        "named_struct" => {
            let mut fields = Vec::new();
            for pair in parts.chunks(2) {
                let [name, value] = pair else { return None };
                let name = name.strip_prefix('\'')?.strip_suffix('\'')?;
                let (data_type, nullable) = typed(value)?;
                fields.push(Field::new(name, data_type, nullable));
            }
            Some((DataType::Struct(fields), false))
        }
        _ => None,
    }
}

fn constant(text: &str) -> Option<Scalar> {
    if let Some(sql) = text
        .strip_prefix("CAST(NULL AS ")
        .and_then(|rest| rest.strip_suffix(')'))
    {
        return sql_type(sql).map(Scalar::Null);
    }
    if let Some(body) = quoted(text, "DATE ") {
        return date(body)
            .and_then(|days| i32::try_from(days).ok())
            .map(Scalar::Date);
    }
    if let Some(body) = quoted(text, "TIMESTAMP ") {
        return micros(body).map(Scalar::Timestamp);
    }
    if let Some(body) = quoted(text, "TIMESTAMP_NTZ ") {
        return micros(body).map(Scalar::TimestampNtz);
    }
    if let Some(body) = quoted(text, "TIME ") {
        let nanos = clock(body)?.checked_mul(1000)?;
        let value = TimeValue::new(nanos, TimePrecision::new(6).ok()?).ok()?;
        return Some(Scalar::Time(value));
    }
    if let Some(body) = quoted(text, "X") {
        return hex(body).map(Scalar::Binary);
    }
    if text.starts_with("INTERVAL '") {
        return interval(text);
    }
    if let Some(body) = text.strip_prefix('\'').and_then(|t| t.strip_suffix('\'')) {
        return unescape(body).map(Scalar::string);
    }
    number(text)
}

fn quoted<'a>(text: &'a str, prefix: &str) -> Option<&'a str> {
    text.strip_prefix(prefix)?
        .strip_prefix('\'')?
        .strip_suffix('\'')
}

fn unescape(body: &str) -> Option<String> {
    let mut out = String::new();
    let mut characters = body.chars();
    while let Some(character) = characters.next() {
        if character != '\\' {
            out.push(character);
            continue;
        }
        match characters.next()? {
            'u' => {
                let code: String = characters.by_ref().take(4).collect();
                out.push(char::from_u32(u32::from_str_radix(&code, 16).ok()?)?);
            }
            other => out.push(other),
        }
    }
    Some(out)
}

fn hex(body: &str) -> Option<Vec<u8>> {
    (0..body.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(body.get(at..at + 2)?, 16).ok())
        .collect()
}

fn date(body: &str) -> Option<i64> {
    let mut parts = body.splitn(3, '-').map(|part| part.parse::<i64>().ok());
    let (year, month, day) = (parts.next()??, parts.next()??, parts.next()??);
    let shifted = if month <= 2 { year - 1 } else { year };
    let era = shifted.div_euclid(400);
    let of_era = shifted - era * 400;
    let of_year = (153 * ((month + 9) % 12) + 2) / 5 + day - 1;
    Some(era * 146_097 + of_era * 365 + of_era / 4 - of_era / 100 + of_year - 719_468)
}

fn clock(body: &str) -> Option<i64> {
    let (whole, fraction) = body.split_once('.').unwrap_or((body, ""));
    let mut total = 0_i64;
    for (at, part) in whole.split(':').enumerate() {
        total += part.parse::<i64>().ok()? * MICROS.get(at + 1)?;
    }
    let padded = format!("{fraction:0<6}");
    Some(total + padded.get(..6)?.parse::<i64>().ok()?)
}

fn micros(body: &str) -> Option<i64> {
    let (day, time) = body.split_once(' ')?;
    date(day)?.checked_mul(MICROS[0])?.checked_add(clock(time)?)
}

fn interval(text: &str) -> Option<Scalar> {
    let rest = text.strip_prefix("INTERVAL '")?;
    let (body, units) = rest.split_once("' ")?;
    let (start, end) = units.split_once(" TO ").unwrap_or((units, units));
    let numbers = body
        .split([' ', ':', '-'])
        .map(|part| part.parse::<i64>().ok())
        .collect::<Option<Vec<_>>>()?;
    let month = |unit: &str| match unit {
        "YEAR" => Some(YearMonthField::Year),
        "MONTH" => Some(YearMonthField::Month),
        _ => None,
    };
    if let (Some(from), Some(to)) = (month(start), month(end)) {
        let months = match numbers.as_slice() {
            [years, months] => years * 12 + months,
            [count] if start == "YEAR" => count * 12,
            [count] => *count,
            _ => return None,
        };
        let range = YearMonthRange::new(from, to).ok()?;
        let value = YearMonthValue::new(i32::try_from(months).ok()?, range).ok()?;
        return Some(Scalar::YearMonthInterval(value));
    }
    let first = UNITS.iter().position(|unit| *unit == start)?;
    let last = UNITS.iter().position(|unit| *unit == end)?;
    let fields = [
        DayTimeField::Day,
        DayTimeField::Hour,
        DayTimeField::Minute,
        DayTimeField::Second,
    ];
    let mut total = 0_i64;
    for (at, number) in numbers.iter().enumerate() {
        total += number * MICROS.get(first + at)?;
    }
    let range = DayTimeRange::new(fields[first], fields[last]).ok()?;
    Some(Scalar::DayTimeInterval(
        DayTimeValue::new(total, range).ok()?,
    ))
}

fn number(text: &str) -> Option<Scalar> {
    if let Some(byte) = text.strip_suffix('Y').and_then(|n| n.parse().ok()) {
        return Some(Scalar::Byte(byte));
    }
    if let Some(short) = text.strip_suffix('S').and_then(|n| n.parse().ok()) {
        return Some(Scalar::Short(short));
    }
    if let Some(long) = text.strip_suffix('L').and_then(|n| n.parse().ok()) {
        return Some(Scalar::Long(long));
    }
    if let Some(float) = text.strip_suffix('F').and_then(|n| n.parse().ok()) {
        return Some(Scalar::Float(float));
    }
    if let Some(decimal) = text.strip_suffix("BD") {
        return decimal_value(decimal);
    }
    if let Some(double) = text.strip_suffix('D').and_then(|n| n.parse().ok()) {
        return Some(Scalar::Double(double));
    }
    text.parse().ok().map(Scalar::Integer)
}

fn decimal_value(text: &str) -> Option<Scalar> {
    let (negative, digits) = text
        .strip_prefix('-')
        .map_or((false, text), |rest| (true, rest));
    let (whole, fraction) = digits.split_once('.').unwrap_or((digits, ""));
    let joined = format!("{whole}{fraction}");
    if whole.is_empty() || !joined.chars().all(|c| c.is_ascii_digit()) {
        return None;
    }
    let magnitude: i128 = joined.parse().ok()?;
    let significant = joined.trim_start_matches('0').len();
    let scale = u32::try_from(fraction.len()).ok()?;
    let precision = u32::try_from(significant.max(fraction.len()).max(1)).ok()?;
    let data_type = DecimalType::new(precision, scale).ok()?;
    let unscaled = if negative { -magnitude } else { magnitude };
    Some(Scalar::Decimal(
        DecimalValue::new(unscaled, data_type).ok()?,
    ))
}

pub fn sql_type(text: &str) -> Option<DataType> {
    let text = text.trim();
    let inner = |prefix: &str| text.strip_prefix(prefix)?.strip_suffix('>');
    if let Some(element) = inner("ARRAY<") {
        return Some(DataType::array(sql_type(element)?, true));
    }
    if let Some(pair) = inner("MAP<") {
        let [key, value] = <[String; 2]>::try_from(split_arguments(pair)).ok()?;
        return Some(DataType::map(sql_type(&key)?, sql_type(&value)?, true));
    }
    if let Some(members) = inner("STRUCT<") {
        let mut fields = Vec::new();
        for member in split_arguments(members) {
            let (name, data_type) = member.split_once(": ")?;
            fields.push(Field::new(name, sql_type(data_type)?, true));
        }
        return Some(DataType::Struct(fields));
    }
    let stored = if let Some(name) = text.strip_prefix("STRING COLLATE ") {
        format!("(string \"{name}\")")
    } else if let Some(pair) = text
        .strip_prefix("DECIMAL(")
        .and_then(|t| t.strip_suffix(')'))
    {
        let (precision, scale) = pair.split_once(',')?;
        format!("(decimal {} {})", precision.trim(), scale.trim())
    } else if let Some(precision) = text.strip_prefix("TIME(").and_then(|t| t.strip_suffix(')')) {
        format!("(time {precision})")
    } else if let Some(units) = text.strip_prefix("INTERVAL ") {
        let (start, end) = units.split_once(" TO ").unwrap_or((units, units));
        let family = if matches!(start, "YEAR" | "MONTH") {
            "year_month"
        } else {
            "day_time"
        };
        format!("({family} {} {})", start.to_lowercase(), end.to_lowercase())
    } else {
        let atom = match text {
            "BOOLEAN" => "boolean",
            "TINYINT" => "byte",
            "SMALLINT" => "short",
            "INT" => "int",
            "BIGINT" => "long",
            "FLOAT" => "float",
            "DOUBLE" => "double",
            "STRING" => "string",
            "BINARY" => "binary",
            "DATE" => "date",
            "TIMESTAMP" => "timestamp",
            "TIMESTAMP_NTZ" => "timestamp_ntz",
            "INTERVAL" => "calendar_interval",
            "VARIANT" => "variant",
            _ => return None,
        };
        atom.to_string()
    };
    read_value(&stored).ok()
}
