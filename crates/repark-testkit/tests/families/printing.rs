use std::collections::BTreeMap;

pub const LITERAL: &str =
    "Spark prints a string literal its collation coercion cast as 'x' collate NAME";
pub const COLLATE_NULL: &str = "Spark prints a collated string type as STRING COLLATE NULL";

pub fn java_double(value: f64) -> String {
    let magnitude = value.abs();
    if magnitude != 0.0 && magnitude.is_finite() && !(1e-3..1e7).contains(&magnitude) {
        let text = format!("{value:e}");
        let (mantissa, exponent) = text.split_once('e').unwrap_or((&text, "0"));
        let mantissa = if mantissa.contains('.') {
            mantissa.to_string()
        } else {
            format!("{mantissa}.0")
        };
        return format!("{mantissa}E{exponent}");
    }
    format!("{value:?}")
}

fn collation_name_end(text: &str) -> usize {
    text.find(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
        .unwrap_or(text.len())
}

pub fn without_literal_collations(text: &str) -> String {
    let mut out = String::new();
    let mut rest = text;
    while let Some(at) = rest.find("' collate ") {
        let head = &rest[..at];
        let Some(open) = head.rfind('\'') else {
            out.push_str(&rest[..=at]);
            rest = &rest[at + 1..];
            continue;
        };
        out.push_str(&head[..open]);
        out.push_str(&head[open + 1..]);
        let tail = &rest[at + "' collate ".len()..];
        rest = &tail[collation_name_end(tail)..];
    }
    out.push_str(rest);
    out
}

pub fn without_type_collations(text: &str) -> String {
    let mut out = String::new();
    let mut rest = text;
    while let Some(at) = rest.find(" COLLATE ") {
        out.push_str(&rest[..at]);
        let tail = &rest[at + " COLLATE ".len()..];
        rest = &tail[collation_name_end(tail)..];
    }
    out.push_str(rest);
    out
}

pub fn collation_printing(
    mine: &BTreeMap<String, String>,
    spark: &BTreeMap<String, String>,
) -> Option<String> {
    if mine.keys().ne(spark.keys()) {
        return None;
    }
    let mut kinds: Vec<&str> = Vec::new();
    for (key, ours) in mine {
        let theirs = spark.get(key)?;
        if ours == theirs {
            continue;
        }
        let kind = if without_literal_collations(theirs) == *ours {
            LITERAL
        } else if theirs.contains(" COLLATE NULL")
            && without_type_collations(theirs) == without_type_collations(ours)
        {
            COLLATE_NULL
        } else {
            return None;
        };
        if !kinds.contains(&kind) {
            kinds.push(kind);
        }
    }
    kinds.sort_unstable();
    Some(format!("printing only: {}", kinds.join("; ")))
}
