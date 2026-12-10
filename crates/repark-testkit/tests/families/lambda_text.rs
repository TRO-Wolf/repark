use crate::cells::Written_;

pub fn lambda(part: &str) -> Option<Written_> {
    let (head, body) = part.split_once(" -> ")?;
    let names: Vec<String> = head
        .trim_start_matches('(')
        .trim_end_matches(')')
        .split(", ")
        .map(str::to_string)
        .collect();
    let first = names.first()?;
    if body == first {
        return Some(Written_::Lambda(false, names));
    }
    if body.strip_suffix(" IS NOT NULL") == Some(first.as_str()) {
        return Some(Written_::Lambda(true, names));
    }
    None
}

pub fn text(boolean: bool, names: &[String]) -> String {
    let first = names.first().map_or("", String::as_str);
    let body = if boolean {
        format!("({first} IS NOT NULL)")
    } else {
        first.to_string()
    };
    format!("lambdafunction({body}, {})", names.join(", "))
}

pub fn finished(function: &str, mut texts: Vec<String>) -> Vec<String> {
    let merge = texts
        .get(2)
        .is_some_and(|text| text.starts_with("lambdafunction("));
    if matches!(function, "aggregate" | "reduce") && texts.len() == 3 && merge {
        texts.push("lambdafunction(id, id)".to_string());
    }
    texts
}
