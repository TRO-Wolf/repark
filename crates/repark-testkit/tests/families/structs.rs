use repark_testkit::stored::Typing;

use crate::cells::{Call, Written_, call_for};

fn column(part: &Written_, tuple: &[usize]) -> Option<usize> {
    if let Written_::Swept(slot) = part {
        return tuple.get(*slot).copied();
    }
    if let Written_::Column(index) = part {
        return Some(*index);
    }
    None
}

pub fn names_a_field(name: &str, parts: &[Written_]) -> bool {
    name.eq_ignore_ascii_case("arrays_zip")
        && parts
            .iter()
            .any(|part| matches!(part, Written_::Swept(_) | Written_::Column(_)))
}

pub fn called<'a>(
    name: &'a str,
    typing: &Typing,
    parts: &[Written_],
    tuple: &[usize],
) -> (&'a str, Call) {
    if !name.eq_ignore_ascii_case("struct") {
        return (name, call_for(typing, parts, tuple));
    }
    let mut named = Vec::with_capacity(parts.len() * 2);
    for (place, part) in parts.iter().enumerate() {
        let field = column(part, tuple)
            .and_then(|index| typing.columns().get(index))
            .map_or_else(|| format!("col{}", place + 1), |f| f.name().to_string());
        named.push(Written_::Text(field));
        named.push(part.clone());
    }
    ("named_struct", call_for(typing, &named, tuple))
}
