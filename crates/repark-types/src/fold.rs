const JAVA_UNCASED: [(u32, u32); 18] = [
    (0x1c89, 0x1c89),
    (0x2c2f, 0x2c2f),
    (0xa7c0, 0xa7c0),
    (0xa7cb, 0xa7cc),
    (0xa7ce, 0xa7ce),
    (0xa7d0, 0xa7d0),
    (0xa7d2, 0xa7d2),
    (0xa7d4, 0xa7d4),
    (0xa7d6, 0xa7d6),
    (0xa7d8, 0xa7d8),
    (0xa7da, 0xa7da),
    (0xa7dc, 0xa7dc),
    (0x10570, 0x1057a),
    (0x1057c, 0x1058a),
    (0x1058c, 0x10592),
    (0x10594, 0x10595),
    (0x10d50, 0x10d65),
    (0x16ea0, 0x16eb8),
];

const ICU_UNCASED: [(u32, u32); 4] = [
    (0xa7ce, 0xa7ce),
    (0xa7d2, 0xa7d2),
    (0xa7d4, 0xa7d4),
    (0x16ea0, 0x16eb8),
];

fn uncased(c: char, ranges: &[(u32, u32)]) -> bool {
    let code = u32::from(c);
    ranges
        .iter()
        .any(|(low, high)| (*low..=*high).contains(&code))
}

fn single(mut mapped: impl Iterator<Item = char>, fallback: char) -> char {
    match (mapped.next(), mapped.next()) {
        (Some(only), None) => only,
        _ => fallback,
    }
}

pub(crate) fn java_fold(c: char) -> char {
    if c == '\u{130}' {
        return 'i';
    }
    if uncased(c, &JAVA_UNCASED) {
        return c;
    }
    let upper = single(c.to_uppercase(), c);
    single(upper.to_lowercase(), upper)
}

pub(crate) fn equals_ignore_case(a: &str, b: &str) -> bool {
    a.encode_utf16().count() == b.encode_utf16().count()
        && a.chars().count() == b.chars().count()
        && a.chars()
            .zip(b.chars())
            .all(|(x, y)| x == y || java_fold(x) == java_fold(y))
}

pub(crate) fn lowercase_key(text: &str) -> String {
    let mut key = String::with_capacity(text.len());
    for c in text.chars() {
        match c {
            '\u{130}' => key.push_str("i\u{307}"),
            '\u{3c2}' => key.push('\u{3c3}'),
            other if uncased(other, &ICU_UNCASED) => key.push(other),
            other => key.push(single(other.to_lowercase(), other)),
        }
    }
    key
}

pub(crate) fn spark_upper(word: &str) -> String {
    word.chars()
        .map(|c| match c {
            '\u{131}' => 'I',
            '\u{17f}' => 'S',
            other => other.to_ascii_uppercase(),
        })
        .collect()
}

#[cfg(test)]
mod tests;
