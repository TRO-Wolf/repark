use super::{BASES, UTF8_LCASE};

const MAX_SUGGESTIONS: usize = 3;
const THRESHOLD: usize = 3;

pub(super) fn plain_levenshtein(a: &str, b: &str) -> usize {
    let short: Vec<char> = a.chars().collect();
    let mut previous: Vec<usize> = (0..=short.len()).collect();
    let mut current = vec![0; short.len() + 1];
    for (row, letter) in b.chars().enumerate() {
        if let Some(first) = current.first_mut() {
            *first = row + 1;
        }
        for (column, other) in short.iter().enumerate() {
            let cost = usize::from(letter != *other);
            let replace = previous.get(column).copied().unwrap_or(0) + cost;
            let delete = previous.get(column + 1).copied().unwrap_or(0) + 1;
            let insert = current.get(column).copied().unwrap_or(0) + 1;
            if let Some(cell) = current.get_mut(column + 1) {
                *cell = replace.min(delete).min(insert);
            }
        }
        std::mem::swap(&mut previous, &mut current);
    }
    previous.last().copied().unwrap_or(0)
}

pub(super) fn levenshtein(a: &str, b: &str) -> usize {
    let (pattern, text) = if a.chars().count() <= b.chars().count() {
        (a, b)
    } else {
        (b, a)
    };
    let pattern: Vec<char> = pattern.chars().collect();
    if pattern.is_empty() {
        return text.chars().count();
    }
    if pattern.len() > 64 {
        return plain_levenshtein(a, b);
    }
    let mut ascii = [0u64; 128];
    let mut wide: Vec<(char, u64)> = Vec::new();
    for (index, letter) in pattern.iter().enumerate() {
        let bit = 1u64 << index;
        match usize::try_from(u32::from(*letter))
            .ok()
            .and_then(|at| ascii.get_mut(at))
        {
            Some(slot) => *slot |= bit,
            None => match wide.iter_mut().find(|(c, _)| c == letter) {
                Some((_, bits)) => *bits |= bit,
                None => wide.push((*letter, bit)),
            },
        }
    }
    let high = 1u64 << (pattern.len() - 1);
    let (mut positive, mut negative, mut score) = (u64::MAX, 0u64, pattern.len());
    for letter in text.chars() {
        let equal = usize::try_from(u32::from(letter))
            .ok()
            .and_then(|at| ascii.get(at).copied())
            .or_else(|| wide.iter().find(|(c, _)| *c == letter).map(|(_, b)| *b))
            .unwrap_or(0);
        let vertical = equal | negative;
        let horizontal = ((equal & positive).wrapping_add(positive) ^ positive) | equal;
        let mut up = negative | !(horizontal | positive);
        let mut down = positive & horizontal;
        if up & high != 0 {
            score += 1;
        } else if down & high != 0 {
            score -= 1;
        }
        up = (up << 1) | 1;
        down <<= 1;
        positive = down | !(vertical | up);
        negative = up & vertical;
    }
    score
}

pub(super) fn proposals(name: &str) -> String {
    let (roots, modifiers): (&[&str], &[&str]) = if name.starts_with("UTF8_") {
        (&BASES[..=UTF8_LCASE], &["_RTRIM"])
    } else {
        (
            &BASES[UTF8_LCASE + 1..],
            &["_CI", "_AI", "_CS", "_AS", "_RTRIM"],
        )
    };
    let upper = name.to_uppercase();
    let mut locale = upper.as_str();
    let mut found: Vec<&str> = Vec::new();
    while let Some(modifier) = modifiers.iter().find(|m| locale.ends_with(**m)) {
        found.push(modifier);
        locale = locale
            .get(..locale.len() - modifier.len())
            .unwrap_or_default();
    }
    found.reverse();
    let mut chosen: Vec<&str> = Vec::new();
    for modifier in found {
        if !chosen.contains(&modifier) {
            chosen.push(modifier);
        }
    }
    if chosen.contains(&"_CI") && chosen.contains(&"_CS") {
        chosen.retain(|m| *m != "_CI");
    }
    if chosen.contains(&"_AI") && chosen.contains(&"_AS") {
        chosen.retain(|m| *m != "_AI");
    }
    let tail = chosen.concat();
    let mut ranked: Vec<(usize, &str)> = roots
        .iter()
        .map(|root| (levenshtein(&root.to_uppercase(), locale), *root))
        .collect();
    ranked.sort_by_key(|(distance, _)| *distance);
    let mut out: Vec<String> = Vec::new();
    for (_, root) in ranked.into_iter().take(MAX_SUGGESTIONS) {
        let suggestion = format!("{root}{tail}");
        if !out.is_empty() && levenshtein(&suggestion.to_uppercase(), &upper) >= THRESHOLD {
            break;
        }
        out.push(suggestion);
    }
    out.join(", ")
}
