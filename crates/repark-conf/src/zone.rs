const REGION_IDS: &str = include_str!("zone_ids.txt");

const SHORT_IDS: [&str; 28] = [
    "ACT", "AET", "AGT", "ART", "AST", "BET", "BST", "CAT", "CNT", "CST", "CTT", "EAT", "ECT",
    "EST", "HST", "IET", "IST", "JST", "MIT", "MST", "NET", "NST", "PLT", "PNT", "PRT", "PST",
    "SST", "VST",
];

pub(crate) fn is_valid(value: &str) -> bool {
    let normalized = widen_single_minute(&widen_single_hour(value));
    SHORT_IDS.contains(&normalized.as_str()) || is_zone_id(&normalized)
}

pub fn region_ids() -> impl Iterator<Item = &'static str> {
    REGION_IDS.lines().filter(|region| !region.is_empty())
}

fn widen_single_hour(value: &str) -> String {
    let bytes = value.as_bytes();
    let found = (0..bytes.len()).find(|&at| {
        matches!(bytes.get(at), Some(b'+' | b'-'))
            && bytes.get(at + 1).is_some_and(u8::is_ascii_digit)
            && bytes.get(at + 2) == Some(&b':')
    });
    match found.and_then(|at| value.get(..=at).zip(value.get(at + 1..))) {
        Some((head, tail)) => format!("{head}0{tail}"),
        None => value.to_string(),
    }
}

fn widen_single_minute(value: &str) -> String {
    let bytes = value.as_bytes();
    let tail = bytes
        .len()
        .checked_sub(5)
        .and_then(|at| bytes.get(at..).map(|tail| (at, tail)));
    let widened = match tail {
        Some((at, [b'+' | b'-', hour, other_hour, b':', minute]))
            if hour.is_ascii_digit() && other_hour.is_ascii_digit() && minute.is_ascii_digit() =>
        {
            value.get(..at + 4).zip(value.get(at + 4..))
        }
        Some(_) | None => None,
    };
    match widened {
        Some((head, last)) => format!("{head}0{last}"),
        None => value.to_string(),
    }
}

fn is_zone_id(id: &str) -> bool {
    if id.chars().count() <= 1 || id.starts_with(['+', '-']) {
        is_offset(id)
    } else if id.starts_with("UTC") || id.starts_with("GMT") {
        is_prefixed(id, 3)
    } else if id.starts_with("UT") {
        is_prefixed(id, 2)
    } else {
        is_region(id)
    }
}

fn is_prefixed(id: &str, prefix_length: usize) -> bool {
    match id.get(prefix_length..) {
        Some("") => true,
        Some(rest) if rest.starts_with(['+', '-']) => is_offset(rest),
        Some(_) | None => is_region(id),
    }
}

fn is_region(id: &str) -> bool {
    REGION_IDS.lines().any(|region| region == id)
}

fn is_offset(id: &str) -> bool {
    if id == "Z" {
        return true;
    }
    let chars: Vec<char> = id.chars().collect();
    let widened: Vec<char> = match chars.as_slice() {
        [sign, hour] => vec![*sign, '0', *hour],
        other => other.to_vec(),
    };
    let fields = match widened.len() {
        3 => [pair(&widened, 1, false), Some(0), Some(0)],
        5 => [pair(&widened, 1, false), pair(&widened, 3, false), Some(0)],
        6 => [pair(&widened, 1, false), pair(&widened, 4, true), Some(0)],
        7 => [
            pair(&widened, 1, false),
            pair(&widened, 3, false),
            pair(&widened, 5, false),
        ],
        9 => [
            pair(&widened, 1, false),
            pair(&widened, 4, true),
            pair(&widened, 7, true),
        ],
        _ => return false,
    };
    let [Some(hours), Some(minutes), Some(seconds)] = fields else {
        return false;
    };
    matches!(widened.first(), Some('+' | '-'))
        && hours <= 18
        && minutes <= 59
        && seconds <= 59
        && (hours < 18 || minutes + seconds == 0)
}

fn pair(chars: &[char], at: usize, after_colon: bool) -> Option<u32> {
    if after_colon && at.checked_sub(1).and_then(|colon| chars.get(colon)) != Some(&':') {
        return None;
    }
    let tens = chars.get(at)?.to_digit(10)?;
    let ones = chars.get(at + 1)?.to_digit(10)?;
    Some(tens * 10 + ones)
}

#[cfg(test)]
mod tests;
