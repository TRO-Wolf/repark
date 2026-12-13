use crate::options::{LexOptions, StringLiterals};

const BACKSLASH: u16 = b'\\' as u16;
const SINGLE: u16 = b'\'' as u16;
const DOUBLE: u16 = b'"' as u16;

#[must_use]
pub fn string_value(text: &str, options: &LexOptions) -> String {
    match options.string_literals {
        StringLiterals::Unescaped => unescape(text, false),
        StringLiterals::AsWritten => inner(text).1.to_string(),
        StringLiterals::LegacyConsecutive => unescape(text, true),
    }
}

#[must_use]
pub fn identifier_value(text: &str) -> String {
    match inner(text) {
        (Some('`'), body) => body.replace("``", "`"),
        (Some('"'), body) => body.replace("\"\"", "\""),
        (_, body) => body.to_string(),
    }
}

fn inner(text: &str) -> (Option<char>, &str) {
    let mut characters = text.chars();
    let first = characters.next();
    characters.next_back();
    (first, characters.as_str())
}

fn unescape(text: &str, drop_doubled_quotes: bool) -> String {
    let units: Vec<u16> = text.encode_utf16().collect();
    let first = units.first().copied();
    if first == Some(u16::from(b'r')) || first == Some(u16::from(b'R')) {
        return decode(
            units
                .get(2..units.len().saturating_sub(1))
                .unwrap_or_default(),
        );
    }
    let double_quoted = first == Some(DOUBLE);
    let single_quoted = first == Some(SINGLE);
    let unit = |index: usize| units.get(index).copied().unwrap_or_default();
    let length = units.len().saturating_sub(1);
    let mut out: Vec<u16> = Vec::with_capacity(units.len());
    let mut index = 1;
    while index < length {
        let current = unit(index);
        let doubled = index + 1 < length
            && unit(index + 1) == current
            && ((double_quoted && current == DOUBLE) || (single_quoted && current == SINGLE));
        if doubled {
            if !drop_doubled_quotes {
                out.push(current);
            }
            index += 2;
        } else if current != BACKSLASH || index + 1 == length {
            out.push(current);
            index += 1;
        } else {
            index += 1;
            index += escape(&units, index, length, &mut out);
        }
    }
    decode(&out)
}

fn escape(units: &[u16], index: usize, length: usize, out: &mut Vec<u16>) -> usize {
    let unit = |at: usize| units.get(at).copied().unwrap_or_default();
    let after = unit(index);
    if after == u16::from(b'u')
        && index + 5 <= length
        && let Some(value) = hex(units, index + 1, 4)
    {
        out.push(truncate(value));
        return 5;
    }
    if after == u16::from(b'U')
        && index + 9 <= length
        && let Some(value) = hex(units, index + 1, 8)
    {
        if value < 0x10000 {
            out.push(truncate(value));
        } else {
            let offset = value - 0x10000;
            out.push(truncate(offset / 0x400 + 0xd800));
            out.push(truncate(offset % 0x400 + 0xdc00));
        }
        return 9;
    }
    if index + 3 <= length {
        let (first, second, third) = (unit(index), unit(index + 1), unit(index + 2));
        let octal = |digit: u16| (u16::from(b'0')..=u16::from(b'7')).contains(&digit);
        if (first == u16::from(b'0') || first == u16::from(b'1')) && octal(second) && octal(third) {
            let zero = u16::from(b'0');
            out.push((first - zero) * 64 + (second - zero) * 8 + (third - zero));
            return 3;
        }
    }
    match u8::try_from(after).map(char::from) {
        Ok('0') => out.push(0),
        Ok('b') => out.push(8),
        Ok('n') => out.push(10),
        Ok('r') => out.push(13),
        Ok('t') => out.push(9),
        Ok('Z') => out.push(26),
        Ok('%') => out.extend([BACKSLASH, u16::from(b'%')]),
        Ok('_') => out.extend([BACKSLASH, u16::from(b'_')]),
        Ok(_) | Err(_) => out.push(after),
    }
    1
}

fn hex(units: &[u16], start: usize, count: usize) -> Option<u64> {
    let mut value: u64 = 0;
    for at in start..start + count {
        let digit = char::from(u8::try_from(*units.get(at)?).ok()?).to_digit(16)?;
        value = value * 16 + u64::from(digit);
    }
    Some(value)
}

fn truncate(value: u64) -> u16 {
    u16::try_from(value & 0xffff).unwrap_or_default()
}

fn decode(units: &[u16]) -> String {
    char::decode_utf16(units.iter().copied())
        .map(|decoded| decoded.unwrap_or('?'))
        .collect()
}

#[cfg(test)]
mod tests;
