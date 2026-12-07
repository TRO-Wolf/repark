use std::fmt;

const MICROS_PER_SECOND: i64 = 1_000_000;

pub const SHORT_ZONE_IDS: [(&str, &str); 28] = [
    ("ACT", "Australia/Darwin"),
    ("AET", "Australia/Sydney"),
    ("AGT", "America/Argentina/Buenos_Aires"),
    ("ART", "Africa/Cairo"),
    ("AST", "America/Anchorage"),
    ("BET", "America/Sao_Paulo"),
    ("BST", "Asia/Dhaka"),
    ("CAT", "Africa/Harare"),
    ("CNT", "America/St_Johns"),
    ("CST", "America/Chicago"),
    ("CTT", "Asia/Shanghai"),
    ("EAT", "Africa/Addis_Ababa"),
    ("ECT", "Europe/Paris"),
    ("EST", "-05:00"),
    ("HST", "-10:00"),
    ("IET", "America/Indiana/Indianapolis"),
    ("IST", "Asia/Kolkata"),
    ("JST", "Asia/Tokyo"),
    ("MIT", "Pacific/Apia"),
    ("MST", "-07:00"),
    ("NET", "Asia/Yerevan"),
    ("NST", "Pacific/Auckland"),
    ("PLT", "Asia/Karachi"),
    ("PNT", "America/Phoenix"),
    ("PRT", "America/Puerto_Rico"),
    ("PST", "America/Los_Angeles"),
    ("SST", "Pacific/Guadalcanal"),
    ("VST", "Asia/Ho_Chi_Minh"),
];

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum LocalOffsets {
    Single(i32),
    Gap { before: i32, after: i32 },
    Overlap { before: i32, after: i32 },
}

pub trait ZoneRules: fmt::Debug + Send + Sync {
    fn region(&self, id: &str) -> Option<&dyn RegionRules>;
}

pub trait RegionRules: fmt::Debug + Send + Sync {
    fn offset_at(&self, epoch_second: i64) -> i32;
    fn local_offsets(&self, local_second: i64) -> LocalOffsets;
}

#[derive(Clone, Copy, Debug)]
pub enum Zone<'r> {
    Fixed(i32),
    Region(&'r dyn RegionRules),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Resolved {
    pub local_second: i64,
    pub offset: i32,
}

impl Zone<'_> {
    pub const UTC: Zone<'static> = Zone::Fixed(0);

    #[must_use]
    pub fn offset_at(&self, epoch_second: i64) -> i32 {
        match self {
            Zone::Fixed(offset) => *offset,
            Zone::Region(rules) => rules.offset_at(epoch_second),
        }
    }

    #[must_use]
    pub fn local_offsets(&self, local_second: i64) -> LocalOffsets {
        match self {
            Zone::Fixed(offset) => LocalOffsets::Single(*offset),
            Zone::Region(rules) => rules.local_offsets(local_second),
        }
    }

    #[must_use]
    pub fn resolve(&self, local_second: i64, preferred: Option<i32>) -> Resolved {
        match self.local_offsets(local_second) {
            LocalOffsets::Single(offset) => Resolved {
                local_second,
                offset,
            },
            LocalOffsets::Gap { before, after } => Resolved {
                local_second: local_second.saturating_add(i64::from(after) - i64::from(before)),
                offset: after,
            },
            LocalOffsets::Overlap { before, after } => Resolved {
                local_second,
                offset: if preferred == Some(after) {
                    after
                } else {
                    before
                },
            },
        }
    }

    #[must_use]
    pub fn instant(
        &self,
        local_second: i64,
        micro_of_second: u32,
        preferred: Option<i32>,
    ) -> Option<i64> {
        let resolved = self.resolve(local_second, preferred);
        resolved.instant(micro_of_second)
    }

    #[must_use]
    pub fn local(&self, micros: i64) -> (i64, u32) {
        let second = micros.div_euclid(MICROS_PER_SECOND);
        let micro = u32::try_from(micros.rem_euclid(MICROS_PER_SECOND)).unwrap_or(0);
        (
            second.saturating_add(i64::from(self.offset_at(second))),
            micro,
        )
    }
}

impl Resolved {
    #[must_use]
    pub fn instant(&self, micro_of_second: u32) -> Option<i64> {
        let second = i128::from(self.local_second) - i128::from(self.offset);
        i64::try_from(second * i128::from(MICROS_PER_SECOND) + i128::from(micro_of_second)).ok()
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum ZoneName {
    Offset(i32),
    Region(String),
}

impl ZoneName {
    #[must_use]
    pub fn read(text: &str) -> Option<ZoneName> {
        let widened = widen_minute(&widen_hour(text));
        let id = SHORT_ZONE_IDS
            .iter()
            .find(|(short, _)| *short == widened)
            .map_or(widened.as_str(), |(_, long)| *long);
        zone_of(id)
    }

    #[must_use]
    pub fn zone<'r>(&self, rules: &'r dyn ZoneRules) -> Option<Zone<'r>> {
        match self {
            ZoneName::Offset(offset) => Some(Zone::Fixed(*offset)),
            ZoneName::Region(id) => rules.region(id).map(Zone::Region),
        }
    }

    #[must_use]
    pub fn fixed(&self) -> Option<Zone<'static>> {
        match self {
            ZoneName::Offset(offset) => Some(Zone::Fixed(*offset)),
            ZoneName::Region(_) => None,
        }
    }
}

fn widen_hour(text: &str) -> String {
    let bytes = text.as_bytes();
    let found = (0..bytes.len()).find(|&at| {
        matches!(bytes.get(at), Some(b'+' | b'-'))
            && bytes.get(at + 1).is_some_and(u8::is_ascii_digit)
            && bytes.get(at + 2) == Some(&b':')
    });
    match found.and_then(|at| text.get(..=at).zip(text.get(at + 1..))) {
        Some((head, tail)) => format!("{head}0{tail}"),
        None => text.to_string(),
    }
}

fn widen_minute(text: &str) -> String {
    let bytes = text.as_bytes();
    let tail = bytes
        .len()
        .checked_sub(5)
        .and_then(|at| bytes.get(at..).map(|tail| (at, tail)));
    let split = match tail {
        Some((at, [b'+' | b'-', hour, other, b':', minute]))
            if hour.is_ascii_digit() && other.is_ascii_digit() && minute.is_ascii_digit() =>
        {
            text.get(..at + 4).zip(text.get(at + 4..))
        }
        Some(_) | None => None,
    };
    match split {
        Some((head, last)) => format!("{head}0{last}"),
        None => text.to_string(),
    }
}

fn zone_of(id: &str) -> Option<ZoneName> {
    if id.encode_utf16().count() <= 1 || id.starts_with(['+', '-']) {
        return offset_of(id).map(ZoneName::Offset);
    }
    for prefix in ["UTC", "GMT", "UT"] {
        if let Some(rest) = id.strip_prefix(prefix) {
            if rest.is_empty() {
                return Some(ZoneName::Offset(0));
            }
            if !rest.starts_with(['+', '-']) {
                return region(id);
            }
            return offset_of(rest).map(ZoneName::Offset);
        }
    }
    region(id)
}

fn region(id: &str) -> Option<ZoneName> {
    let mut characters = id.chars();
    let first = characters.next()?;
    let rest_ok = characters
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '~' | '/' | '.' | '_' | '+' | '-'));
    (id.len() >= 2 && first.is_ascii_alphabetic() && rest_ok)
        .then(|| ZoneName::Region(id.to_string()))
}

fn offset_of(text: &str) -> Option<i32> {
    if text == "Z" {
        return Some(0);
    }
    if !text.is_ascii() {
        return None;
    }
    let bytes: Vec<u8> = match text.as_bytes() {
        [sign, hour] => vec![*sign, b'0', *hour],
        other => other.to_vec(),
    };
    let number = |at: usize, colon: bool| -> Option<i32> {
        if colon && at.checked_sub(1).and_then(|before| bytes.get(before)) != Some(&b':') {
            return None;
        }
        let tens = char::from(*bytes.get(at)?).to_digit(10)?;
        let ones = char::from(*bytes.get(at + 1)?).to_digit(10)?;
        i32::try_from(tens * 10 + ones).ok()
    };
    let (hours, minutes, seconds) = match bytes.len() {
        3 => (number(1, false)?, 0, 0),
        5 => (number(1, false)?, number(3, false)?, 0),
        6 => (number(1, false)?, number(4, true)?, 0),
        7 => (number(1, false)?, number(3, false)?, number(5, false)?),
        9 => (number(1, false)?, number(4, true)?, number(7, true)?),
        _ => return None,
    };
    let sign = match bytes.first() {
        Some(b'+') => 1,
        Some(b'-') => -1,
        Some(_) | None => return None,
    };
    (hours <= 18 && minutes <= 59 && seconds <= 59 && (hours < 18 || minutes == 0 && seconds == 0))
        .then_some(sign * (hours * 3600 + minutes * 60 + seconds))
}

#[cfg(test)]
mod tests;
