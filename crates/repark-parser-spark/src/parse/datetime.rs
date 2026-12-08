const MICROS_PER_DAY: i64 = 86_400_000_000;

pub(crate) struct Stamp {
    pub(crate) micros: i64,
    pub(crate) just_time: bool,
    pub(crate) zone: Option<Result<i32, ()>>,
    pub(crate) region: bool,
}

fn trimmed(text: &str) -> &[u8] {
    let bytes = text.as_bytes();
    let keep = |b: &u8| *b > b' ' && *b != 0x7f;
    let start = bytes.iter().position(keep).unwrap_or(bytes.len());
    let end = bytes.iter().rposition(keep).map_or(start, |at| at + 1);
    bytes.get(start..end).unwrap_or_default()
}

pub(crate) fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let year = if month <= 2 { year - 1 } else { year };
    let era = year.div_euclid(400);
    let of_era = year - era * 400;
    let shifted = (month + 9) % 12;
    let of_year = (153 * shifted + 2) / 5 + day - 1;
    let of_era_day = of_era * 365 + of_era / 4 - of_era / 100 + of_year;
    era * 146_097 + of_era_day - 719_468
}

fn valid_date(year: i64, month: i64, day: i64) -> bool {
    let leap = year.rem_euclid(4) == 0 && (year.rem_euclid(100) != 0 || year.rem_euclid(400) == 0);
    let last = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if leap => 29,
        2 => 28,
        _ => return false,
    };
    (1..=last).contains(&day) && (-999_999_999..=999_999_999).contains(&year)
}

pub(crate) fn parse_date(text: &str) -> Option<i32> {
    let bytes = trimmed(text);
    let digits_ok = |segment: usize, digits: usize| {
        (segment == 0 && (4..=7).contains(&digits)) || (segment != 0 && (1..=2).contains(&digits))
    };
    if bytes.is_empty() {
        return None;
    }
    let mut segments = [1i64, 1, 1];
    let mut sign = 1;
    let mut index = 0;
    let mut value = 0i64;
    let mut digits = 0;
    let mut at = 0;
    if let Some(b'-' | b'+') = bytes.first() {
        sign = if bytes.first() == Some(&b'-') { -1 } else { 1 };
        at = 1;
    }
    while at < bytes.len() && index < 3 && !matches!(bytes.get(at), Some(b' ' | b'T')) {
        let byte = *bytes.get(at)?;
        if index < 2 && byte == b'-' {
            if !digits_ok(index, digits) {
                return None;
            }
            *segments.get_mut(index)? = value;
            value = 0;
            digits = 0;
            index += 1;
        } else if byte.is_ascii_digit() {
            value = value * 10 + i64::from(byte - b'0');
            digits += 1;
        } else {
            return None;
        }
        at += 1;
    }
    if !digits_ok(index, digits) || (index < 2 && at < bytes.len()) {
        return None;
    }
    *segments.get_mut(index)? = value;
    let [year, month, day] = segments;
    let year = sign * year;
    if !valid_date(year, month, day) {
        return None;
    }
    i32::try_from(days_from_civil(year, month, day)).ok()
}

struct Scan {
    segments: [i64; 9],
    index: usize,
    value: i64,
    digits: usize,
    at: usize,
    fraction_digits: usize,
    just_time: bool,
    year_sign: Option<i64>,
    zone: Option<String>,
}

fn digits_ok(segment: usize, digits: usize) -> bool {
    segment == 6
        || (segment == 0 && (4..=6).contains(&digits))
        || (segment == 7 && digits <= 2)
        || (segment != 0 && segment != 6 && segment != 7 && (1..=2).contains(&digits))
}

impl Scan {
    fn close(&mut self) -> Option<()> {
        if !digits_ok(self.index, self.digits) {
            return None;
        }
        *self.segments.get_mut(self.index)? = self.value;
        self.value = 0;
        self.digits = 0;
        self.index += 1;
        Some(())
    }

    fn separator(&mut self, bytes: &[u8], byte: u8) -> Option<()> {
        let index = self.index;
        if self.at == 0 && byte == b'T' {
            self.just_time = true;
            self.index += 3;
        } else if index < 2 {
            if byte == b'-' {
                self.close()?;
            } else if index == 0 && byte == b':' && self.year_sign.is_none() {
                self.just_time = true;
                if !digits_ok(3, self.digits) {
                    return None;
                }
                *self.segments.get_mut(3)? = self.value;
                self.value = 0;
                self.digits = 0;
                self.index = 4;
            } else {
                return None;
            }
        } else if index == 2 {
            if byte != b' ' && byte != b'T' {
                return None;
            }
            self.close()?;
        } else if index == 3 || index == 4 {
            if byte != b':' {
                return None;
            }
            self.close()?;
        } else if index == 5 || index == 6 {
            if byte == b'.' && index == 5 {
                self.close()?;
            } else {
                self.close()?;
                self.zone = Some(String::from_utf8_lossy(bytes.get(self.at..)?).to_string());
                self.at = bytes.len() - 1;
            }
            if self.index == 6 && byte != b'.' {
                self.index += 1;
            }
        } else if index < 9 && (byte == b':' || byte == b' ') {
            self.close()?;
        } else {
            return None;
        }
        Some(())
    }
}

fn segments_of(bytes: &[u8]) -> Option<([i64; 9], Option<String>, bool, bool)> {
    if bytes.is_empty() {
        return None;
    }
    let mut scan = Scan {
        segments: [1, 1, 1, 0, 0, 0, 0, 0, 0],
        index: 0,
        value: 0,
        digits: 0,
        at: 0,
        fraction_digits: 0,
        just_time: false,
        year_sign: None,
        zone: None,
    };
    if let Some(b'-' | b'+') = bytes.first() {
        scan.year_sign = Some(if bytes.first() == Some(&b'-') { -1 } else { 1 });
        scan.at = 1;
    }
    while scan.at < bytes.len() {
        let byte = *bytes.get(scan.at)?;
        if byte.is_ascii_digit() {
            if scan.index == 6 {
                scan.fraction_digits += 1;
            }
            if scan.index != 6 || scan.digits < 6 {
                scan.value = scan
                    .value
                    .checked_mul(10)?
                    .checked_add(i64::from(byte - b'0'))?;
            }
            scan.digits += 1;
        } else {
            scan.separator(bytes, byte)?;
        }
        scan.at += 1;
    }
    if !digits_ok(scan.index, scan.digits) {
        return None;
    }
    *scan.segments.get_mut(scan.index)? = scan.value;
    while scan.fraction_digits < 6 {
        *scan.segments.get_mut(6)? *= 10;
        scan.fraction_digits += 1;
    }
    let year = i32::try_from(*scan.segments.first()?).ok()?;
    *scan.segments.first_mut()? = i64::from(year) * scan.year_sign.unwrap_or(1);
    Some((
        scan.segments,
        scan.zone,
        scan.just_time,
        scan.year_sign.is_some(),
    ))
}

fn zone_offset(name: &str) -> (Option<i32>, bool) {
    let name = name.trim();
    let mut fixed = name.to_string();
    let bytes = name.as_bytes();
    if let Some(at) = bytes.iter().position(|b| *b == b'+' || *b == b'-')
        && bytes.get(at + 1).is_some_and(u8::is_ascii_digit)
        && bytes.get(at + 2) == Some(&b':')
    {
        fixed.insert(at + 1, '0');
    }
    let fixed_bytes = fixed.as_bytes().to_vec();
    if fixed_bytes.len() >= 5 {
        let tail = fixed_bytes.len() - 5;
        if matches!(fixed_bytes.get(tail), Some(b'+' | b'-'))
            && fixed_bytes.get(tail + 1).is_some_and(u8::is_ascii_digit)
            && fixed_bytes.get(tail + 2).is_some_and(u8::is_ascii_digit)
            && fixed_bytes.get(tail + 3) == Some(&b':')
            && fixed_bytes.get(tail + 4).is_some_and(u8::is_ascii_digit)
        {
            fixed.insert(fixed.len() - 1, '0');
        }
    }
    let upper = fixed.to_ascii_uppercase();
    if upper.starts_with('+') || upper.starts_with('-') {
        return (java_offset(&fixed), false);
    }
    for prefix in ["UTC", "GMT", "UT"] {
        if let Some(rest) = fixed.strip_prefix(prefix) {
            if rest.is_empty() {
                return (Some(0), false);
            }
            if rest.starts_with('+') || rest.starts_with('-') {
                return (java_offset(rest), false);
            }
        }
    }
    if fixed == "Z" {
        return (Some(0), false);
    }
    (None, true)
}

fn java_offset(text: &str) -> Option<i32> {
    let sign = if text.starts_with('-') { -1 } else { 1 };
    let body = text.get(1..)?;
    let parts: Vec<&str> = body.split(':').collect();
    let number = |part: &str| -> Option<i32> {
        (part.len() == 2 && part.bytes().all(|b| b.is_ascii_digit())).then(|| part.parse().ok())?
    };
    let (hours, minutes, seconds) = match parts.as_slice() {
        [single]
            if single.len() <= 2
                && !single.is_empty()
                && single.bytes().all(|b| b.is_ascii_digit()) =>
        {
            (single.parse().ok()?, 0, 0)
        }
        [single] if single.len() == 4 => (number(single.get(..2)?)?, number(single.get(2..)?)?, 0),
        [single] if single.len() == 6 => (
            number(single.get(..2)?)?,
            number(single.get(2..4)?)?,
            number(single.get(4..)?)?,
        ),
        [hours, minutes] => (number(hours)?, number(minutes)?, 0),
        [hours, minutes, seconds] => (number(hours)?, number(minutes)?, number(seconds)?),
        _ => return None,
    };
    (hours <= 18 && minutes < 60 && seconds < 60 && (hours < 18 || minutes == 0 && seconds == 0))
        .then_some(sign * (hours * 3600 + minutes * 60 + seconds))
}

pub(crate) fn parse_timestamp(text: &str) -> Option<Stamp> {
    let (segments, zone, just_time, _) = segments_of(trimmed(text))?;
    let [year, month, day, hour, minute, second, micros, _, _] = segments;
    if !(0..24).contains(&hour) || !(0..60).contains(&minute) || !(0..60).contains(&second) {
        return None;
    }
    let (zone, region) = match zone {
        Some(name) => match zone_offset(&name) {
            (Some(offset), _) => (Some(Ok(offset)), false),
            (None, true) if looks_like_region(name.trim()) => (None, true),
            (None, _) => (Some(Err(())), false),
        },
        None => (None, false),
    };
    let days = if just_time {
        0
    } else {
        if !valid_date(year, month, day) {
            return None;
        }
        days_from_civil(year, month, day)
    };
    let local = days
        .checked_mul(MICROS_PER_DAY)?
        .checked_add(((hour * 60 + minute) * 60 + second) * 1_000_000 + micros)?;
    Some(Stamp {
        micros: local,
        just_time,
        zone,
        region,
    })
}

fn looks_like_region(name: &str) -> bool {
    !name.is_empty()
        && name.bytes().all(|b| {
            b.is_ascii_alphanumeric() || matches!(b, b'/' | b'_' | b'-' | b'+' | b'.' | b'~')
        })
        && name.bytes().next().is_some_and(|b| b.is_ascii_alphabetic())
}

pub(crate) fn parse_time(text: &str) -> Option<i64> {
    let trimmed_right = text.trim_end_matches(|c: char| c <= ' ');
    let characters: Vec<char> = trimmed_right.chars().collect();
    let (mut am, mut pm) = (false, false);
    if characters.len() > 2
        && let (Some(last), Some(before)) =
            (characters.last(), characters.get(characters.len() - 2))
        && (*last == 'M' || *last == 'm')
    {
        am = *before == 'A' || *before == 'a';
        pm = *before == 'P' || *before == 'p';
    }
    let suffix = am || pm;
    let body: String = if suffix {
        characters.get(..characters.len() - 2)?.iter().collect()
    } else {
        trimmed_right.to_string()
    };
    let (segments, zone, just_time, _) = segments_of(trimmed(&body))?;
    if !just_time || zone.is_some() {
        return None;
    }
    let [_, _, _, mut hour, minute, second, micros, _, _] = segments;
    if suffix {
        if !(1..=12).contains(&hour) {
            return None;
        }
        if am && hour == 12 {
            hour = 0;
        } else if pm && hour != 12 {
            hour += 12;
        }
    } else if !(0..=23).contains(&hour) {
        return None;
    }
    if !(0..60).contains(&minute) || !(0..60).contains(&second) {
        return None;
    }
    Some((((hour * 60 + minute) * 60 + second) * 1_000_000 + micros) * 1000)
}
