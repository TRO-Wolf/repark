use std::fmt::Write as _;

use crate::collate::Collation;
use crate::logical::{DayTimeField, DayTimeRange, YearMonthField, YearMonthRange};
use crate::zone::Zone;

const SECONDS_PER_DAY: i64 = 86_400;
const NANOS_PER_SECOND: i64 = 1_000_000_000;
const MICROS_PER_SECOND: i64 = 1_000_000;

fn civil_from_days(days: i64) -> (i64, i64, i64) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    (year, month, day)
}

pub(crate) fn days_from_civil(year: i128, month: i128, day: i128) -> i128 {
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = y.rem_euclid(400);
    let mp = if month > 2 { month - 3 } else { month + 9 };
    let doy = (153 * mp + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

fn year_text(year: i64) -> String {
    if year > 9999 {
        format!("+{year}")
    } else if year < 0 {
        format!("-{:04}", year.unsigned_abs())
    } else {
        format!("{year:04}")
    }
}

pub(crate) fn date_text(days: i64) -> String {
    let (year, month, day) = civil_from_days(days);
    format!("{}-{month:02}-{day:02}", year_text(year))
}

fn fraction(value: i64, digits: usize) -> String {
    if value == 0 {
        return String::new();
    }
    let padded = format!("{value:0digits$}");
    format!(".{}", padded.trim_end_matches('0'))
}

pub(crate) fn timestamp_text(micros: i64) -> String {
    timestamp_in(micros, Zone::UTC)
}

pub(crate) fn timestamp_in(micros: i64, zone: Zone<'_>) -> String {
    let (local_second, micro) = zone.local(micros);
    let seconds = local_second.rem_euclid(SECONDS_PER_DAY);
    format!(
        "{} {:02}:{:02}:{:02}{}",
        date_text(local_second.div_euclid(SECONDS_PER_DAY)),
        seconds / 3600,
        seconds / 60 % 60,
        seconds % 60,
        fraction(i64::from(micro), 6)
    )
}

pub(crate) fn time_text(nanos: i64) -> String {
    let seconds = nanos / NANOS_PER_SECOND;
    format!(
        "{:02}:{:02}:{:02}{}",
        seconds / 3600,
        seconds / 60 % 60,
        seconds % 60,
        fraction(nanos % NANOS_PER_SECOND, 9)
    )
}

pub(crate) fn decimal_text(unscaled: i128, scale: u8) -> String {
    let digits = unscaled.unsigned_abs().to_string();
    let sign = if unscaled < 0 { "-" } else { "" };
    let scale_i = i64::from(scale);
    let count = i64::try_from(digits.len()).unwrap_or(i64::MAX);
    let adjusted = count - 1 - scale_i;
    if scale == 0 {
        return format!("{sign}{digits}");
    }
    if adjusted >= -6 {
        let point = usize::try_from(count - scale_i).ok();
        return match point {
            Some(p) if p > 0 => format!("{sign}{}.{}", &digits[..p], &digits[p..]),
            Some(_) | None => {
                let zeros = usize::try_from(scale_i - count).unwrap_or(0);
                format!("{sign}0.{}{digits}", "0".repeat(zeros))
            }
        };
    }
    let (head, tail) = digits.split_at(1);
    let mantissa = if tail.is_empty() {
        head.to_string()
    } else {
        format!("{head}.{tail}")
    };
    format!("{sign}{mantissa}E{adjusted}")
}

pub(crate) fn year_month_text(months: i32, range: YearMonthRange) -> String {
    let sign = if months < 0 { "-" } else { "" };
    let abs = i64::from(months).abs();
    let year = format!("{sign}{}", abs / 12);
    match (range.start(), range.end()) {
        (YearMonthField::Year, YearMonthField::Year) => format!("INTERVAL '{year}' YEAR"),
        (YearMonthField::Month, YearMonthField::Month) => format!("INTERVAL '{months}' MONTH"),
        (
            YearMonthField::Year | YearMonthField::Month,
            YearMonthField::Year | YearMonthField::Month,
        ) => {
            format!("INTERVAL '{year}-{}' YEAR TO MONTH", abs % 12)
        }
    }
}

fn seconds_text(micros: i128) -> String {
    let lead = if micros < 10 * i128::from(MICROS_PER_SECOND) {
        "0"
    } else {
        ""
    };
    let whole = micros / i128::from(MICROS_PER_SECOND);
    let frac = micros % i128::from(MICROS_PER_SECOND);
    let tail = fraction(i64::try_from(frac).unwrap_or(0), 6);
    format!("{lead}{whole}{tail}")
}

pub(crate) fn day_time_text(micros: i64, range: DayTimeRange) -> String {
    let (start, end) = (range.start(), range.end());
    let name = |f: DayTimeField| f.word().to_ascii_uppercase();
    let suffix = if start == end {
        name(start)
    } else {
        format!("{} TO {}", name(start), name(end))
    };
    let sign = if micros < 0 { "-" } else { "" };
    let mut rest = i128::from(micros).abs();
    let unit = |f: DayTimeField| i128::from(f.micros());
    let mut body = String::from(sign);
    match start {
        DayTimeField::Day => body.push_str(&(rest / unit(DayTimeField::Day)).to_string()),
        DayTimeField::Hour | DayTimeField::Minute => {
            let _ = write!(body, "{:02}", rest / unit(start));
        }
        DayTimeField::Second => body.push_str(&seconds_text(rest)),
    }
    rest %= unit(start).max(1);
    if start == DayTimeField::Second {
        rest = 0;
    }
    for (field, sep) in [(DayTimeField::Hour, " "), (DayTimeField::Minute, ":")] {
        if start < field && field <= end {
            let _ = write!(body, "{sep}{:02}", rest / unit(field));
            rest %= unit(field);
        }
    }
    if start < DayTimeField::Second && DayTimeField::Second <= end {
        body.push(':');
        body.push_str(&seconds_text(rest));
    }
    format!("INTERVAL '{body}' {suffix}")
}

pub(crate) fn string_literal(text: &str) -> String {
    format!("'{}'", text.replace('\\', "\\\\").replace('\'', "\\'"))
}

pub(crate) fn collated_literal(text: &str, collation: Collation) -> String {
    if collation.is_utf8_binary() {
        string_literal(text)
    } else {
        format!("{} collate {}", string_literal(text), collation.name())
    }
}

pub(crate) fn binary_literal(bytes: &[u8]) -> String {
    let mut out = String::from("X'");
    for b in bytes {
        let _ = write!(out, "{b:02X}");
    }
    out.push('\'');
    out
}

fn plain_seconds(micros: i64) -> String {
    let sign = if micros < 0 { "-" } else { "" };
    let abs = micros.unsigned_abs();
    let frac = abs % 1_000_000;
    let tail = if frac == 0 {
        String::new()
    } else {
        format!(".{}", format!("{frac:06}").trim_end_matches('0'))
    };
    format!("{sign}{}{tail}", abs / 1_000_000)
}

pub(crate) fn calendar_text(months: i32, days: i32, micros: i64) -> String {
    if months == 0 && days == 0 && micros == 0 {
        return "0 seconds".to_string();
    }
    let mut parts: Vec<String> = Vec::new();
    let mut unit = |value: i64, name: &str| {
        if value != 0 {
            parts.push(format!("{value} {name}"));
        }
    };
    if months != 0 {
        unit(i64::from(months / 12), "years");
        unit(i64::from(months % 12), "months");
    }
    unit(i64::from(days), "days");
    let mut rest = micros;
    if micros != 0 {
        unit(rest / 3_600_000_000, "hours");
        rest %= 3_600_000_000;
        unit(rest / 60_000_000, "minutes");
        rest %= 60_000_000;
    }
    if micros != 0 && rest != 0 {
        parts.push(format!("{} seconds", plain_seconds(rest)));
    }
    parts.join(" ")
}
