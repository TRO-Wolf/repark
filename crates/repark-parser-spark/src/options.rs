use repark_conf::Snapshot;
use repark_conf::TimestampType;
use repark_conf::keys::{
    ANSI_DOUBLE_QUOTED_IDENTIFIERS, ANSI_ENABLED, ANSI_ENFORCE_RESERVED_KEYWORDS, CASE_SENSITIVE,
    ESCAPED_STRING_LITERALS, LEGACY_CONSECUTIVE_STRING_LITERALS, SESSION_TIME_ZONE, TIMESTAMP_TYPE,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Default)]
pub enum StringLiterals {
    #[default]
    Unescaped,
    AsWritten,
    LegacyConsecutive,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Default)]
pub struct LexOptions {
    pub reserved_keywords: bool,
    pub double_quoted_identifiers: bool,
    pub string_literals: StringLiterals,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "one flag per Spark setting the grammar reads"
)]
pub struct ParseOptions {
    pub words: LexOptions,
    pub timestamp_ntz: bool,
    pub zone_offset_seconds: Option<i32>,
    pub exponent_as_decimal: bool,
    pub bang_as_not: bool,
    pub between_as_comparisons: bool,
    pub calendar_intervals: bool,
    pub legacy_day_time: bool,
    pub quoted_regex_columns: bool,
    pub identifier_clause_only: bool,
    pub parameter_markers: bool,
    pub named_arguments: bool,
    pub preserve_char_varchar: bool,
    pub char_varchar_as_string: bool,
    pub trim_collations: bool,
    pub legacy_set_operations: bool,
    pub ansi_relation_precedence: bool,
    pub having_as_where: bool,
    pub pipe_syntax: bool,
    pub group_by_ordinal: bool,
    pub case_sensitive: bool,
}

impl Default for ParseOptions {
    fn default() -> Self {
        ParseOptions {
            words: LexOptions::default(),
            timestamp_ntz: false,
            zone_offset_seconds: Some(0),
            exponent_as_decimal: false,
            bang_as_not: false,
            between_as_comparisons: false,
            calendar_intervals: false,
            legacy_day_time: false,
            quoted_regex_columns: false,
            identifier_clause_only: false,
            parameter_markers: true,
            named_arguments: true,
            preserve_char_varchar: false,
            char_varchar_as_string: false,
            trim_collations: true,
            legacy_set_operations: false,
            ansi_relation_precedence: false,
            having_as_where: false,
            pipe_syntax: true,
            group_by_ordinal: true,
            case_sensitive: false,
        }
    }
}

impl LexOptions {
    #[must_use]
    pub fn from_snapshot(snapshot: &Snapshot) -> LexOptions {
        let ansi = snapshot.get(&ANSI_ENABLED);
        LexOptions {
            reserved_keywords: ansi && snapshot.get(&ANSI_ENFORCE_RESERVED_KEYWORDS),
            double_quoted_identifiers: ansi && snapshot.get(&ANSI_DOUBLE_QUOTED_IDENTIFIERS),
            string_literals: if snapshot.get(&ESCAPED_STRING_LITERALS) {
                StringLiterals::AsWritten
            } else if snapshot.get(&LEGACY_CONSECUTIVE_STRING_LITERALS) {
                StringLiterals::LegacyConsecutive
            } else {
                StringLiterals::Unescaped
            },
        }
    }
}

impl ParseOptions {
    #[must_use]
    pub fn from_snapshot(snapshot: &Snapshot) -> ParseOptions {
        ParseOptions {
            words: LexOptions::from_snapshot(snapshot),
            timestamp_ntz: snapshot.get(&TIMESTAMP_TYPE) == TimestampType::TimestampNtz,
            zone_offset_seconds: fixed_offset(&snapshot.get(&SESSION_TIME_ZONE)),
            case_sensitive: snapshot.get(&CASE_SENSITIVE),
            ..ParseOptions::default()
        }
    }
}

fn fixed_offset(zone: &str) -> Option<i32> {
    let upper = zone.trim().to_ascii_uppercase();
    let rest = ["UTC", "GMT", "UT", "Z"]
        .iter()
        .find_map(|prefix| upper.strip_prefix(prefix))
        .unwrap_or(upper.as_str());
    if rest.is_empty() {
        return Some(0);
    }
    let (sign, digits) = match rest.as_bytes().first() {
        Some(b'+') => (1, rest.get(1..)?),
        Some(b'-') => (-1, rest.get(1..)?),
        Some(_) | None => return None,
    };
    let fields: Vec<&str> = digits.split(':').collect();
    let number = |text: &str| -> Option<i32> {
        (!text.is_empty() && text.len() <= 2 && text.bytes().all(|b| b.is_ascii_digit()))
            .then(|| text.parse().ok())
            .flatten()
    };
    let (hours, minutes, seconds) = match fields.as_slice() {
        [hours] if hours.len() == 4 => (number(hours.get(..2)?)?, number(hours.get(2..)?)?, 0),
        [hours] => (number(hours)?, 0, 0),
        [hours, minutes] => (number(hours)?, number(minutes)?, 0),
        [hours, minutes, seconds] => (number(hours)?, number(minutes)?, number(seconds)?),
        _ => return None,
    };
    (hours <= 18 && minutes < 60 && seconds < 60)
        .then_some(sign * (hours * 3600 + minutes * 60 + seconds))
}

#[cfg(test)]
mod tests;
