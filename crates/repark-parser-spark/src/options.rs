use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use repark_conf::Snapshot;
use repark_conf::TimestampType;
use repark_conf::keys::{
    ANSI_DOUBLE_QUOTED_IDENTIFIERS, ANSI_ENABLED, ANSI_ENFORCE_RESERVED_KEYWORDS, CASE_SENSITIVE,
    ESCAPED_STRING_LITERALS, LEGACY_CONSECUTIVE_STRING_LITERALS, SESSION_TIME_ZONE, TIMESTAMP_TYPE,
};
use repark_types::{ZoneName, ZoneRules};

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

#[derive(Clone)]
pub struct SuppliedRules(Arc<dyn ZoneRules>);

impl SuppliedRules {
    #[must_use]
    pub fn new(rules: Arc<dyn ZoneRules>) -> SuppliedRules {
        SuppliedRules(rules)
    }

    #[must_use]
    pub fn rules(&self) -> &dyn ZoneRules {
        self.0.as_ref()
    }
}

impl PartialEq for SuppliedRules {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for SuppliedRules {}

impl Hash for SuppliedRules {
    fn hash<H: Hasher>(&self, state: &mut H) {
        std::ptr::hash(Arc::as_ptr(&self.0).cast::<()>(), state);
    }
}

impl fmt::Debug for SuppliedRules {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_tuple("SuppliedRules")
            .field(&self.0)
            .finish()
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "one flag per Spark setting the grammar reads"
)]
pub struct ParseOptions {
    pub words: LexOptions,
    pub timestamp_ntz: bool,
    pub session_zone: ZoneName,
    pub statement_start: Option<i64>,
    pub zone_rules: Option<SuppliedRules>,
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
    pub default_columns: bool,
    pub object_level_collations: bool,
    pub block_temporary_table_provider: bool,
}

impl Default for ParseOptions {
    fn default() -> Self {
        ParseOptions {
            words: LexOptions::default(),
            timestamp_ntz: false,
            session_zone: ZoneName::Offset(0),
            statement_start: None,
            zone_rules: None,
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
            default_columns: true,
            object_level_collations: true,
            block_temporary_table_provider: false,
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
            session_zone: session_zone(&snapshot.get(&SESSION_TIME_ZONE)),
            case_sensitive: snapshot.get(&CASE_SENSITIVE),
            ..ParseOptions::default()
        }
    }
}

fn session_zone(zone: &str) -> ZoneName {
    ZoneName::read(zone).unwrap_or_else(|| ZoneName::Region(zone.to_string()))
}

#[cfg(test)]
mod tests;
