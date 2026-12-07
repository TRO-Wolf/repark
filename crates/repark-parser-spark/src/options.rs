use repark_conf::Snapshot;
use repark_conf::keys::{
    ANSI_DOUBLE_QUOTED_IDENTIFIERS, ANSI_ENABLED, ANSI_ENFORCE_RESERVED_KEYWORDS,
    ESCAPED_STRING_LITERALS, LEGACY_CONSECUTIVE_STRING_LITERALS,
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

impl LexOptions {
    #[must_use]
    pub fn from_snapshot(snapshot: &Snapshot) -> LexOptions {
        LexOptions {
            reserved_keywords: snapshot.get(&ANSI_ENABLED)
                && snapshot.get(&ANSI_ENFORCE_RESERVED_KEYWORDS),
            double_quoted_identifiers: snapshot.get(&ANSI_DOUBLE_QUOTED_IDENTIFIERS),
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

#[cfg(test)]
mod tests;
