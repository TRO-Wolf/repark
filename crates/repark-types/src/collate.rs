use repark_error::{Condition, Error};

use crate::failure::refuse;

const UTF8_BINARY: usize = 0;
const UTF8_LCASE: usize = 1;

const BASES: [&str; 145] = [
    "UTF8_BINARY",
    "UTF8_LCASE",
    "UNICODE",
    "af",
    "am",
    "ar",
    "ar_SAU",
    "as",
    "az",
    "be",
    "bg",
    "bn",
    "bo",
    "br",
    "bs",
    "bs_Cyrl",
    "ca",
    "ceb",
    "chr",
    "cs",
    "cy",
    "da",
    "de",
    "de_AUT",
    "dsb",
    "dz",
    "ee",
    "el",
    "en",
    "en_USA",
    "eo",
    "es",
    "et",
    "fa",
    "fa_AFG",
    "ff",
    "ff_Adlm",
    "fi",
    "fil",
    "fo",
    "fr",
    "fr_CAN",
    "fy",
    "ga",
    "gl",
    "gu",
    "ha",
    "haw",
    "he",
    "he_ISR",
    "hi",
    "hr",
    "hsb",
    "hu",
    "hy",
    "id",
    "id_IDN",
    "ig",
    "is",
    "it",
    "ja",
    "ka",
    "kk",
    "kl",
    "km",
    "kn",
    "ko",
    "kok",
    "ku",
    "ky",
    "lb",
    "lij",
    "lkt",
    "ln",
    "lo",
    "lt",
    "lv",
    "mk",
    "ml",
    "mn",
    "mr",
    "ms",
    "mt",
    "my",
    "nb",
    "nb_NOR",
    "ne",
    "nl",
    "nn",
    "no",
    "nso",
    "om",
    "or",
    "pa",
    "pa_Guru",
    "pa_Guru_IND",
    "pl",
    "ps",
    "pt",
    "ro",
    "ru",
    "sa",
    "se",
    "si",
    "sk",
    "sl",
    "smn",
    "sq",
    "sr",
    "sr_Cyrl",
    "sr_Cyrl_BIH",
    "sr_Cyrl_MNE",
    "sr_Cyrl_SRB",
    "sr_Latn",
    "sr_Latn_BIH",
    "sr_Latn_SRB",
    "st",
    "sv",
    "sw",
    "ta",
    "te",
    "th",
    "tk",
    "tn",
    "to",
    "tr",
    "ug",
    "uk",
    "ur",
    "uz",
    "vi",
    "wae",
    "wo",
    "xh",
    "yi",
    "yo",
    "zh",
    "zh_Hans",
    "zh_Hans_CHN",
    "zh_Hans_SGP",
    "zh_Hant",
    "zh_Hant_HKG",
    "zh_Hant_MAC",
    "zh_Hant_TWN",
    "zu",
];

fn invalid_name(name: &str) -> Error {
    refuse(
        Condition::CollationInvalidName,
        &[
            ("collationName", name.to_string()),
            ("proposals", String::new()),
        ],
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Collation {
    base: usize,
    case_insensitive: bool,
    accent_insensitive: bool,
    rtrim: bool,
}

#[derive(Default)]
struct Specifiers {
    case: Option<bool>,
    accent: Option<bool>,
    rtrim: bool,
}

impl Specifiers {
    fn take(&mut self, token: &str) -> bool {
        let upper = token.to_ascii_uppercase();
        let (slot, value) = match upper.as_str() {
            "CS" => (&mut self.case, false),
            "CI" => (&mut self.case, true),
            "AS" => (&mut self.accent, false),
            "AI" => (&mut self.accent, true),
            "RTRIM" => {
                let fresh = !self.rtrim;
                self.rtrim = true;
                return fresh;
            }
            _ => return false,
        };
        if slot.is_some() {
            return false;
        }
        *slot = Some(value);
        true
    }
}

impl Collation {
    #[must_use]
    pub fn utf8_binary() -> Self {
        Self {
            base: UTF8_BINARY,
            case_insensitive: false,
            accent_insensitive: false,
            rtrim: false,
        }
    }

    pub fn from_name(name: &str) -> Result<Self, Error> {
        let invalid = || invalid_name(name);
        let tokens: Vec<&str> = name.split('_').collect();
        for cut in (1..=tokens.len()).rev() {
            let head = tokens[..cut].join("_");
            let Some(base) = BASES.iter().position(|b| b.eq_ignore_ascii_case(&head)) else {
                continue;
            };
            let mut specifiers = Specifiers::default();
            if !tokens[cut..].iter().all(|t| specifiers.take(t)) {
                return Err(invalid());
            }
            let utf8 = base == UTF8_BINARY || base == UTF8_LCASE;
            if utf8 && (specifiers.case.is_some() || specifiers.accent.is_some()) {
                return Err(invalid());
            }
            return Ok(Self {
                base,
                case_insensitive: specifiers.case.unwrap_or(false),
                accent_insensitive: specifiers.accent.unwrap_or(false),
                rtrim: specifiers.rtrim,
            });
        }
        Err(invalid())
    }

    pub fn from_qualified(parts: &[String]) -> Result<Self, Error> {
        match parts {
            [name] => Self::from_name(name),
            [catalog, schema, name]
                if catalog.eq_ignore_ascii_case("system")
                    && schema.eq_ignore_ascii_case("builtin") =>
            {
                Self::from_name(name)
            }
            _ => Err(invalid_name(
                parts.last().map(String::as_str).unwrap_or_default(),
            )),
        }
    }

    #[must_use]
    pub fn is_utf8_binary(self) -> bool {
        self == Self::utf8_binary()
    }

    #[must_use]
    pub fn equals(self, a: &str, b: &str) -> Option<bool> {
        let (a, b) = if self.rtrim {
            (a.trim_end_matches(' '), b.trim_end_matches(' '))
        } else {
            (a, b)
        };
        if a == b {
            return Some(true);
        }
        match self.base {
            UTF8_BINARY => Some(false),
            UTF8_LCASE => Some(crate::fold::lowercase_key(a) == crate::fold::lowercase_key(b)),
            _ => None,
        }
    }

    #[must_use]
    pub fn name(self) -> String {
        let mut out = BASES
            .get(self.base)
            .copied()
            .unwrap_or_default()
            .to_string();
        if self.case_insensitive {
            out.push_str("_CI");
        }
        if self.accent_insensitive {
            out.push_str("_AI");
        }
        if self.rtrim {
            out.push_str("_RTRIM");
        }
        out
    }
}

#[cfg(test)]
mod tests;
