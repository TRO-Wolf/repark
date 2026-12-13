use repark_error::{Condition, Error};

use crate::zone;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Spark {
    Session,
    Static,
    Undeclared,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Difference {
    pub spark_default: &'static str,
    pub reason: &'static str,
    pub release: &'static str,
}

pub trait Declared: Sync {
    fn key(&self) -> &'static str;
    fn spark(&self) -> Spark;
    fn default_text(&self) -> Option<String>;
    fn check(&self, value: &str) -> Result<(), Error>;
    fn difference(&self) -> Option<&Difference>;
}

pub trait Setting: Declared {
    type Value;
    fn read(&self, text: Option<&str>) -> Self::Value;
}

pub trait Options: Copy + PartialEq + Sync + 'static {
    const ALL: &'static [Self];
    fn name(self) -> &'static str;
}

pub struct Flag {
    pub key: &'static str,
    pub default: bool,
    pub difference: Option<Difference>,
}

pub struct Minimum {
    pub value: i32,
    pub requirement: &'static str,
}

pub struct Int {
    pub key: &'static str,
    pub default: i32,
    pub minimum: Option<Minimum>,
    pub difference: Option<Difference>,
}

pub struct Choice<E: Options> {
    pub key: &'static str,
    pub default: E,
    pub difference: Option<Difference>,
}

pub struct Zone {
    pub key: &'static str,
    pub default: &'static str,
    pub difference: Option<Difference>,
}

pub struct Text {
    pub key: &'static str,
    pub default: Option<&'static str>,
    pub spark: Spark,
    pub difference: Option<Difference>,
}

pub struct Prefix {
    pub prefix: &'static str,
}

impl Declared for Flag {
    fn key(&self) -> &'static str {
        self.key
    }
    fn spark(&self) -> Spark {
        Spark::Session
    }
    fn default_text(&self) -> Option<String> {
        Some(self.default.to_string())
    }
    fn check(&self, value: &str) -> Result<(), Error> {
        parse_bool(value)
            .map(|_| ())
            .ok_or_else(|| type_mismatch(self.key, value, "boolean"))
    }
    fn difference(&self) -> Option<&Difference> {
        self.difference.as_ref()
    }
}

impl Setting for Flag {
    type Value = bool;
    fn read(&self, text: Option<&str>) -> bool {
        text.and_then(parse_bool).unwrap_or(self.default)
    }
}

impl Declared for Int {
    fn key(&self) -> &'static str {
        self.key
    }
    fn spark(&self) -> Spark {
        Spark::Session
    }
    fn default_text(&self) -> Option<String> {
        Some(self.default.to_string())
    }
    fn check(&self, value: &str) -> Result<(), Error> {
        let number = parse_int(value).ok_or_else(|| type_mismatch(self.key, value, "int"))?;
        match &self.minimum {
            Some(minimum) if number < minimum.value => Err(conf_error(
                Condition::InvalidConfValueRequirement,
                [
                    ("confName", self.key.to_string()),
                    ("confValue", number.to_string()),
                    ("confRequirement", minimum.requirement.to_string()),
                ],
            )),
            Some(_) | None => Ok(()),
        }
    }
    fn difference(&self) -> Option<&Difference> {
        self.difference.as_ref()
    }
}

impl Setting for Int {
    type Value = i32;
    fn read(&self, text: Option<&str>) -> i32 {
        text.and_then(parse_int).unwrap_or(self.default)
    }
}

impl<E: Options> Declared for Choice<E> {
    fn key(&self) -> &'static str {
        self.key
    }
    fn spark(&self) -> Spark {
        Spark::Session
    }
    fn default_text(&self) -> Option<String> {
        Some(self.default.name().to_string())
    }
    fn check(&self, value: &str) -> Result<(), Error> {
        let options: Vec<&str> = E::ALL.iter().map(|option| option.name()).collect();
        parse_choice::<E>(value).map(|_| ()).ok_or_else(|| {
            conf_error(
                Condition::InvalidConfValueOutOfRangeOfOptions,
                [
                    ("confName", self.key.to_string()),
                    ("confValue", value.to_string()),
                    ("confOptions", options.join(", ")),
                ],
            )
        })
    }
    fn difference(&self) -> Option<&Difference> {
        self.difference.as_ref()
    }
}

impl<E: Options> Setting for Choice<E> {
    type Value = E;
    fn read(&self, text: Option<&str>) -> E {
        text.and_then(parse_choice::<E>).unwrap_or(self.default)
    }
}

impl Declared for Zone {
    fn key(&self) -> &'static str {
        self.key
    }
    fn spark(&self) -> Spark {
        Spark::Session
    }
    fn default_text(&self) -> Option<String> {
        Some(self.default.to_string())
    }
    fn check(&self, value: &str) -> Result<(), Error> {
        if zone::is_valid(value) {
            return Ok(());
        }
        Err(conf_error(
            Condition::InvalidConfValueTimeZone,
            [
                ("confName", self.key.to_string()),
                ("confValue", value.to_string()),
            ],
        ))
    }
    fn difference(&self) -> Option<&Difference> {
        self.difference.as_ref()
    }
}

impl Setting for Zone {
    type Value = String;
    fn read(&self, text: Option<&str>) -> String {
        text.unwrap_or(self.default).to_string()
    }
}

impl Declared for Text {
    fn key(&self) -> &'static str {
        self.key
    }
    fn spark(&self) -> Spark {
        self.spark
    }
    fn default_text(&self) -> Option<String> {
        self.default.map(str::to_string)
    }
    fn check(&self, _value: &str) -> Result<(), Error> {
        Ok(())
    }
    fn difference(&self) -> Option<&Difference> {
        self.difference.as_ref()
    }
}

impl Setting for Text {
    type Value = Option<String>;
    fn read(&self, text: Option<&str>) -> Option<String> {
        text.or(self.default).map(str::to_string)
    }
}

pub(crate) fn conf_error<const N: usize>(
    condition: Condition,
    parameters: [(&str, String); N],
) -> Error {
    Error::new(condition, parameters).unwrap_or_else(Error::from)
}

fn type_mismatch(key: &str, value: &str, kind: &str) -> Error {
    conf_error(
        Condition::InvalidConfValueTypeMismatch,
        [
            ("confName", key.to_string()),
            ("confValue", value.to_string()),
            ("confType", kind.to_string()),
        ],
    )
}

fn java_trim(value: &str) -> &str {
    value.trim_matches(|character: char| character <= ' ')
}

fn parse_bool(value: &str) -> Option<bool> {
    let trimmed = java_trim(value);
    if trimmed.eq_ignore_ascii_case("true") {
        Some(true)
    } else if trimmed.eq_ignore_ascii_case("false") {
        Some(false)
    } else {
        None
    }
}

fn parse_int(value: &str) -> Option<i32> {
    java_trim(value).parse().ok()
}

fn parse_choice<E: Options>(value: &str) -> Option<E> {
    let upper = java_trim(value).to_uppercase();
    E::ALL.iter().copied().find(|option| option.name() == upper)
}

#[cfg(test)]
mod tests;
