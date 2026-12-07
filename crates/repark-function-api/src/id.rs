use std::fmt;

use repark_error::Error;

use crate::failure::invalid;

pub const MAX_NAME: usize = 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Origin {
    Builtin,
    Session(u64),
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct FunctionId {
    origin: Origin,
    name: String,
}

impl FunctionId {
    pub fn new(origin: Origin, name: &str) -> Result<Self, Error> {
        if name.is_empty() || name.chars().count() > MAX_NAME {
            return Err(invalid("a function name has 1 to 1024 characters"));
        }
        if name.chars().any(char::is_control) {
            return Err(invalid("a function name has no control character"));
        }
        if name.chars().any(char::is_uppercase) {
            return Err(invalid("a function name is stored in lower case"));
        }
        Ok(Self {
            origin,
            name: name.to_string(),
        })
    }

    pub fn builtin(name: &str) -> Result<Self, Error> {
        Self::new(Origin::Builtin, name)
    }

    #[must_use]
    pub fn origin(&self) -> Origin {
        self.origin
    }

    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }
}

fn quote_name(name: &str) -> String {
    let plain = !name.is_empty()
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_');
    if plain {
        name.to_string()
    } else {
        format!("`{}`", name.replace('`', "``"))
    }
}

impl fmt::Display for FunctionId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.origin {
            Origin::Builtin => write!(formatter, "builtin.{}", quote_name(&self.name)),
            Origin::Session(generation) => {
                write!(formatter, "session#{generation}.{}", quote_name(&self.name))
            }
        }
    }
}

#[cfg(test)]
mod tests;
