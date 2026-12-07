use std::collections::BTreeMap;
use std::sync::Arc;

use repark_error::{Condition, Error};

use crate::declaration::{Declared, Spark, conf_error};
use crate::keys::{DECLARED, declaration};
use crate::snapshot::Snapshot;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Settings {
    values: BTreeMap<String, String>,
}

impl Settings {
    #[must_use]
    pub fn new() -> Settings {
        Settings::default()
    }

    pub fn from_builder<'a>(
        pairs: impl IntoIterator<Item = (&'a str, &'a str)>,
    ) -> Result<Settings, Error> {
        let mut settings = Settings::new();
        for (key, value) in pairs {
            if let Some(declared) = declaration(key) {
                declared.check(value)?;
            }
            settings.values.insert(key.to_string(), value.to_string());
        }
        Ok(settings)
    }

    pub fn set(&mut self, key: &str, value: &str) -> Result<(), Error> {
        if let Some(declared) = declaration(key) {
            if declared.spark() == Spark::Static {
                return Err(conf_error(
                    Condition::CannotModifyStaticConfig,
                    [("key", format!("\"{key}\""))],
                ));
            }
            declared.check(value)?;
        }
        self.values.insert(key.to_string(), value.to_string());
        Ok(())
    }

    pub fn unset(&mut self, key: &str) {
        self.values.remove(key);
    }

    pub fn get(&self, key: &str) -> Result<String, Error> {
        if let Some(value) = self.values.get(key) {
            return Ok(value.clone());
        }
        declaration(key)
            .and_then(Declared::default_text)
            .ok_or_else(|| {
                conf_error(
                    Condition::SqlConfNotFound,
                    [("sqlConf", format!("\"{key}\""))],
                )
            })
    }

    #[must_use]
    pub fn snapshot(&self) -> Snapshot {
        let mut values = self.values.clone();
        for declared in DECLARED {
            if let Some(default) = declared.default_text() {
                values.entry(declared.key().to_string()).or_insert(default);
            }
        }
        Snapshot::from_values(Arc::new(values))
    }
}

#[cfg(test)]
mod tests;
