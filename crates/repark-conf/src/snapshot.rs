use std::collections::BTreeMap;
use std::sync::Arc;

use repark_error::Error;
use repark_error::text::{escape, unescape};

use crate::declaration::{Prefix, Setting};
use crate::keys::declaration;

pub(crate) const SNAPSHOT_TEXT_HEADER: &str = "repark-conf 1";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Snapshot {
    values: Arc<BTreeMap<String, String>>,
}

impl Snapshot {
    pub(crate) fn from_values(values: Arc<BTreeMap<String, String>>) -> Snapshot {
        Snapshot { values }
    }

    #[must_use]
    pub fn get<S: Setting>(&self, setting: &S) -> S::Value {
        setting.read(self.values.get(setting.key()).map(String::as_str))
    }

    #[must_use]
    pub fn prefixed(&self, prefix: &Prefix) -> Vec<(&str, &str)> {
        self.values
            .iter()
            .filter_map(|(key, value)| {
                key.strip_prefix(prefix.prefix)
                    .map(|rest| (rest, value.as_str()))
            })
            .collect()
    }

    #[must_use]
    pub fn to_text(&self) -> String {
        let mut lines = vec![SNAPSHOT_TEXT_HEADER.to_string()];
        for (key, value) in self.values.iter() {
            lines.push(format!("{}\t{}", escape(key), escape(value)));
        }
        lines.push(String::new());
        lines.join("\n")
    }

    pub fn from_text(text: &str) -> Result<Snapshot, Error> {
        let mut lines = text.lines();
        if lines.next() != Some(SNAPSHOT_TEXT_HEADER) {
            return Err(Error::internal(
                "settings text does not start with its header",
            ));
        }
        let mut values = BTreeMap::new();
        for line in lines {
            let (key, value) = match line.split('\t').collect::<Vec<_>>().as_slice() {
                [key, value] => (unescape(key), unescape(value)),
                _ => return Err(Error::internal(format!("malformed settings line: {line}"))),
            };
            let (Some(key), Some(value)) = (key, value) else {
                return Err(Error::internal("settings text has a malformed escape"));
            };
            if let Some(declared) = declaration(&key) {
                declared.check(&value)?;
            }
            if values.insert(key.clone(), value).is_some() {
                return Err(Error::internal(format!(
                    "settings text repeats the key {key}"
                )));
            }
        }
        Ok(Snapshot {
            values: Arc::new(values),
        })
    }
}

#[cfg(test)]
mod tests;
