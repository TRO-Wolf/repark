use std::any::Any;

use datafusion::common::config::{ConfigEntry, ConfigExtension, ConfigOptions, ExtensionOptions};
use datafusion::error::DataFusionError;

pub(crate) const GROUP_BY_ORDINAL_KEY: &str = "spark.sql.groupByOrdinal";

#[derive(Clone, Copy, Debug)]
struct GroupingOptions {
    ordinal: bool,
    aliases: bool,
}

impl ConfigExtension for GroupingOptions {
    const PREFIX: &'static str = "repark.group_by_ordinal";
}

impl ExtensionOptions for GroupingOptions {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }

    fn cloned(&self) -> Box<dyn ExtensionOptions> {
        Box::new(*self)
    }

    fn set(&mut self, key: &str, _value: &str) -> datafusion::common::Result<()> {
        Err(DataFusionError::Configuration(format!(
            "`{}.{key}` is not a settable option; use `{GROUP_BY_ORDINAL_KEY}`",
            Self::PREFIX
        )))
    }

    fn entries(&self) -> Vec<ConfigEntry> {
        Vec::new()
    }
}

pub(crate) fn group_by_ordinal(options: &ConfigOptions) -> bool {
    options
        .extensions
        .get::<GroupingOptions>()
        .is_none_or(|held| held.ordinal)
}

pub(crate) fn set_group_by_ordinal(options: &mut ConfigOptions, enabled: bool) {
    let aliases = group_by_aliases(options);
    options.extensions.insert(GroupingOptions {
        ordinal: enabled,
        aliases,
    });
}

pub(crate) fn group_by_aliases(options: &ConfigOptions) -> bool {
    options
        .extensions
        .get::<GroupingOptions>()
        .is_none_or(|held| held.aliases)
}

pub(crate) fn set_group_by_aliases(options: &mut ConfigOptions, enabled: bool) {
    let ordinal = group_by_ordinal(options);
    options.extensions.insert(GroupingOptions {
        ordinal,
        aliases: enabled,
    });
}

pub(crate) fn parse_group_by_ordinal(raw: &str) -> Option<bool> {
    let trimmed = raw.trim();
    if trimmed.eq_ignore_ascii_case("true") {
        Some(true)
    } else if trimmed.eq_ignore_ascii_case("false") {
        Some(false)
    } else {
        None
    }
}
