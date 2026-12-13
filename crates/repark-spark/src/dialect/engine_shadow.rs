use std::any::Any;
use std::collections::HashMap;
use std::hash::BuildHasher;
use std::path::PathBuf;

use datafusion::common::config::{ConfigEntry, ConfigExtension, ExtensionOptions};
use datafusion::error::{DataFusionError, Result};
use datafusion::prelude::{SessionConfig, SessionContext};

pub const SHADOW_KEY: &str = "spark.repark.engine.shadow";
pub const SHADOW_DIR_KEY: &str = "spark.repark.engine.shadow.dir";
pub const SHADOW_ENV: &str = "REPARK_ENGINE_SHADOW";
pub const SHADOW_DIR_ENV: &str = "REPARK_ENGINE_SHADOW_DIR";
const MODE: &str = "mode";
const DIR: &str = "dir";

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ShadowMode {
    #[default]
    Off,
    Bind,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ShadowSetting {
    pub mode: ShadowMode,
    pub dir: Option<PathBuf>,
}

impl ConfigExtension for ShadowSetting {
    const PREFIX: &'static str = "repark_engine_shadow";
}

impl ExtensionOptions for ShadowSetting {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }

    fn cloned(&self) -> Box<dyn ExtensionOptions> {
        Box::new(self.clone())
    }

    fn set(&mut self, key: &str, value: &str) -> Result<()> {
        match key {
            MODE => self.mode = mode_or_default(value)?,
            DIR => self.dir = dir_or_default(value),
            _ => {
                return Err(DataFusionError::Configuration(format!(
                    "`{}.{key}` is not an engine shadow option (served: {MODE}, {DIR})",
                    Self::PREFIX
                )));
            }
        }
        Ok(())
    }

    fn entries(&self) -> Vec<ConfigEntry> {
        Vec::new()
    }
}

#[must_use]
pub fn option_of(key: &str) -> Option<String> {
    match key {
        SHADOW_KEY => Some(format!("{}.{MODE}", ShadowSetting::PREFIX)),
        SHADOW_DIR_KEY => Some(format!("{}.{DIR}", ShadowSetting::PREFIX)),
        _ => None,
    }
}

fn parse_mode(raw: &str, source: &str) -> Result<ShadowMode> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "off" => Ok(ShadowMode::Off),
        "bind" => Ok(ShadowMode::Bind),
        "rows" => Err(DataFusionError::Configuration(format!(
            "{source} = rows is not served yet: the engine shadow compares rows in a later \
             unit (served: off, bind)"
        ))),
        _ => Err(DataFusionError::Configuration(format!(
            "{source} accepts off or bind, not {raw:?}"
        ))),
    }
}

fn mode_or_default(raw: &str) -> Result<ShadowMode> {
    if !raw.trim().is_empty() {
        return parse_mode(raw, SHADOW_KEY);
    }
    match std::env::var(SHADOW_ENV) {
        Ok(held) if !held.trim().is_empty() => parse_mode(&held, SHADOW_ENV),
        Ok(_) | Err(_) => Ok(ShadowMode::Off),
    }
}

fn dir_or_default(raw: &str) -> Option<PathBuf> {
    if !raw.trim().is_empty() {
        return Some(PathBuf::from(raw.trim()));
    }
    std::env::var_os(SHADOW_DIR_ENV)
        .filter(|held| !held.is_empty())
        .map(PathBuf::from)
}

pub(crate) fn install<S: BuildHasher>(
    config: SessionConfig,
    conf: &HashMap<String, String, S>,
) -> Result<SessionConfig> {
    let mut setting = ShadowSetting::default();
    setting.set(MODE, conf.get(SHADOW_KEY).map_or("", String::as_str))?;
    setting.set(DIR, conf.get(SHADOW_DIR_KEY).map_or("", String::as_str))?;
    Ok(config.with_option_extension(setting))
}

pub(crate) fn bind_dir(ctx: &SessionContext) -> Option<PathBuf> {
    let state = ctx.state_ref();
    let state = state.read();
    let setting = state.config().options().extensions.get::<ShadowSetting>()?;
    match setting.mode {
        ShadowMode::Off => None,
        ShadowMode::Bind => setting.dir.clone(),
    }
}
