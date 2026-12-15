use std::collections::BTreeMap;
use std::str::FromStr;
use std::sync::{Arc, OnceLock};

use chrono::{DateTime, LocalResult, Offset, TimeZone, Utc};
use datafusion::arrow::array::timezone::Tz;
use datafusion::common::config::ConfigOptions;
use datafusion::prelude::SessionContext;
use repark_conf::keys::{ANSI_ENABLED, CASE_SENSITIVE, SESSION_TIME_ZONE};
use repark_conf::{Settings, Snapshot, region_ids};
use repark_functions::ansi::spark_ansi_enabled_from_options;
use repark_functions::session_time_zone::{
    session_time_zone_display_from_options, session_time_zone_from_options,
};
use repark_parser_spark::{ParseOptions, SuppliedRules};
use repark_types::{LocalOffsets, RegionRules, ZoneRules};

const SECONDS_PER_DAY: i64 = 86_400;

static RULES: OnceLock<SuppliedRules> = OnceLock::new();

#[derive(Debug)]
struct Region(Tz);

#[derive(Debug)]
struct Regions(BTreeMap<&'static str, Region>);

impl Region {
    fn offset(&self, epoch_second: i64) -> i32 {
        let earliest = DateTime::<Utc>::MIN_UTC.timestamp();
        let latest = DateTime::<Utc>::MAX_UTC.timestamp();
        DateTime::from_timestamp(epoch_second.clamp(earliest, latest), 0).map_or(0, |at| {
            self.0
                .offset_from_utc_datetime(&at.naive_utc())
                .fix()
                .local_minus_utc()
        })
    }
}

impl RegionRules for Region {
    fn offset_at(&self, epoch_second: i64) -> i32 {
        self.offset(epoch_second)
    }

    fn local_offsets(&self, local_second: i64) -> LocalOffsets {
        let Some(local) = DateTime::from_timestamp(local_second, 0) else {
            return LocalOffsets::Single(self.offset(local_second));
        };
        match self.0.offset_from_local_datetime(&local.naive_utc()) {
            LocalResult::Single(offset) => LocalOffsets::Single(offset.fix().local_minus_utc()),
            LocalResult::Ambiguous(one, other) => {
                let (one, other) = (one.fix().local_minus_utc(), other.fix().local_minus_utc());
                LocalOffsets::Overlap {
                    before: one.max(other),
                    after: one.min(other),
                }
            }
            LocalResult::None => {
                let early = self.offset(local_second.saturating_sub(SECONDS_PER_DAY));
                let late = self.offset(local_second.saturating_add(SECONDS_PER_DAY));
                LocalOffsets::Gap {
                    before: self.offset(local_second.saturating_sub(i64::from(late))),
                    after: self.offset(local_second.saturating_sub(i64::from(early))),
                }
            }
        }
    }
}

impl ZoneRules for Regions {
    fn region(&self, id: &str) -> Option<&dyn RegionRules> {
        self.0.get(id).map(|region| region as &dyn RegionRules)
    }
}

fn regions() -> Regions {
    Regions(
        region_ids()
            .filter_map(|id| Tz::from_str(id).ok().map(|zone| (id, Region(zone))))
            .collect(),
    )
}

pub(super) fn zone_rules() -> SuppliedRules {
    RULES
        .get_or_init(|| SuppliedRules::new(Arc::new(regions())))
        .clone()
}

pub(super) fn of_session(ctx: &SessionContext) -> Snapshot {
    let state = ctx.state_ref();
    let state = state.read();
    of_options(state.config().options())
}

pub(super) fn of_options(options: &ConfigOptions) -> Snapshot {
    let mut settings = Settings::new();
    let flag = |on: bool| if on { "true" } else { "false" };
    let _ = settings.set(
        CASE_SENSITIVE.key,
        flag(!crate::spark_door_case_insensitive(options)),
    );
    let _ = settings.set(
        ANSI_ENABLED.key,
        flag(spark_ansi_enabled_from_options(options)),
    );
    if settings
        .set(
            SESSION_TIME_ZONE.key,
            session_time_zone_display_from_options(options),
        )
        .is_err()
    {
        let _ = settings.set(
            SESSION_TIME_ZONE.key,
            session_time_zone_from_options(options),
        );
    }
    settings.snapshot()
}

pub(super) fn parse_options(settings: &Snapshot) -> ParseOptions {
    ParseOptions {
        zone_rules: Some(zone_rules()),
        ..ParseOptions::from_snapshot(settings)
    }
}

#[cfg(test)]
pub(super) mod tests;
