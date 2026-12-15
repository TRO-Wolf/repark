use std::collections::BTreeMap;
use std::str::FromStr;
use std::sync::{Arc, OnceLock};

use datafusion::arrow::array::timezone::Tz;
use datafusion::arrow::datatypes::TimestampSecondType;
use datafusion::arrow::temporal_conversions::as_datetime;
use datafusion::common::config::ConfigOptions;
use datafusion::prelude::SessionContext;
use repark_common::zone_horizon::{offset_at_instant, tabulated_utc_seconds};
use repark_conf::keys::{ANSI_ENABLED, CASE_SENSITIVE, SESSION_TIME_ZONE};
use repark_conf::{Settings, Snapshot, region_ids};
use repark_functions::ansi::spark_ansi_enabled_from_options;
use repark_functions::session_time_zone::{
    session_time_zone_display_from_options, session_time_zone_from_options,
};
use repark_parser_spark::{ParseOptions, SuppliedRules};
use repark_types::{LocalOffsets, RegionRules, ZoneRules};

const SECONDS_PER_DAY: i64 = 86_400;
const GREGORIAN_CYCLE_SECONDS: i64 = 146_097 * SECONDS_PER_DAY;

static RULES: OnceLock<SuppliedRules> = OnceLock::new();

#[derive(Debug)]
struct Region(Tz);

#[derive(Debug)]
struct Regions(BTreeMap<&'static str, Region>);

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Unread(pub(super) &'static str);

impl Unread {
    pub(super) fn outcome(&self) -> String {
        format!("not yet a value of {} the new engine cannot read", self.0)
    }
}

fn in_the_horizon(epoch_second: i64) -> i64 {
    let tabulated = tabulated_utc_seconds();
    let farthest = tabulated.end.saturating_add(GREGORIAN_CYCLE_SECONDS);
    if epoch_second < tabulated.start {
        tabulated.start + (epoch_second - tabulated.start).rem_euclid(GREGORIAN_CYCLE_SECONDS)
    } else if epoch_second >= farthest {
        tabulated.end + (epoch_second - tabulated.end).rem_euclid(GREGORIAN_CYCLE_SECONDS)
    } else {
        epoch_second
    }
}

impl Region {
    fn offset(&self, epoch_second: i64) -> i32 {
        as_datetime::<TimestampSecondType>(in_the_horizon(epoch_second))
            .map_or(0, |utc| offset_at_instant(&self.0, &utc).local_minus_utc())
    }
}

impl RegionRules for Region {
    fn offset_at(&self, epoch_second: i64) -> i32 {
        self.offset(epoch_second)
    }

    fn local_offsets(&self, local_second: i64) -> LocalOffsets {
        let early = self.offset(local_second.saturating_sub(SECONDS_PER_DAY));
        let late = self.offset(local_second.saturating_add(SECONDS_PER_DAY));
        let holds =
            |offset: i32| self.offset(local_second.saturating_sub(i64::from(offset))) == offset;
        match (holds(early), holds(late)) {
            (true, true) if early != late => LocalOffsets::Overlap {
                before: early,
                after: late,
            },
            (true, true | false) => LocalOffsets::Single(early),
            (false, true) => LocalOffsets::Single(late),
            (false, false) => LocalOffsets::Gap {
                before: early,
                after: late,
            },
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

pub(super) fn of_session(ctx: &SessionContext) -> Result<Snapshot, Unread> {
    let state = ctx.state_ref();
    let state = state.read();
    of_options(state.config().options())
}

pub(super) fn of_options(options: &ConfigOptions) -> Result<Snapshot, Unread> {
    let mut settings = Settings::new();
    let flag = |on: bool| if on { "true" } else { "false" };
    settings
        .set(
            CASE_SENSITIVE.key,
            flag(!crate::spark_door_case_insensitive(options)),
        )
        .map_err(|_| Unread(CASE_SENSITIVE.key))?;
    settings
        .set(
            ANSI_ENABLED.key,
            flag(spark_ansi_enabled_from_options(options)),
        )
        .map_err(|_| Unread(ANSI_ENABLED.key))?;
    settings
        .set(
            SESSION_TIME_ZONE.key,
            session_time_zone_display_from_options(options),
        )
        .or_else(|_| {
            settings.set(
                SESSION_TIME_ZONE.key,
                session_time_zone_from_options(options),
            )
        })
        .map_err(|_| Unread(SESSION_TIME_ZONE.key))?;
    Ok(settings.snapshot())
}

pub(super) fn parse_options(settings: &Snapshot) -> ParseOptions {
    ParseOptions {
        zone_rules: Some(zone_rules()),
        ..ParseOptions::from_snapshot(settings)
    }
}

#[cfg(test)]
pub(super) mod tests;
