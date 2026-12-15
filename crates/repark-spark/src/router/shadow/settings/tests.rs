use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use datafusion::common::config::ConfigOptions;
use repark_common::zone_horizon::days_from_civil;
use repark_conf::keys::{ANSI_ENABLED, CASE_SENSITIVE, SESSION_TIME_ZONE};
use repark_conf::{Snapshot, region_ids};
use repark_core::{ReparkSession, SqlDialect, parse_runtime_session_zone_value};
use repark_functions::ansi::SparkAnsiConfig;
use repark_functions::case_sensitive::SparkCaseSensitiveConfig;
use repark_functions::session_time_zone::SessionTimeZoneConfig;
use repark_types::{Zone, ZoneName};

use super::{Unread, of_options, of_session, parse_options, zone_rules};
use crate::dialect::engine_shadow::{SHADOW_DIR_KEY, SHADOW_KEY};
use crate::{SparkDialect, SparkExtension};

mod regions;

const MICROS: i64 = 1_000_000;

fn local_second(day: i64, hour: i64, minute: i64) -> i64 {
    day * 86_400 + hour * 3_600 + minute * 60
}

fn days(year: i64, month: i64, day: i64) -> i64 {
    days_from_civil(year, month, day)
}

fn instant(zone: &str, local: i64) -> i64 {
    let rules = zone_rules();
    let name = ZoneName::read(zone).expect("a zone name");
    let zone: Zone<'_> = name.zone(rules.rules()).expect("known rules");
    zone.instant(local, 0, None).expect("an instant") / MICROS
}

fn options(zone: Option<&str>, ansi: Option<bool>, case: Option<bool>) -> ConfigOptions {
    let mut options = ConfigOptions::new();
    if let Some(zone) = zone {
        let mut carrier = SessionTimeZoneConfig::default();
        carrier.set_zone(zone);
        options.extensions.insert(carrier);
    }
    if let Some(enabled) = ansi {
        options.extensions.insert(SparkAnsiConfig { enabled });
    }
    if let Some(enabled) = case {
        options
            .extensions
            .insert(SparkCaseSensitiveConfig { enabled });
    }
    options
}

fn settings_of(options: &ConfigOptions) -> Snapshot {
    of_options(options).expect("the session's settings")
}

#[test]
fn a_region_resolves_local_times_as_spark_does() {
    let cases = [
        ("Asia/Tokyo", days(2020, 1, 1), 0, 0, 1_577_804_400),
        ("America/Los_Angeles", days(2020, 1, 1), 0, 0, 1_577_865_600),
        (
            "America/Los_Angeles",
            days(2020, 7, 1),
            12,
            0,
            1_593_630_000,
        ),
        (
            "America/Los_Angeles",
            days(2020, 3, 8),
            2,
            30,
            1_583_663_400,
        ),
        (
            "America/Los_Angeles",
            days(2020, 11, 1),
            1,
            30,
            1_604_219_400,
        ),
        (
            "America/Los_Angeles",
            days(2050, 7, 1),
            12,
            0,
            2_540_314_800,
        ),
        (
            "America/Los_Angeles",
            days(1900, 1, 1),
            0,
            0,
            -2_208_960_000,
        ),
        ("Asia/Tokyo", days(1900, 1, 1), 0, 0, -2_209_021_200),
        ("Europe/Paris", days(2020, 1, 1), 0, 0, 1_577_833_200),
        ("GMT+8", days(2020, 3, 8), 2, 30, 1_583_605_800),
        ("+05:30", days(2020, 11, 1), 1, 30, 1_604_174_400),
        ("PST", days(2020, 1, 1), 0, 0, 1_577_865_600),
        ("America/New_York", days(2095, 7, 15), 12, 0, 3_961_584_000),
        ("America/New_York", days(2100, 7, 1), 12, 0, 4_118_140_800),
        ("America/New_York", days(2100, 7, 15), 12, 0, 4_119_350_400),
        ("America/New_York", days(2100, 3, 14), 2, 30, 4_108_692_600),
        ("America/New_York", days(2100, 11, 7), 1, 30, 4_129_248_600),
        ("America/New_York", days(2800, 7, 15), 12, 0, 26_209_238_400),
        (
            "America/New_York",
            days(1000, 7, 15),
            12,
            0,
            -30_593_315_038,
        ),
        (
            "America/New_York",
            days(260_000, 7, 1),
            12,
            0,
            8_142_656_083_200,
        ),
        (
            "America/New_York",
            days(260_000, 1, 1),
            12,
            0,
            8_142_640_362_000,
        ),
        (
            "Australia/Lord_Howe",
            days(2100, 1, 15),
            12,
            0,
            4_103_658_000,
        ),
        (
            "Australia/Lord_Howe",
            days(2100, 7, 15),
            12,
            0,
            4_119_298_200,
        ),
        (
            "Australia/Lord_Howe",
            days(260_000, 1, 1),
            12,
            0,
            8_142_640_304_400,
        ),
        (
            "America/New_York",
            days(290_000, 7, 1),
            12,
            0,
            9_089_364_643_200,
        ),
        (
            "America/New_York",
            days(290_000, 1, 1),
            12,
            0,
            9_089_348_922_000,
        ),
        (
            "America/New_York",
            days(-270_000, 7, 1),
            12,
            0,
            -8_582_528_473_438,
        ),
        (
            "Australia/Lord_Howe",
            days(-270_000, 7, 1),
            12,
            0,
            -8_582_528_529_380,
        ),
        ("Europe/Paris", days(2100, 7, 15), 12, 0, 4_119_328_800),
        ("Africa/Cairo", days(2100, 7, 15), 12, 0, 4_119_325_200),
    ];
    for (zone, day, hour, minute, spark) in cases {
        assert_eq!(
            instant(zone, local_second(day, hour, minute)),
            spark,
            "{zone} {day} {hour}:{minute}"
        );
    }
}

const WITHOUT_RULES: [&str; 13] = [
    "SystemV/AST4",
    "SystemV/AST4ADT",
    "SystemV/CST6",
    "SystemV/CST6CDT",
    "SystemV/EST5",
    "SystemV/EST5EDT",
    "SystemV/HST10",
    "SystemV/MST7",
    "SystemV/MST7MDT",
    "SystemV/PST8",
    "SystemV/PST8PDT",
    "SystemV/YST9",
    "SystemV/YST9YDT",
];

#[test]
fn every_region_spark_accepts_has_rules_but_the_system_v_names() {
    let rules = zone_rules();
    let missing: Vec<&str> = region_ids()
        .filter(|id| rules.rules().region(id).is_none())
        .collect();
    assert_eq!(missing, WITHOUT_RULES);
    assert!(rules.rules().region("Europe/Atlantis").is_none());
    assert_eq!(region_ids().count() - missing.len(), 590);
}

#[test]
fn the_settings_hold_the_sessions_zone_ansi_and_case() {
    let read = settings_of(&options(Some("Asia/Tokyo"), Some(false), Some(true)));
    assert_eq!(read.get(&SESSION_TIME_ZONE), "Asia/Tokyo");
    assert!(!read.get(&ANSI_ENABLED));
    assert!(read.get(&CASE_SENSITIVE));
    let read = settings_of(&options(Some("GMT+8"), Some(true), Some(false)));
    assert_eq!(read.get(&SESSION_TIME_ZONE), "GMT+8");
    assert!(read.get(&ANSI_ENABLED));
    assert!(!read.get(&CASE_SENSITIVE));
    let read = settings_of(&options(None, None, None));
    assert_eq!(read.get(&SESSION_TIME_ZONE), "UTC");
    assert!(read.get(&ANSI_ENABLED));
    assert!(!read.get(&CASE_SENSITIVE));
}

#[test]
fn the_parse_reads_the_zone_its_rules_and_the_case() {
    let parse = parse_options(&settings_of(&options(
        Some("America/Los_Angeles"),
        Some(false),
        Some(true),
    )));
    assert_eq!(
        parse.session_zone,
        ZoneName::Region("America/Los_Angeles".to_string())
    );
    assert!(parse.zone_rules.is_some());
    assert!(parse.case_sensitive);
    let parse = parse_options(&settings_of(&options(Some("+05:30"), None, None)));
    assert_eq!(parse.session_zone, ZoneName::Offset(19_800));
    assert!(!parse.case_sensitive);
}

fn spark_session(dir: &Path) -> ReparkSession {
    ReparkSession::builder()
        .with_sql_dialect(Arc::new(SparkDialect) as Arc<dyn SqlDialect>)
        .with_extension(Arc::new(SparkExtension))
        .configs(HashMap::from([
            (SHADOW_KEY.to_string(), "bind".to_string()),
            (SHADOW_DIR_KEY.to_string(), dir.display().to_string()),
        ]))
        .build()
        .expect("session")
}

pub(in crate::router::shadow) fn set_zone(session: &ReparkSession, zone: &str) {
    let parsed = parse_runtime_session_zone_value(zone).expect("a zone the session accepts");
    {
        let state = session.context().state_ref();
        let mut state = state.write();
        state
            .config_mut()
            .options_mut()
            .extensions
            .get_mut::<SessionTimeZoneConfig>()
            .expect("the session's zone carrier")
            .set_zone(zone);
    }
    session.set_runtime_zone(parsed);
}

fn outcomes(dir: &Path) -> Vec<String> {
    let mut found = Vec::new();
    for file in std::fs::read_dir(dir).expect("the record directory") {
        let text = std::fs::read_to_string(file.expect("a file").path()).expect("a record");
        for line in text.lines() {
            let fields: Vec<&str> = line.split('\t').collect();
            if let ["S", _, _, _, outcome, ..] = fields.as_slice() {
                found.push((*outcome).to_string());
            }
        }
    }
    found
}

#[tokio::test]
async fn the_shadow_reads_the_zone_the_session_holds_at_each_statement() {
    let dir = tempfile::tempdir().expect("dir");
    let session = spark_session(dir.path());
    let text = "SELECT unix_timestamp(TIMESTAMP'2020-01-01 00:00:00 Europe/Paris') AS u";
    for zone in ["Asia/Tokyo", "UTC", "America/Los_Angeles"] {
        set_zone(&session, zone);
        assert_eq!(
            of_session(session.context()).map(|read| read.get(&SESSION_TIME_ZONE)),
            Ok(zone.to_string())
        );
        session
            .sql_from_user(text, text)
            .await
            .expect("a user statement");
    }
    assert_eq!(outcomes(dir.path()), ["bound", "bound", "bound"]);
}

const UNHELD: [&str; 2] = ["ROC", "America/Coyhaique"];

#[test]
fn a_zone_the_settings_cannot_hold_is_not_read_as_utc() {
    for zone in UNHELD {
        assert_eq!(
            of_options(&options(Some(zone), None, None)).err(),
            Some(Unread(SESSION_TIME_ZONE.key)),
            "{zone}"
        );
    }
    assert_eq!(
        Unread(SESSION_TIME_ZONE.key).outcome(),
        "not yet a value of spark.sql.session.timeZone the new engine cannot read"
    );
}

#[tokio::test]
async fn a_statement_in_a_zone_the_settings_cannot_hold_is_not_yet() {
    let dir = tempfile::tempdir().expect("dir");
    let session = spark_session(dir.path());
    let text = "SELECT unix_timestamp(TIMESTAMP'2020-01-01 00:00:00') AS u";
    for zone in ["ROC", "Asia/Taipei", "America/Coyhaique", "UTC"] {
        set_zone(&session, zone);
        session
            .sql_from_user(text, text)
            .await
            .expect("a user statement");
    }
    let unread = Unread(SESSION_TIME_ZONE.key).outcome();
    assert_eq!(
        outcomes(dir.path()),
        [unread.as_str(), "bound", unread.as_str(), "bound"]
    );
}
