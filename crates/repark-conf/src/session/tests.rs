use repark_error::Condition;

use super::Settings;
use crate::keys::{ANSI_ENABLED, DECLARED, SESSION_TIME_ZONE, SHUFFLE_PARTITIONS, WAREHOUSE_DIR};

#[test]
fn a_snapshot_taken_before_a_set_does_not_see_it() {
    let mut settings = Settings::new();
    let before = settings.snapshot();
    settings.set(ANSI_ENABLED.key, "false").expect("a boolean");
    settings
        .set(SHUFFLE_PARTITIONS.key, "7")
        .expect("a positive int");
    let after = settings.snapshot();
    assert!(before.get(&ANSI_ENABLED));
    assert_eq!(before.get(&SHUFFLE_PARTITIONS), 200);
    assert!(!after.get(&ANSI_ENABLED));
    assert_eq!(after.get(&SHUFFLE_PARTITIONS), 7);
    settings.unset(ANSI_ENABLED.key);
    assert!(!after.get(&ANSI_ENABLED));
    assert!(settings.snapshot().get(&ANSI_ENABLED));
}

#[test]
fn a_snapshot_holds_every_declared_default() {
    let snapshot = Settings::new().snapshot();
    let text = snapshot.to_text();
    for declared in DECLARED {
        let line = declared
            .default_text()
            .map(|default| format!("{}\t{default}", declared.key()));
        if let Some(line) = line {
            assert!(text.lines().any(|held| held == line), "{line}");
        }
    }
}

#[test]
fn an_unknown_key_is_kept_as_given_and_never_interpreted() {
    let mut settings = Settings::new();
    let value = "x y \"z\"\n2\t";
    settings
        .set("spark.nope.key", value)
        .expect("an unknown key takes anything");
    assert_eq!(settings.get("spark.nope.key").as_deref(), Ok(value));
    settings
        .set("Spark.SQL.ANSI.enabled", "maybe")
        .expect("keys are case-sensitive");
    assert!(settings.snapshot().get(&ANSI_ENABLED));
    settings.unset("spark.nope.key");
    let missing = settings.get("spark.nope.key").expect_err("unset");
    assert_eq!(missing.condition(), Condition::SqlConfNotFound);
    assert_eq!(missing.parameter("sqlConf"), Some("\"spark.nope.key\""));
}

#[test]
fn an_invalid_value_is_refused_when_set_and_leaves_the_old_one() {
    let mut settings = Settings::new();
    settings
        .set(SESSION_TIME_ZONE.key, "+05:00")
        .expect("an offset");
    let refused = settings
        .set(SESSION_TIME_ZONE.key, "utc")
        .expect_err("not a zone");
    assert_eq!(refused.condition(), Condition::InvalidConfValueTimeZone);
    assert_eq!(settings.get(SESSION_TIME_ZONE.key).as_deref(), Ok("+05:00"));
}

#[test]
fn a_static_key_comes_only_from_the_builder() {
    let mut settings =
        Settings::from_builder([(WAREHOUSE_DIR.key, "s3://bucket/warehouse")]).expect("a builder");
    assert_eq!(
        settings.get(WAREHOUSE_DIR.key).as_deref(),
        Ok("s3://bucket/warehouse")
    );
    let refused = settings
        .set(WAREHOUSE_DIR.key, "elsewhere")
        .expect_err("static");
    assert_eq!(refused.condition(), Condition::CannotModifyStaticConfig);
    assert_eq!(
        refused.parameter("key"),
        Some("\"spark.sql.warehouse.dir\"")
    );
    let typed = Settings::from_builder([(ANSI_ENABLED.key, "maybe")]).expect_err("not a boolean");
    assert_eq!(typed.condition(), Condition::InvalidConfValueTypeMismatch);
}
