use repark_analyzer::Unsupported;
use repark_conf::Settings;

use super::{Modelled, SETTINGS, rules};

fn refused(key: &str, value: &str) -> Option<Unsupported> {
    let mut settings = Settings::new();
    settings.set(key, value).unwrap();
    rules(&settings.snapshot()).err()
}

#[test]
fn an_unmodelled_setting_is_refused_by_name() {
    for (key, value) in [
        ("spark.sql.legacy.literal.pickMinimumPrecision", "false"),
        ("spark.sql.decimalOperations.allowPrecisionLoss", "false"),
        (
            "spark.sql.legacy.decimal.retainFractionDigitsOnTruncate",
            "true",
        ),
        ("spark.sql.timestampType", "TIMESTAMP_NTZ"),
        ("spark.sql.preserveCharVarcharTypeInfo", "true"),
        (
            "spark.sql.legacy.typeCoercion.datetimeToString.enabled",
            "true",
        ),
        ("spark.sql.function.concatBinaryAsString", "true"),
        ("spark.sql.readSideCharPadding", "false"),
    ] {
        let found = refused(key, value).unwrap_or_else(|| panic!("{key} was ignored"));
        assert!(
            found.construct().contains(key),
            "{key}: {}",
            found.construct()
        );
        assert!(
            SETTINGS
                .iter()
                .any(|row| row.key == key && row.modelled == Modelled::DefaultOnly),
            "{key} has a row"
        );
    }
    assert!(refused("spark.sql.caseSensitive", "true").is_none());
    assert!(refused("spark.sql.timeType.enabled", "true").is_none());
    assert!(refused("spark.sql.ansi.enabled", "false").is_none());
}

#[test]
fn the_trim_collation_and_stable_alias_settings_are_refused_by_name() {
    for (key, value) in [
        ("spark.sql.collation.trim.enabled", "false"),
        ("spark.sql.stableDerivedColumnAlias.enabled", "true"),
    ] {
        let found = refused(key, value).unwrap_or_else(|| panic!("{key} was ignored"));
        assert_eq!(found.construct(), format!("the setting {key}={value}"));
    }
    assert!(refused("spark.sql.collation.trim.enabled", "true").is_none());
    assert!(refused("spark.sql.stableDerivedColumnAlias.enabled", "false").is_none());
}
