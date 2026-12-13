use repark_error::Condition;

use super::{Facet, Mode, Setting, TimestampKind};

fn full() -> Mode {
    Mode::new(vec![
        Setting::TimeZone("America/New_York".to_string()),
        Setting::Ansi(true),
        Setting::TimestampType(TimestampKind::Ntz),
        Setting::DecimalPrecisionLoss(false),
        Setting::LegacySizeOfNull(true),
        Setting::LegacyStatisticalAggregate(false),
    ])
    .unwrap()
}

#[test]
fn a_mode_keeps_its_settings_in_facet_order() {
    let facets: Vec<Facet> = full().settings().iter().map(Setting::facet).collect();
    assert_eq!(facets, Facet::ALL.to_vec());
    assert_eq!(Facet::Ansi.setting_key(), "spark.sql.ansi.enabled");
    let shuffled = Mode::new(vec![
        Setting::Ansi(true),
        Setting::TimeZone("UTC".to_string()),
    ])
    .unwrap();
    let ordered = Mode::new(vec![
        Setting::TimeZone("UTC".to_string()),
        Setting::Ansi(true),
    ])
    .unwrap();
    assert_eq!(shuffled, ordered);
}

#[test]
fn a_declaration_keeps_only_the_facets_it_reads() {
    let mode = full();
    let restricted = mode.restrict(&[Facet::Ansi]);
    assert_eq!(restricted.settings(), [Setting::Ansi(true)]);
    assert_eq!(restricted.ansi(), Some(true));
    assert_eq!(mode.restrict(&[]).ansi(), None);
    assert_eq!(mode.restrict(&[]), Mode::default());
    let zone = mode.restrict(&[Facet::TimeZone]);
    assert_eq!(
        zone.get(Facet::TimeZone),
        Some(&Setting::TimeZone("America/New_York".to_string()))
    );
}

#[test]
fn a_mode_holds_each_facet_once_and_a_valid_zone() {
    let twice = Mode::new(vec![Setting::Ansi(true), Setting::Ansi(false)]);
    assert_eq!(
        twice.unwrap_err().condition(),
        Condition::ReparkFunctionInvalid
    );
    assert!(Mode::new(vec![Setting::TimeZone(String::new())]).is_err());
    assert!(Mode::new(vec![Setting::TimeZone("a\nb".to_string())]).is_err());
}
