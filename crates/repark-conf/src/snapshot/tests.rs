use repark_error::Condition;

use super::{SNAPSHOT_TEXT_HEADER, Snapshot};
use crate::choices::TimeParserPolicy;
use crate::keys::{
    ANSI_ENABLED, CATALOG, ICEBERG_SNAPSHOT_PROPERTY, SESSION_TIME_ZONE, TIME_PARSER_POLICY,
    WAREHOUSE_DIR,
};
use crate::session::Settings;

fn busy_settings() -> Settings {
    let mut settings =
        Settings::from_builder([(WAREHOUSE_DIR.key, "file:/w h\tx")]).expect("a builder");
    settings.set(ANSI_ENABLED.key, "False").expect("a boolean");
    settings
        .set(TIME_PARSER_POLICY.key, "legacy")
        .expect("an option");
    settings
        .set(SESSION_TIME_ZONE.key, "Asia/Tokyo")
        .expect("a zone");
    settings
        .set("spark.sql.catalog.ice", "org.example.Catalog")
        .expect("a catalog");
    settings
        .set("spark.sql.catalog.ice.uri", "http://h:1/a b")
        .expect("a catalog option");
    settings
        .set("spark.sql.iceberg.snapshot-property.team", "a\nb")
        .expect("a property");
    settings
        .set("spark.nope\tkey", "tab\t'quote' \"double\"\r\nend\\")
        .expect("anything");
    settings
}

#[test]
fn a_snapshot_loads_back_equal_from_its_text() {
    let snapshot = busy_settings().snapshot();
    let text = snapshot.to_text();
    assert!(text.starts_with(&format!("{SNAPSHOT_TEXT_HEADER}\n")));
    let loaded = Snapshot::from_text(&text).expect("its own text");
    assert_eq!(loaded, snapshot);
    assert!(!loaded.get(&ANSI_ENABLED));
    assert_eq!(loaded.get(&TIME_PARSER_POLICY), TimeParserPolicy::Legacy);
    assert_eq!(loaded.get(&SESSION_TIME_ZONE), "Asia/Tokyo");
    assert_eq!(loaded.get(&WAREHOUSE_DIR).as_deref(), Some("file:/w h\tx"));
    assert_eq!(
        Snapshot::from_text(&Settings::new().snapshot().to_text()),
        Ok(Settings::new().snapshot())
    );
}

#[test]
fn a_prefix_reads_every_key_under_it() {
    let snapshot = busy_settings().snapshot();
    assert_eq!(
        snapshot.prefixed(&CATALOG),
        vec![
            ("ice", "org.example.Catalog"),
            ("ice.uri", "http://h:1/a b")
        ]
    );
    assert_eq!(
        snapshot.prefixed(&ICEBERG_SNAPSHOT_PROPERTY),
        vec![("team", "a\nb")]
    );
}

#[test]
fn malformed_or_invalid_text_is_refused() {
    let header = SNAPSHOT_TEXT_HEADER;
    let internal = |text: &str| {
        let refusal = Snapshot::from_text(text).expect_err("refused");
        assert_eq!(refusal.condition(), Condition::InternalError, "{text:?}");
    };
    internal("");
    internal("repark-conf 2\n");
    internal(&format!("{header}\nno tab here"));
    internal(&format!("{header}\na\tb\tc"));
    internal(&format!("{header}\nkey\tbad\\escape"));
    internal(&format!("{header}\nk\t1\nk\t2"));
    let invalid = Snapshot::from_text(&format!("{header}\n{}\tmaybe", ANSI_ENABLED.key))
        .expect_err("not a boolean");
    assert_eq!(invalid.condition(), Condition::InvalidConfValueTypeMismatch);
}
