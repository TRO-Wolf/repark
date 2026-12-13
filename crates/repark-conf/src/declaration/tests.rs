use repark_error::Condition;

use super::{Declared, Options, Setting, Spark};
use crate::choices::{PartitionOverwriteMode, TimeParserPolicy, TimestampType};
use crate::keys::{
    ANSI_ENABLED, DECLARED, PARTITION_OVERWRITE_MODE, PREFIXES, SESSION_TIME_ZONE,
    SHUFFLE_PARTITIONS, TIME_PARSER_POLICY, TIMESTAMP_TYPE, WAREHOUSE_DIR,
};

#[test]
fn each_key_is_declared_once_and_no_key_sits_under_a_declared_prefix() {
    for declared in DECLARED {
        let same = DECLARED
            .iter()
            .filter(|other| other.key() == declared.key())
            .count();
        assert_eq!(same, 1, "{}", declared.key());
        for prefix in PREFIXES {
            assert!(
                !declared.key().starts_with(prefix.prefix),
                "{}",
                declared.key()
            );
        }
    }
}

#[test]
fn only_text_settings_are_static_or_unknown_to_spark() {
    let statics: Vec<&str> = DECLARED
        .iter()
        .filter(|declared| declared.spark() == Spark::Static)
        .map(|declared| declared.key())
        .collect();
    assert_eq!(statics, vec![WAREHOUSE_DIR.key]);
    for declared in DECLARED {
        if declared.spark() != Spark::Session {
            assert_eq!(
                declared.check("anything at all"),
                Ok(()),
                "{}",
                declared.key()
            );
        }
    }
}

#[test]
fn a_typed_setting_reads_its_default_text_as_its_default() {
    for declared in DECLARED {
        if let Some(default) = declared.default_text() {
            assert_eq!(declared.check(&default), Ok(()), "{}", declared.key());
        }
    }
    assert!(ANSI_ENABLED.read(None));
    assert_eq!(SHUFFLE_PARTITIONS.read(None), 200);
    assert_eq!(TIME_PARSER_POLICY.read(None), TimeParserPolicy::Corrected);
    assert_eq!(TIMESTAMP_TYPE.read(None), TimestampType::TimestampLtz);
    assert_eq!(SESSION_TIME_ZONE.read(None), "UTC");
}

#[test]
fn a_flag_takes_true_or_false_in_any_case_with_java_trimming() {
    assert!(!ANSI_ENABLED.read(Some("\tFalse\n")));
    assert!(ANSI_ENABLED.read(Some(" TRUE ")));
    assert_eq!(ANSI_ENABLED.check("\u{1}true"), Ok(()));
    let refused = ANSI_ENABLED.check("1").expect_err("not a boolean");
    assert_eq!(refused.condition(), Condition::InvalidConfValueTypeMismatch);
    assert_eq!(refused.parameter("confValue"), Some("1"));
    assert!(ANSI_ENABLED.check("\u{a0}true").is_err());
}

#[test]
fn an_int_reports_a_broken_requirement_with_the_value_it_read() {
    assert_eq!(SHUFFLE_PARTITIONS.read(Some(" +7 ")), 7);
    let refused = SHUFFLE_PARTITIONS.check(" -01 ").expect_err("not positive");
    assert_eq!(refused.condition(), Condition::InvalidConfValueRequirement);
    assert_eq!(refused.parameter("confValue"), Some("-1"));
    let too_big = SHUFFLE_PARTITIONS
        .check("2147483648")
        .expect_err("past i32");
    assert_eq!(too_big.condition(), Condition::InvalidConfValueTypeMismatch);
    assert_eq!(too_big.parameter("confValue"), Some("2147483648"));
}

#[test]
fn a_choice_takes_any_case_and_lists_its_options_in_sparks_order() {
    assert_eq!(
        PARTITION_OVERWRITE_MODE.read(Some(" dynamic ")),
        PartitionOverwriteMode::Dynamic
    );
    let refused = TIMESTAMP_TYPE
        .check("sometimes")
        .expect_err("no such option");
    assert_eq!(
        refused.parameter("confOptions"),
        Some("TIMESTAMP_NTZ, TIMESTAMP_LTZ")
    );
    assert_eq!(refused.parameter("confValue"), Some("sometimes"));
    let names: Vec<&str> = TimeParserPolicy::ALL
        .iter()
        .map(|option| option.name())
        .collect();
    assert_eq!(names, vec!["EXCEPTION", "LEGACY", "CORRECTED"]);
}
