use super::*;

fn name(text: &str) -> String {
    Collation::from_name(text).expect(text).name()
}

#[test]
fn collation_names_take_spark_canonical_form() {
    assert_eq!(name("utf8_lcase"), "UTF8_LCASE");
    assert_eq!(name("unicode_ai_ci"), "UNICODE_CI_AI");
    assert_eq!(name("UNICODE_CS_AS"), "UNICODE");
    assert_eq!(name("UNICODE_RTRIM_CI"), "UNICODE_CI_RTRIM");
    assert_eq!(name("EN_usa"), "en_USA");
    assert_eq!(name("zh_hant_hkg_ai"), "zh_Hant_HKG_AI");
    assert_eq!(name("sr_Cyrl_CI"), "sr_Cyrl_CI");
    assert!(
        Collation::from_name("UTF8_BINARY")
            .expect("binary")
            .is_utf8_binary()
    );
}

#[test]
fn invalid_collation_names_are_refused() {
    for bad in [
        "xx",
        "en_XYZ",
        "UNICODE_CI_CI",
        "UNICODE_CI_CS",
        "UTF8_LCASE_CI",
        "UNICODE_RTRIM_RTRIM",
        "",
    ] {
        let error = Collation::from_name(bad).expect_err(bad);
        assert_eq!(error.condition(), Condition::CollationInvalidName);
    }
    let qualified = |parts: &[&str]| {
        Collation::from_qualified(&parts.iter().map(|p| (*p).to_string()).collect::<Vec<_>>())
    };
    assert!(qualified(&["SYSTEM", "builtin", "unicode"]).is_ok());
    assert!(qualified(&["builtin", "UNICODE"]).is_err());
    assert!(qualified(&["x", "y", "UNICODE"]).is_err());
}

#[test]
fn the_fast_distance_equals_the_plain_one() {
    let letters: Vec<char> = "abAB_ßıſİ".chars().collect();
    let mut state = 7u64;
    let mut word = |limit: usize| -> String {
        let mut next = || {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1);
            usize::try_from(state >> 33).unwrap_or(0)
        };
        let length = next() % limit;
        (0..length)
            .map(|_| letters[next() % letters.len()])
            .collect()
    };
    for _ in 0..20_000 {
        let (left, right) = (word(12), word(40));
        assert_eq!(
            suggest::levenshtein(&left, &right),
            suggest::plain_levenshtein(&left, &right),
            "{left:?} {right:?}"
        );
    }
}

#[test]
fn spark_reads_names_through_java_upper_case_and_split() {
    for (text, canonical) in [
        ("UNICODE_CI_", "UNICODE_CI"),
        ("unicode_ci_ai_", "UNICODE_CI_AI"),
        ("UNICODE__", "UNICODE"),
        ("unıcode", "UNICODE"),
        ("ſr", "sr"),
        ("Aſ", "as"),
        ("UNICODE_Aſ", "UNICODE"),
        ("Utf8_lcase", "UTF8_LCASE"),
        ("zh_Hant_hkg_ci", "zh_Hant_HKG_CI"),
    ] {
        assert_eq!(name(text), canonical, "{text}");
    }
    for bad in [
        "UNICODE_",
        "UTF8_LCASE_",
        "UNICODE__CI",
        "UTF8_LCASE_RTRIM_",
        "UTF8_BINARY_LCASE",
    ] {
        assert!(Collation::from_name(bad).is_err(), "{bad}");
    }
}

#[test]
fn a_hopeless_name_of_100_kb_is_refused_in_linear_time() {
    for name in [
        "a_".repeat(50_000),
        "UNICODE_CI".repeat(10_000),
        "x".repeat(100_000),
    ] {
        let started = std::time::Instant::now();
        let error = Collation::from_name(&name).expect_err("hopeless");
        let spent = started.elapsed();
        assert_eq!(error.condition(), Condition::CollationInvalidName);
        assert!(
            spent.as_secs_f64() < 2.0,
            "{} bytes took {spent:?}",
            name.len()
        );
    }
}
