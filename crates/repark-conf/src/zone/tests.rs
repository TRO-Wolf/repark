use super::{REGION_IDS, SHORT_IDS, is_valid, region_ids, widen_single_hour, widen_single_minute};

#[test]
fn single_digit_hours_and_minutes_are_widened_as_spark_widens_them() {
    assert_eq!(widen_single_hour("+5:00"), "+05:00");
    assert_eq!(widen_single_hour("UT-3:30"), "UT-03:30");
    assert_eq!(widen_single_hour("+12:30"), "+12:30");
    assert_eq!(widen_single_minute("+05:3"), "+05:03");
    assert_eq!(
        widen_single_minute(&widen_single_hour("GMT+5:3")),
        "GMT+05:03"
    );
    assert_eq!(widen_single_minute("+05:30"), "+05:30");
}

#[test]
fn offsets_follow_javas_lengths_and_range() {
    for valid in [
        "Z",
        "+5",
        "-05",
        "+0530",
        "+05:30",
        "+053000",
        "+05:30:00",
        "-18:00",
        "UT",
    ] {
        assert!(is_valid(valid), "{valid}");
    }
    for invalid in [
        "z",
        "+",
        "+5:30:0",
        "+18:00:01",
        "+19",
        "+05:60",
        "+05-30",
        "UTC+",
        "+٥",
    ] {
        assert!(!is_valid(invalid), "{invalid}");
    }
}

#[test]
fn a_region_must_be_one_the_measured_jvm_knows() {
    assert_eq!(REGION_IDS.lines().count(), 603);
    let sorted: Vec<&str> = REGION_IDS.lines().collect();
    assert!(sorted.windows(2).all(|pair| pair[0] < pair[1]));
    assert!(is_valid("Europe/Paris"));
    assert!(is_valid("GMT0"));
    assert!(!is_valid("Europe/Atlantis"));
    assert!(!is_valid("UTC0"));
    for short in SHORT_IDS {
        assert!(is_valid(short), "{short}");
    }
}

#[test]
fn the_region_ids_are_every_region_the_check_accepts() {
    let listed: Vec<&str> = region_ids().collect();
    assert_eq!(listed, REGION_IDS.lines().collect::<Vec<_>>());
    assert!(listed.contains(&"Asia/Tokyo") && listed.contains(&"America/Los_Angeles"));
    assert!(listed.iter().all(|region| is_valid(region)));
}
