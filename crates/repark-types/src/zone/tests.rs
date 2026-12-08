use super::{LocalOffsets, RegionRules, Resolved, Zone, ZoneName, ZoneRules};
use crate::Scalar;

const SPRING: i64 = 1_710_054_000;
const FALL: i64 = 1_730_613_600;
const EST: i32 = -18_000;
const EDT: i32 = -14_400;

#[derive(Debug)]
struct Steps(Vec<(i64, i32, i32)>);

impl RegionRules for Steps {
    fn offset_at(&self, epoch_second: i64) -> i32 {
        let first = self.0.first().map_or(0, |step| step.1);
        self.0
            .iter()
            .rev()
            .find(|step| step.0 <= epoch_second)
            .map_or(first, |step| step.2)
    }

    fn local_offsets(&self, local_second: i64) -> LocalOffsets {
        for &(at, before, after) in &self.0 {
            let (from_before, from_after) = (at + i64::from(before), at + i64::from(after));
            if after > before && (from_before..from_after).contains(&local_second) {
                return LocalOffsets::Gap { before, after };
            }
            if after < before && (from_after..from_before).contains(&local_second) {
                return LocalOffsets::Overlap { before, after };
            }
        }
        let guess = self.offset_at(local_second - i64::from(EST));
        LocalOffsets::Single(self.offset_at(local_second - i64::from(guess)))
    }
}

#[derive(Debug)]
struct One(Steps);

impl ZoneRules for One {
    fn region(&self, id: &str) -> Option<&dyn RegionRules> {
        (id == "America/New_York").then_some(&self.0 as &dyn RegionRules)
    }
}

fn new_york() -> Steps {
    Steps(vec![(SPRING, EST, EDT), (FALL, EDT, EST)])
}

#[test]
fn a_local_time_in_a_gap_moves_forward_by_the_gap() {
    let rules = new_york();
    let zone = Zone::Region(&rules);
    let half_past_two = SPRING + i64::from(EST) + 1_800;
    assert_eq!(
        zone.local_offsets(half_past_two),
        LocalOffsets::Gap {
            before: EST,
            after: EDT
        }
    );
    assert_eq!(
        zone.instant(half_past_two, 0, None),
        Some((SPRING + 1_800) * 1_000_000)
    );
    assert_eq!(
        zone.resolve(half_past_two, None),
        Resolved {
            local_second: half_past_two + 3_600,
            offset: EDT
        }
    );
    let just_before = SPRING + i64::from(EST) - 1;
    assert_eq!(
        zone.instant(just_before, 999_999, None),
        Some(SPRING * 1_000_000 - 1)
    );
}

#[test]
fn a_local_time_in_an_overlap_takes_the_earlier_offset_unless_the_later_is_preferred() {
    let rules = new_york();
    let zone = Zone::Region(&rules);
    let half_past_one = FALL + i64::from(EST) + 1_800;
    assert_eq!(
        zone.local_offsets(half_past_one),
        LocalOffsets::Overlap {
            before: EDT,
            after: EST
        }
    );
    assert_eq!(
        zone.instant(half_past_one, 5, None),
        Some((FALL - 1_800) * 1_000_000 + 5)
    );
    assert_eq!(
        zone.instant(half_past_one, 5, Some(EDT)),
        Some((FALL - 1_800) * 1_000_000 + 5)
    );
    assert_eq!(
        zone.instant(half_past_one, 5, Some(EST)),
        Some((FALL + 1_800) * 1_000_000 + 5)
    );
    assert_eq!(
        zone.instant(half_past_one, 5, Some(0)),
        Some((FALL - 1_800) * 1_000_000 + 5)
    );
}

#[test]
fn an_instant_outside_the_microsecond_range_is_none() {
    let zone = Zone::Fixed(-64_800);
    let last = i64::MAX / 1_000_000;
    assert_eq!(zone.instant(last - 64_800, 775_807, None), Some(i64::MAX));
    assert_eq!(zone.instant(last - 64_800, 775_808, None), None);
    let first = i64::MIN.div_euclid(1_000_000);
    assert_eq!(Zone::UTC.instant(first, 224_192, None), Some(i64::MIN));
    assert_eq!(Zone::UTC.instant(first, 224_191, None), None);
    assert_eq!(Zone::UTC.local(i64::MIN), (first, 224_192));
}

#[test]
fn a_zone_id_is_read_by_javas_rule_with_the_short_ids() {
    let offset = |text: &str| ZoneName::read(text);
    for (text, seconds) in [
        ("Z", 0),
        ("UTC", 0),
        ("GMT", 0),
        ("UT", 0),
        ("UTC+5", 18_000),
        ("UTC+05:30", 19_800),
        ("UTC+0530", 19_800),
        ("UT-03:30", -12_600),
        ("+5:30", 19_800),
        ("+05:3", 18_180),
        ("-5:3", -18_180),
        ("+053015", 19_815),
        ("+18", 64_800),
        ("-00:00", 0),
        ("UTC-0", 0),
        ("GMT+5:3", 18_180),
        ("EST", -18_000),
        ("HST", -36_000),
        ("MST", -25_200),
    ] {
        assert_eq!(offset(text), Some(ZoneName::Offset(seconds)), "{text}");
    }
    for (text, region) in [
        ("PST", "America/Los_Angeles"),
        ("IST", "Asia/Kolkata"),
        ("MIT", "Pacific/Apia"),
        ("GMT0", "GMT0"),
        ("UTC0", "UTC0"),
        ("Etc/GMT+5", "Etc/GMT+5"),
        ("america/new_york", "america/new_york"),
    ] {
        assert_eq!(
            offset(text),
            Some(ZoneName::Region(region.to_string())),
            "{text}"
        );
    }
    for text in [
        "z",
        "+18:01",
        "+19",
        "+24",
        "GMT+24",
        "1",
        "X",
        "",
        "+05:30:1",
        "Mars Base",
        "é/x",
        "pst ",
    ] {
        assert_eq!(offset(text), None, "{text}");
    }
}

#[test]
fn a_region_needs_the_rules_and_an_offset_does_not() {
    let rules = One(new_york());
    let region = ZoneName::Region("America/New_York".to_string());
    assert!(region.zone(&rules).is_some());
    assert!(region.fixed().is_none());
    assert!(
        ZoneName::Region("Mars/Base".to_string())
            .zone(&rules)
            .is_none()
    );
    assert!(ZoneName::Offset(3_600).fixed().is_some());
}

#[test]
fn a_timestamp_prints_in_the_zone_it_is_given() {
    let rules = new_york();
    let value = Scalar::Timestamp((FALL - 1_800) * 1_000_000 + 1_500);
    assert_eq!(value.sql(), "TIMESTAMP '2024-11-03 05:30:00.0015'");
    assert_eq!(
        value.sql_in(Zone::Region(&rules)),
        "TIMESTAMP '2024-11-03 01:30:00.0015'"
    );
    let later = Scalar::Timestamp((FALL + 1_800) * 1_000_000);
    assert_eq!(
        later.sql_in(Zone::Region(&rules)),
        "TIMESTAMP '2024-11-03 01:30:00'"
    );
    assert_eq!(
        later.sql_in(Zone::Fixed(19_800)),
        "TIMESTAMP '2024-11-03 12:00:00'"
    );
    let ntz = Scalar::TimestampNtz(0);
    assert_eq!(
        ntz.sql_in(Zone::Region(&rules)),
        "TIMESTAMP_NTZ '1970-01-01 00:00:00'"
    );
    assert_eq!(
        Scalar::Timestamp(i64::MIN).sql_in(Zone::Fixed(-64_800)),
        "TIMESTAMP '-290308-12-21 01:59:05.224192'"
    );
}

const SHORT_IDS: &str = include_str!("../../tests/fixtures/short_zone_ids.tsv");

#[test]
fn every_short_zone_id_reads_as_the_measured_jvm_target() {
    let mut rows = 0;
    for line in SHORT_IDS.lines().skip(1) {
        let fields: Vec<&str> = line.split('\t').collect();
        let [_, _, _, _, short, target, resolved] = fields.as_slice() else {
            panic!("a row of seven fields: {line}");
        };
        assert!(
            super::SHORT_ZONE_IDS.contains(&(*short, *target)),
            "{short} -> {target}"
        );
        let expected = ZoneName::read(resolved).expect("the resolved id reads");
        assert_eq!(ZoneName::read(short), Some(expected), "{short}");
        rows += 1;
    }
    assert_eq!(rows, super::SHORT_ZONE_IDS.len());
}
